//! Extended `WorkflowService` gRPC surface:
//! - Full durable Recurring Schedule RPCs (`CreateSchedule`, `DescribeSchedule`, `UpdateSchedule`,
//!   `PatchSchedule`, `DeleteSchedule`, `ListSchedules`, `ListScheduleMatchingTimes`, `CountSchedules`)
//!   wired onto `ScheduleEngine` (`schedules.rs`) with Shard-0 leader forwarding & replication.
//! - Cluster / SearchAttribute / Open & Closed Visibility / Worker / Reset / Activity & Batch surface RPCs.

use super::*;
use crate::schedule_spec::{check_valid_timestamp, compile_request_spec};
use crate::schedules::{
    action_times_for_item, catchup_window_ms, decode_b64_proto, encode_b64_proto,
    simple_fields_for_spec, ActionTimesError, BackfillSpec, CreateScheduleInput, ItemTimes,
    ScheduleEngine, ScheduleItem, MIN_CATCHUP_WINDOW_MS,
};
use crate::visibility::VisibilityEngine;
use base64::Engine as _;
use flux_proto::temporal::api::schedule::v1 as sched_v1;
use flux_proto::temporal::api::worker::v1 as worker_v1;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

/// Temporal's limit on ids and names (`limit.maxIDLength`).
const SCHEDULE_MAX_ID_LENGTH: usize = 1_000;
/// The action's workflow id is checked together with the timestamp every scheduled run appends.
const APPENDED_TIMESTAMP_FOR_VALIDATION: &str = "-2009-11-10T23:00:00Z";
const RESERVED_TASK_QUEUE_PREFIX: &str = "/_sys/";
const MAX_SCHEDULE_OVERLAP_POLICY: i32 = 6;
const FUTURE_ACTION_COUNT: usize = 10;
const RECENT_ACTION_COUNT: usize = 10;
const FUTURE_ACTION_COUNT_FOR_LIST: usize = 5;
const RECENT_ACTION_COUNT_FOR_LIST: usize = 5;
const MAX_LIST_MATCHING_TIMES: usize = 1_000;

fn validate_overlap_policy(policy: i32, field: &str) -> Result<(), Status> {
    if (0..=MAX_SCHEDULE_OVERLAP_POLICY).contains(&policy) {
        return Ok(());
    }
    Err(Status::invalid_argument(format!(
        "Invalid schedule: {field} has unsupported overlap policy {policy}"
    )))
}

fn validate_patch_timestamp(value: Option<&ProtoTimestamp>, field: &str) -> Result<(), Status> {
    let Some(t) = value else {
        return Ok(());
    };
    check_valid_timestamp(t).map_err(|e| {
        Status::invalid_argument(format!(
            "Invalid schedule: {field} is not a valid timestamp: {e}"
        ))
    })
}

fn validate_schedule_patch(patch: Option<&sched_v1::SchedulePatch>) -> Result<(), Status> {
    let Some(patch) = patch else {
        return Ok(());
    };
    if let Some(trigger) = patch.trigger_immediately.as_ref() {
        validate_overlap_policy(trigger.overlap_policy, "trigger immediately request")?;
        validate_patch_timestamp(
            trigger.scheduled_time.as_ref(),
            "trigger immediately request scheduled time",
        )?;
    }
    for (i, backfill) in patch.backfill_request.iter().enumerate() {
        validate_overlap_policy(backfill.overlap_policy, &format!("backfill request {i}"))?;
        validate_patch_timestamp(
            backfill.start_time.as_ref(),
            &format!("backfill request {i} start time"),
        )?;
        validate_patch_timestamp(
            backfill.end_time.as_ref(),
            &format!("backfill request {i} end time"),
        )?;
    }
    Ok(())
}

/// The checks Temporal makes on the workflow a schedule is to start, with its messages.
fn validate_schedule_start_workflow(
    start: &flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo,
) -> Result<(), Status> {
    if start.workflow_id.len() + APPENDED_TIMESTAMP_FOR_VALIDATION.len() > SCHEDULE_MAX_ID_LENGTH {
        return Err(Status::invalid_argument("WorkflowId length exceeds limit."));
    }
    let workflow_type = start.workflow_type.as_ref().map_or("", |t| t.name.as_str());
    if workflow_type.is_empty() {
        return Err(Status::invalid_argument(
            "WorkflowType is not set on request.",
        ));
    }
    if workflow_type.len() > SCHEDULE_MAX_ID_LENGTH {
        return Err(Status::invalid_argument(
            "WorkflowType length exceeds limit.",
        ));
    }
    let Some(task_queue) = start.task_queue.as_ref() else {
        return Err(Status::invalid_argument("taskQueue is not set"));
    };
    if task_queue.name.is_empty() {
        return Err(Status::invalid_argument("missing task queue name"));
    }
    if task_queue.name.len() > SCHEDULE_MAX_ID_LENGTH {
        return Err(Status::invalid_argument("taskQueue length exceeds limit"));
    }
    if task_queue.name.starts_with(RESERVED_TASK_QUEUE_PREFIX) {
        return Err(Status::invalid_argument(format!(
            "task queue name cannot start with reserved prefix {RESERVED_TASK_QUEUE_PREFIX}"
        )));
    }
    if !start.cron_schedule.is_empty() {
        return Err(Status::invalid_argument(
            "Scheduled workflow must not contain CronSchedule",
        ));
    }
    // Unspecified and ALLOW_DUPLICATE are the only reuse policies a schedule may carry.
    if !matches!(start.workflow_id_reuse_policy, 0 | 1) {
        return Err(Status::invalid_argument(
            "Scheduled workflow must not contain WorkflowIDReusePolicy",
        ));
    }
    Ok(())
}

const RESERVED_SCHEDULE_SEARCH_ATTRIBUTES: &[&str] = &[
    "TemporalSchedulePaused",
    "TemporalScheduleInfoJSON",
    "BinaryChecksums",
    "BuildIds",
    "TemporalNamespaceDivision",
];

fn sanitize_schedule_search_attributes(
    sa: &SearchAttributes,
    strip_schedule_system: bool,
) -> SearchAttributes {
    let mut indexed_fields = HashMap::new();
    for (key, pl) in &sa.indexed_fields {
        if strip_schedule_system
            && RESERVED_SCHEDULE_SEARCH_ATTRIBUTES
                .iter()
                .any(|sys| sys.eq_ignore_ascii_case(key))
        {
            continue;
        }
        let is_binary_null = pl
            .metadata
            .get("encoding")
            .is_some_and(|enc| enc.as_slice() == b"binary/null");
        let is_json_null = pl.data.is_empty()
            || std::str::from_utf8(&pl.data).is_ok_and(|s| s.trim() == "null");
        if is_binary_null || is_json_null {
            continue;
        }
        indexed_fields.insert(key.clone(), pl.clone());
    }
    SearchAttributes { indexed_fields }
}

fn is_transient_schedule_error(err: &str) -> bool {
    err.contains("transient error")
        || err.contains("not shard leader")
        || err.contains("no active")
        || err.contains("leader changed")
        || err.contains("timed out")
        || err.contains("connect failed")
        || err.contains("shard stopped")
}

fn map_schedule_mutation_error(err: String) -> Status {
    if err.contains("not found") || err.contains("deleted concurrently") {
        Status::not_found(err)
    } else if err.contains("exceeded") || err.contains("quota exhausted") {
        Status::resource_exhausted(err)
    } else if is_transient_schedule_error(&err) {
        Status::unavailable(err)
    } else if err.starts_with("StartWorkflow rejected (PermissionDenied)") {
        Status::permission_denied(err)
    } else if err.starts_with("StartWorkflow rejected (InvalidArgument)") {
        Status::invalid_argument(err)
    } else {
        Status::internal(err)
    }
}

fn proto_ts_to_millis(ts: &ProtoTimestamp) -> u64 {
    (ts.seconds.max(0) as u64)
        .saturating_mul(1_000)
        .saturating_add((ts.nanos.max(0) as u64) / 1_000_000)
}

fn schedule_item_to_visibility_info(item: &ScheduleItem) -> WorkflowExecutionInfo {
    let mut sa = schedule_search_attributes(item)
        .ok()
        .flatten()
        .unwrap_or_default();
    sa.indexed_fields.insert(
        "TemporalSchedulePaused".to_string(),
        Payload {
            metadata: [
                ("encoding".to_string(), b"json/plain".to_vec()),
                ("type".to_string(), b"Bool".to_vec()),
            ]
            .into_iter()
            .collect(),
            data: if item.paused {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            },
            ..Default::default()
        },
    );
    if !sa
        .indexed_fields
        .keys()
        .any(|k| k.eq_ignore_ascii_case("ScheduleId"))
    {
        sa.indexed_fields.insert(
            "ScheduleId".to_string(),
            Payload {
                metadata: [
                    ("encoding".to_string(), b"json/plain".to_vec()),
                    ("type".to_string(), b"Keyword".to_vec()),
                ]
                .into_iter()
                .collect(),
                data: serde_json::Value::String(item.schedule_id.clone())
                    .to_string()
                    .into_bytes(),
                ..Default::default()
            },
        );
    }
    WorkflowExecutionInfo {
        execution: Some(WorkflowExecution {
            workflow_id: item.schedule_id.clone(),
            run_id: String::new(),
        }),
        r#type: (!item.no_action).then(|| WorkflowType {
            name: item.workflow_type.clone(),
        }),
        start_time: Some(ProtoTimestamp::from_epoch_millis(item.created_at_ms)),
        task_queue: item.task_queue.clone(),
        search_attributes: Some(sa),
        ..Default::default()
    }
}

fn build_create_input_from_proto(
    namespace: &str,
    schedule_id: &str,
    sched_opt: Option<&sched_v1::Schedule>,
    memo: Option<&Memo>,
    search_attributes: Option<&SearchAttributes>,
) -> Result<CreateScheduleInput, Status> {
    // A request without a schedule is an empty schedule to Temporal: no times, no action.
    let empty = sched_v1::Schedule::default();
    let sched = sched_opt.unwrap_or(&empty);
    let policies = sched.policies.unwrap_or_default();
    validate_overlap_policy(policies.overlap_policy, "schedule policies")?;
    let state = sched.state.clone().unwrap_or_default();
    if state.remaining_actions < 0 {
        return Err(Status::invalid_argument(
            "Invalid schedule: remaining actions cannot be negative",
        ));
    }
    let compiled = compile_request_spec(&sched.spec.clone().unwrap_or_default())
        .map_err(Status::invalid_argument)?;
    let start_wf = sched
        .action
        .as_ref()
        .and_then(|a| a.action.as_ref())
        .map(|sched_v1::schedule_action::Action::StartWorkflow(start)| start);
    if let Some(start) = start_wf {
        validate_schedule_start_workflow(start)?;
    }
    let sanitized_start_wf = start_wf.map(|w| {
        let mut cloned = w.clone();
        if let Some(ref sa) = cloned.search_attributes {
            let cleaned = sanitize_schedule_search_attributes(sa, false);
            cloned.search_attributes = (!cleaned.indexed_fields.is_empty()).then_some(cleaned);
        }
        cloned
    });
    let simple = simple_fields_for_spec(compiled.canonical_form(), start_wf.is_some());

    let wf_prefix = start_wf
        .map(|w| w.workflow_id.trim())
        .filter(|id| !id.is_empty())
        .unwrap_or(schedule_id.trim())
        .to_string();
    let input_payloads_b64 = start_wf
        .and_then(|w| w.input.as_ref())
        .filter(|p| !p.payloads.is_empty())
        .map(encode_b64_proto)
        .unwrap_or_default();
    let sanitized_sched_sa =
        search_attributes.map(|sa| sanitize_schedule_search_attributes(sa, true));

    Ok(CreateScheduleInput {
        schedule_id: schedule_id.trim().to_string(),
        namespace: namespace.trim().to_string(),
        workflow_type: start_wf
            .and_then(|w| w.workflow_type.as_ref())
            .map(|t| t.name.trim().to_string())
            .unwrap_or_default(),
        task_queue: start_wf
            .and_then(|w| w.task_queue.as_ref())
            .map(|t| t.name.trim().to_string())
            .unwrap_or_default(),
        spec_kind: simple.spec_kind,
        spec_expr: simple.spec_expr,
        timezone: simple.timezone,
        interval_ms: simple.interval_ms,
        interval_phase_ms: simple.interval_phase_ms,
        input_json: String::new(),
        input_payloads_b64,
        start_wf_proto_b64: sanitized_start_wf
            .as_ref()
            .map(encode_b64_proto)
            .unwrap_or_default(),
        workflow_id_prefix: wf_prefix,
        paused: state.paused,
        notes: state.notes,
        limited_actions: state.limited_actions,
        remaining_actions: state.remaining_actions,
        overlap_policy: if policies.overlap_policy > 0 {
            policies.overlap_policy
        } else {
            1
        },
        spec_proto_b64: encode_b64_proto(compiled.canonical_form()),
        no_action: start_wf.is_none(),
        catchup_window_ms: policies
            .catchup_window
            .as_ref()
            .map(|d| d.to_millis().max(MIN_CATCHUP_WINDOW_MS)),
        pause_on_failure: policies.pause_on_failure,
        keep_original_workflow_id: policies.keep_original_workflow_id,
        memo_proto_b64: memo.map(encode_b64_proto),
        search_attributes_proto_b64: sanitized_sched_sa.as_ref().map(encode_b64_proto),
    })
}

/// The spec as Temporal reports it: compiled to structured calendars and intervals.
fn schedule_item_to_proto_spec(item: &ScheduleItem) -> Result<sched_v1::ScheduleSpec, String> {
    ItemTimes::for_item(item).map(|times| times.described_spec())
}

/// Recent actions oldest first, as Temporal lists them. The store keeps the newest first.
fn recent_actions_for_item(
    item: &ScheduleItem,
    count: usize,
) -> Vec<sched_v1::ScheduleActionResult> {
    item.recent_runs
        .iter()
        .take(count)
        .rev()
        .map(|r| {
            let t = Some(ProtoTimestamp::from_epoch_millis(r.triggered_at_ms));
            sched_v1::ScheduleActionResult {
                schedule_time: t,
                actual_time: t,
                start_workflow_result: Some(WorkflowExecution {
                    workflow_id: r.workflow_id.clone(),
                    run_id: r.run_id.clone(),
                }),
                start_workflow_status: 1,
            }
        })
        .collect()
}

/// The next action times strictly after now. Pausing does not hide them; a limit on the
/// number of actions does.
fn future_action_times_for_item(
    item: &ScheduleItem,
    count: usize,
) -> Result<Vec<ProtoTimestamp>, ActionTimesError> {
    if item.compute_limit_hit {
        return Err(ActionTimesError::ComputeLimit);
    }
    let count = if item.limited_actions {
        count.min(usize::try_from(item.remaining_actions).unwrap_or(0))
    } else {
        count
    };
    let times = action_times_for_item(item, now_epoch_ms(), u64::MAX, count)?;
    Ok(times
        .into_iter()
        .map(|t| ProtoTimestamp::from_epoch_millis(t.next_ms.max(0) as u64))
        .collect())
}

fn schedule_memo(item: &ScheduleItem) -> Result<Option<Memo>, String> {
    if item.memo_proto_b64.is_empty() {
        return Ok(None);
    }
    let memo: Memo = decode_b64_proto(&item.memo_proto_b64, "schedule memo")?;
    Ok((!memo.fields.is_empty()).then_some(memo))
}

fn schedule_search_attributes(item: &ScheduleItem) -> Result<Option<SearchAttributes>, String> {
    if item.search_attributes_proto_b64.is_empty() {
        return Ok(None);
    }
    let attributes: SearchAttributes = decode_b64_proto(
        &item.search_attributes_proto_b64,
        "schedule search attributes",
    )?;
    Ok((!attributes.indexed_fields.is_empty()).then_some(attributes))
}

fn schedule_item_to_action(item: &ScheduleItem) -> sched_v1::ScheduleAction {
    if item.no_action {
        return sched_v1::ScheduleAction { action: None };
    }
    let input_opt = if !item.input_payloads_b64.is_empty() {
        base64::engine::general_purpose::STANDARD
            .decode(item.input_payloads_b64.as_bytes())
            .ok()
            .and_then(|b| Payloads::decode(b.as_slice()).ok())
    } else {
        None
    };
    let mut start_wf_info = (!item.start_wf_proto_b64.is_empty())
        .then(|| {
            base64::engine::general_purpose::STANDARD
                .decode(item.start_wf_proto_b64.as_bytes())
                .ok()
                .and_then(|b| {
                    flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo::decode(
                        b.as_slice(),
                    )
                    .ok()
                })
        })
        .flatten()
        .unwrap_or_default();
    start_wf_info.workflow_id = item.workflow_id_prefix.clone();
    start_wf_info.workflow_type = Some(WorkflowType {
        name: item.workflow_type.clone(),
    });
    start_wf_info.task_queue = Some(TaskQueue {
        name: item.task_queue.clone(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    });
    start_wf_info.input = input_opt;
    sched_v1::ScheduleAction {
        action: Some(sched_v1::schedule_action::Action::StartWorkflow(start_wf_info)),
    }
}

/// The search is the expensive way to learn that a spec excludes too much. Storing the outcome
/// only spares the next read the same search, so a failure to store it is not the caller's
/// problem.
fn remember_compute_limit_hit(eng: &ScheduleEngine, namespace: &str, schedule_id: &str) {
    if let Err(e) = eng.record_compute_limit_hit(namespace, schedule_id) {
        eprintln!(
            "WARN [flux-schedules]: compute limit on schedule '{schedule_id}' not recorded: {e}"
        );
    }
}

/// The response, and whether computing its future times ran into the compute limit.
#[allow(deprecated)] // `invalid_schedule_error` is how a spec that cannot be evaluated shows up.
#[allow(clippy::result_large_err)]
fn schedule_item_to_describe(
    item: &ScheduleItem,
) -> Result<(ws_v1::DescribeScheduleResponse, bool), Status> {
    let (spec, spec_error) = match schedule_item_to_proto_spec(item) {
        Ok(spec) => (spec, None),
        Err(e) => (sched_v1::ScheduleSpec::default(), Some(e)),
    };
    let (future_action_times, times_error) =
        match future_action_times_for_item(item, FUTURE_ACTION_COUNT) {
            Ok(times) => (times, None),
            Err(e) => (Vec::new(), Some(e)),
        };
    let hit_compute_limit = times_error == Some(ActionTimesError::ComputeLimit);
    let invalid_schedule_error = spec_error
        .or(times_error.map(|e| e.message()))
        .unwrap_or_default();
    let token = item.created_at_ms.to_le_bytes().to_vec();
    let eff_overlap = if item.overlap_policy > 0 {
        item.overlap_policy
    } else {
        1
    };
    let described = ws_v1::DescribeScheduleResponse {
        schedule: Some(sched_v1::Schedule {
            spec: Some(spec),
            action: Some(schedule_item_to_action(item)),
            policies: Some(sched_v1::SchedulePolicies {
                overlap_policy: eff_overlap,
                catchup_window: Some(ProtoDuration::from_millis(catchup_window_ms(item))),
                pause_on_failure: item.pause_on_failure,
                keep_original_workflow_id: item.keep_original_workflow_id,
            }),
            state: Some(sched_v1::ScheduleState {
                notes: item.notes.clone(),
                paused: item.paused,
                limited_actions: item.limited_actions,
                remaining_actions: item.remaining_actions,
            }),
        }),
        info: Some(sched_v1::ScheduleInfo {
            action_count: item.total_runs as i64,
            missed_catchup_window: item.missed_catchup_window as i64,
            overlap_skipped: item.overlap_skipped as i64,
            buffer_size: item.buffered_starts.len() as i64,
            recent_actions: recent_actions_for_item(item, RECENT_ACTION_COUNT),
            future_action_times,
            create_time: Some(ProtoTimestamp::from_epoch_millis(item.created_at_ms)),
            update_time: item.last_run_at_ms.map(ProtoTimestamp::from_epoch_millis),
            invalid_schedule_error,
            ..Default::default()
        }),
        memo: schedule_memo(item).map_err(Status::internal)?,
        search_attributes: schedule_search_attributes(item).map_err(Status::internal)?,
        conflict_token: token,
    };
    Ok((described, hit_compute_limit))
}

fn sql_escape_literal(raw: &str) -> String {
    raw.replace('\'', "''")
}

#[inline]
fn is_forwarded_request<T>(r: &Request<T>) -> Result<bool, Status> {
    check_forwarded_header(r.metadata())
}

impl TemporalWorkflowServiceServer {
    #[inline]
    fn authorize_namespace(&self, scope: &AuthScope, raw_ns: &str) -> Result<String, Status> {
        check_ident_len("namespace", raw_ns)?;
        scope.check_namespace(raw_ns)?;
        Ok(normalize_ns(raw_ns))
    }
}

fn ts_to_rfc3339_utc(ts: &ProtoTimestamp) -> Option<String> {
    let ms = (ts.seconds.max(0) as u64)
        .saturating_mul(1_000)
        .saturating_add((ts.nanos.max(0) as u64) / 1_000_000);
    let ts = jiff::Timestamp::from_millisecond(ms as i64).ok()?;
    Some(
        jiff::fmt::temporal::DateTimePrinter::new()
            .precision(Some(3))
            .timestamp_to_string(&ts),
    )
}

fn status_enum_to_name(code: i32) -> Option<&'static str> {
    match code {
        1 => Some("Running"),
        2 => Some("Completed"),
        3 => Some("Failed"),
        4 => Some("Canceled"),
        5 => Some("Terminated"),
        6 => Some("ContinuedAsNew"),
        7 => Some("TimedOut"),
        8 => Some("Paused"),
        _ => None,
    }
}

impl TemporalWorkflowServiceServer {
    fn resolve_schedule_engine(&self) -> ScheduleEngine {
        if let Some(s0) = self.shards.first() {
            if let Some(eng) = s0.attached_schedule_engine() {
                return eng;
            }
        }
        let vis = VisibilityEngine::open(None);
        let internal_auth = self
            .api_key
            .as_ref()
            .map(|a| a.as_ref().clone())
            .or_else(|| Some(self.tenant_registry.internal_loopback_key().to_string()));
        let eng = ScheduleEngine::open(
            None,
            self.shards.as_ref().clone(),
            format!("http://{}", self.local_addr),
            internal_auth,
            vis,
        );
        eng.attach_tenant_auth(self.tenant_registry.clone());
        if let Some(s0) = self.shards.first() {
            s0.attach_schedule_engine(eng.clone());
        }
        eng
    }

    pub(super) async fn execute_list_workflow_executions_internal(
        &self,
        scope: &AuthScope,
        inner: ListWorkflowExecutionsRequest,
        is_forwarded: bool,
        only_shard: Option<usize>,
    ) -> Result<ListWorkflowExecutionsResponse, Status> {
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;
        let compiled =
            crate::edge::visibility_filter::compile_visibility_query(&inner.query)?;
        self.validate_known_visibility_query_fields(&inner.namespace, &inner.query)
            .await?;
        let offset = if inner.next_page_token.is_empty() {
            0usize
        } else if inner.next_page_token.len() == 8 {
            u64::from_le_bytes(inner.next_page_token[0..8].try_into().unwrap()) as usize
        } else {
            return Err(Status::invalid_argument("invalid next_page_token"));
        };
        let page_sz = if inner.page_size <= 0 {
            100usize
        } else {
            (inner.page_size as usize).min(1000)
        };
        let has_custom_order = compiled.as_ref().is_some_and(|c| c.has_order_by());
        let ns_norm = normalize_ns(&inner.namespace);
        let ns_id = (xxh3_64(ns_norm.as_bytes()) as u32).max(1);

        // Single-shard O(offset + page_size) fast path when using default ordering:
        // reads directly from `ShardVisibilityIndex` without touching the shard actor thread
        // and without cloning or sorting non-page rows.
        if !has_custom_order {
            let local_single = match only_shard {
                Some(idx) => self.shards.get(idx).map(|s| (idx, s, true)),
                None if self.shards.len() == 1 => {
                    let s = &self.shards[0];
                    if !is_forwarded && s.is_clustered() && !s.is_leader() {
                        None
                    } else {
                        Some((0, s, false))
                    }
                }
                None => None,
            };
            if let Some((_, s, strict_leader)) = local_single {
                if strict_leader && s.is_clustered() && !s.is_leader() {
                    return Err(Status::unavailable("not shard leader"));
                }
                let (executions, has_more) = {
                    let guard = s
                        .visibility_index()
                        .read()
                        .map_err(|_| Status::internal("visibility index lock poisoned"))?;
                    guard.list_page_single_shard(
                        &ns_norm,
                        ns_id,
                        compiled.as_ref(),
                        offset,
                        page_sz,
                    )?
                };
                let next_page_token = if has_more {
                    ((offset.saturating_add(executions.len())) as u64)
                        .to_le_bytes()
                        .to_vec()
                } else {
                    Vec::new()
                };
                return Ok(ListWorkflowExecutionsResponse {
                    executions,
                    next_page_token,
                });
            }
            if only_shard.is_some() {
                return Ok(ListWorkflowExecutionsResponse {
                    executions: Vec::new(),
                    next_page_token: Vec::new(),
                });
            }
        }

        let needed_per_shard = offset.saturating_add(page_sz).saturating_add(1);
        let mut all_items: Vec<(u64, Arc<WorkflowExecutionInfo>)> = Vec::new();
        if let Some(idx) = only_shard {
            if let Some(s) = self.shards.get(idx) {
                if s.is_clustered() && !s.is_leader() {
                    return Err(Status::unavailable("not shard leader"));
                }
                let mut part = {
                    let guard = s
                        .visibility_index()
                        .read()
                        .map_err(|_| Status::internal("visibility index lock poisoned"))?;
                    guard.list_all_for_custom_order(&ns_norm, ns_id, compiled.as_ref())?
                };
                all_items.append(&mut part);
            }
        } else {
            for (idx, s) in self.shards.iter().enumerate() {
                if !is_forwarded && s.is_clustered() && !s.is_leader() {
                    let mut shard_page_tok = Vec::new();
                    let mut fetched_for_shard = 0usize;
                    let shard_req_page_size = if has_custom_order {
                        1000i32
                    } else {
                        needed_per_shard.clamp(1, 1000) as i32
                    };
                    loop {
                        let per_shard_req = ListWorkflowExecutionsRequest {
                            namespace: inner.namespace.clone(),
                            page_size: shard_req_page_size,
                            next_page_token: shard_page_tok.clone(),
                            query: inner.query.clone(),
                        };
                        match self
                            .forward_unary_to_leader_shard::<_, ListWorkflowExecutionsResponse>(
                                s,
                                scope,
                                "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
                                Some(idx),
                                &per_shard_req,
                            )
                            .await
                        {
                            Some(fwd_res) => {
                                let part_resp = fwd_res?;
                                fetched_for_shard += part_resp.executions.len();
                                for info in part_resp.executions {
                                    let sort_ms = info
                                        .start_time
                                        .as_ref()
                                        .map(proto_ts_to_millis)
                                        .unwrap_or(0);
                                    all_items.push((sort_ms, Arc::new(info)));
                                }
                                if part_resp.next_page_token.is_empty()
                                    || (!has_custom_order && fetched_for_shard >= needed_per_shard)
                                {
                                    break;
                                }
                                shard_page_tok = part_resp.next_page_token;
                            }
                            None => {
                                if s.is_clustered() && !s.is_leader() {
                                    return Err(Status::unavailable("no active shard leader"));
                                }
                                let mut part = {
                                    let guard = s.visibility_index().read().map_err(|_| {
                                        Status::internal("visibility index lock poisoned")
                                    })?;
                                    if has_custom_order {
                                        guard.list_all_for_custom_order(
                                            &ns_norm,
                                            ns_id,
                                            compiled.as_ref(),
                                        )?
                                    } else {
                                        guard.list_default_order(
                                            &ns_norm,
                                            ns_id,
                                            compiled.as_ref(),
                                            needed_per_shard,
                                        )?
                                    }
                                };
                                all_items.append(&mut part);
                                break;
                            }
                        }
                    }
                    continue;
                }
                let mut part = {
                    let guard = s
                        .visibility_index()
                        .read()
                        .map_err(|_| Status::internal("visibility index lock poisoned"))?;
                    if has_custom_order {
                        guard.list_all_for_custom_order(&ns_norm, ns_id, compiled.as_ref())?
                    } else {
                        guard.list_default_order(
                            &ns_norm,
                            ns_id,
                            compiled.as_ref(),
                            needed_per_shard,
                        )?
                    }
                };
                all_items.append(&mut part);
            }
        }
        crate::shard_visibility::sort_default_arc_items(&mut all_items);
        if has_custom_order {
            crate::edge::visibility_filter::apply_order_by_compiled_arc(
                compiled.as_ref(),
                &mut all_items,
            )?;
        }
        let total = all_items.len();
        let slice_start = offset.min(total);
        let slice_end = slice_start.saturating_add(page_sz).min(total);
        let executions: Vec<WorkflowExecutionInfo> = all_items[slice_start..slice_end]
            .iter()
            .map(|(_, info)| (**info).clone())
            .collect();
        let next_page_token = if slice_end < total {
            (slice_end as u64).to_le_bytes().to_vec()
        } else {
            Vec::new()
        };
        Ok(ListWorkflowExecutionsResponse {
            executions,
            next_page_token,
        })
    }

    pub(super) async fn handle_create_schedule(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::CreateScheduleRequest>,
    ) -> Result<Response<ws_v1::CreateScheduleResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        check_ident_len("identity", &inner.identity)?;
        check_ident_len("request_id", &inner.request_id)?;
        if inner.schedule_id.trim().is_empty() {
            return Err(Status::invalid_argument("schedule_id is required"));
        }
        scope.check_namespace(&inner.namespace)?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        validate_schedule_patch(inner.initial_patch.as_ref())?;
        let create_in = build_create_input_from_proto(
            &ns,
            &inner.schedule_id,
            inner.schedule.as_ref(),
            inner.memo.as_ref(),
            inner.search_attributes.as_ref(),
        )?;
        let eng = self.resolve_schedule_engine();
        let created = eng.create_with_scope(create_in, scope).await.map_err(|e| {
            if e.contains("already exists") {
                status_with_temporal_detail(
                    tonic::Code::AlreadyExists,
                    e,
                    TYPE_URL_WORKFLOW_EXECUTION_ALREADY_STARTED_FAILURE,
                    &WorkflowExecutionAlreadyStartedFailure {
                        start_request_id: String::new(),
                        run_id: String::new(),
                        first_execution_run_id: String::new(),
                    },
                )
            } else if e.contains("exceeded") || e.contains("quota exhausted") {
                Status::resource_exhausted(e)
            } else if is_transient_schedule_error(&e) {
                Status::unavailable(e)
            } else {
                Status::invalid_argument(e)
            }
        })?;
        if let Some(ref patch) = inner.initial_patch {
            if !patch.pause.is_empty() {
                let _ = eng
                    .set_paused_with_note_clustered(
                        &ns,
                        &created.schedule_id,
                        true,
                        Some(patch.pause.clone()),
                    )
                    .await;
            } else if !patch.unpause.is_empty() {
                let _ = eng
                    .set_paused_with_note_clustered(
                        &ns,
                        &created.schedule_id,
                        false,
                        Some(patch.unpause.clone()),
                    )
                    .await;
            }
            if let Some(ref trig) = patch.trigger_immediately {
                let sched_ms = trig.scheduled_time.as_ref().map(proto_ts_to_millis);
                let _ = eng
                    .trigger_now_at(&ns, &created.schedule_id, trig.overlap_policy, sched_ms)
                    .await;
            }
            if !patch.backfill_request.is_empty() {
                let bfs: Vec<BackfillSpec> = patch
                    .backfill_request
                    .iter()
                    .filter_map(|b| {
                        let s = b.start_time.as_ref().map(proto_ts_to_millis)?;
                        let e = b.end_time.as_ref().map(proto_ts_to_millis)?;
                        Some(BackfillSpec {
                            start_ms: s,
                            end_ms: e,
                            overlap_policy: b.overlap_policy,
                        })
                    })
                    .collect();
                if !bfs.is_empty() {
                    let _ = eng.backfill_schedule(&ns, &created.schedule_id, bfs).await;
                }
            }
        }
        Ok(Response::new(ws_v1::CreateScheduleResponse {
            conflict_token: created.created_at_ms.to_le_bytes().to_vec(),
        }))
    }

    pub(super) async fn handle_describe_schedule(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DescribeScheduleRequest>,
    ) -> Result<Response<ws_v1::DescribeScheduleResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeSchedule",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        let item = eng
            .get(&ns, &inner.schedule_id)
            .ok_or_else(|| Status::not_found(format!("schedule '{}' not found", inner.schedule_id)))?;
        let (mut described, hit_compute_limit) = schedule_item_to_describe(&item)?;
        if let Some(ref mut info) = described.info {
            info.running_workflows = eng.running_workflow_executions(&item).await;
        }
        if hit_compute_limit && !item.compute_limit_hit {
            remember_compute_limit_hit(&eng, &ns, &item.schedule_id);
        }
        if let Ok(Some(sa)) = schedule_search_attributes(&item) {
            self.visibility
                .register_search_attributes(&ns, sa.indexed_fields.keys().map(String::as_str));
        }
        Ok(Response::new(described))
    }

    pub(super) async fn handle_update_schedule(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UpdateScheduleRequest>,
    ) -> Result<Response<ws_v1::UpdateScheduleResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        scope.check_namespace(&inner.namespace)?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/UpdateSchedule",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        if eng.get(&ns, &inner.schedule_id).is_none() {
            return Err(Status::not_found(format!(
                "schedule '{}' not found",
                inner.schedule_id
            )));
        }
        let upd_in = build_create_input_from_proto(
            &ns,
            &inner.schedule_id,
            inner.schedule.as_ref(),
            inner.memo.as_ref(),
            inner.search_attributes.as_ref(),
        )?;
        if upd_in.no_action {
            return Err(Status::invalid_argument(
                "Only StartWorkflow action is supported for schedules",
            ));
        }
        eng.update_with_scope(upd_in, scope).await.map_err(|e| {
            if e.contains("not found") {
                Status::not_found(e)
            } else if is_transient_schedule_error(&e) {
                Status::unavailable(e)
            } else {
                Status::invalid_argument(e)
            }
        })?;
        Ok(Response::new(ws_v1::UpdateScheduleResponse {}))
    }

    pub(super) async fn handle_patch_schedule(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::PatchScheduleRequest>,
    ) -> Result<Response<ws_v1::PatchScheduleResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/PatchSchedule",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        if eng.get(&ns, &inner.schedule_id).is_none() {
            return Err(Status::not_found(format!(
                "schedule '{}' not found",
                inner.schedule_id
            )));
        }
        validate_schedule_patch(inner.patch.as_ref())?;
        if let Some(ref patch) = inner.patch {
            if !patch.pause.is_empty() {
                eng.set_paused_with_note_clustered(
                    &ns,
                    &inner.schedule_id,
                    true,
                    Some(patch.pause.clone()),
                )
                .await
                .map_err(map_schedule_mutation_error)?;
            } else if !patch.unpause.is_empty() {
                eng.set_paused_with_note_clustered(
                    &ns,
                    &inner.schedule_id,
                    false,
                    Some(patch.unpause.clone()),
                )
                .await
                .map_err(map_schedule_mutation_error)?;
            }
            if let Some(ref trig) = patch.trigger_immediately {
                let sched_ms = trig.scheduled_time.as_ref().map(proto_ts_to_millis);
                eng.trigger_now_at(&ns, &inner.schedule_id, trig.overlap_policy, sched_ms)
                    .await
                    .map_err(map_schedule_mutation_error)?;
            }
            if !patch.backfill_request.is_empty() {
                let bfs: Vec<BackfillSpec> = patch
                    .backfill_request
                    .iter()
                    .filter_map(|b| {
                        let s = b.start_time.as_ref().map(proto_ts_to_millis)?;
                        let e = b.end_time.as_ref().map(proto_ts_to_millis)?;
                        Some(BackfillSpec {
                            start_ms: s,
                            end_ms: e,
                            overlap_policy: b.overlap_policy,
                        })
                    })
                    .collect();
                if !bfs.is_empty() {
                    eng.backfill_schedule(&ns, &inner.schedule_id, bfs)
                        .await
                        .map_err(map_schedule_mutation_error)?;
                }
            }
        }
        Ok(Response::new(ws_v1::PatchScheduleResponse {}))
    }

    pub(super) async fn handle_delete_schedule(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DeleteScheduleRequest>,
    ) -> Result<Response<ws_v1::DeleteScheduleResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DeleteSchedule",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        let deleted = eng
            .delete_clustered(&ns, &inner.schedule_id)
            .await
            .map_err(map_schedule_mutation_error)?;
        if !deleted {
            return Err(Status::not_found(format!(
                "schedule '{}' not found",
                inner.schedule_id
            )));
        }
        Ok(Response::new(ws_v1::DeleteScheduleResponse {}))
    }

    pub(super) async fn handle_list_schedules(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListSchedulesRequest>,
    ) -> Result<Response<ws_v1::ListSchedulesResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/ListSchedules",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        crate::edge::visibility_filter::validate_schedule_query(&inner.query)?;
        let compiled_query =
            crate::edge::visibility_filter::compile_visibility_query(&inner.query)?;
        let offset = if inner.next_page_token.is_empty() {
            0usize
        } else if inner.next_page_token.len() == 8 {
            u64::from_le_bytes(inner.next_page_token[0..8].try_into().unwrap()) as usize
        } else {
            return Err(Status::invalid_argument("invalid next_page_token"));
        };
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        let page_sz = if inner.maximum_page_size <= 0 {
            1000usize
        } else {
            (inner.maximum_page_size as usize).min(1000)
        };
        let (page_items, next_page_token) = if inner.query.trim().is_empty() {
            let (items_page, total) = eng
                .list_page(&ns, offset, page_sz)
                .map_err(Status::internal)?;
            let slice_end = offset.saturating_add(items_page.len()).min(total);
            let token = if slice_end < total {
                (slice_end as u64).to_le_bytes().to_vec()
            } else {
                Vec::new()
            };
            (items_page, token)
        } else {
            let items = eng.list(Some(&ns));
            let mut matched_by_id: HashMap<String, ScheduleItem> = HashMap::new();
            let mut sortable: Vec<(u64, WorkflowExecutionInfo)> = Vec::new();
            for it in items {
                let synth = schedule_item_to_visibility_info(&it);
                if crate::edge::visibility_filter::evaluate_compiled_visibility_query(
                    &synth,
                    compiled_query.as_ref(),
                )? {
                    sortable.push((it.created_at_ms, synth));
                    matched_by_id.insert(it.schedule_id.clone(), it);
                }
            }
            sortable.sort_by(|a, b| {
                b.0.cmp(&a.0).then_with(|| {
                    let wa = a
                        .1
                        .execution
                        .as_ref()
                        .map(|e| e.workflow_id.as_str())
                        .unwrap_or("");
                    let wb = b
                        .1
                        .execution
                        .as_ref()
                        .map(|e| e.workflow_id.as_str())
                        .unwrap_or("");
                    wa.cmp(wb)
                })
            });
            crate::edge::visibility_filter::apply_order_by(&inner.query, &mut sortable)?;
            let total = sortable.len();
            let slice_end = offset.saturating_add(page_sz).min(total);
            let items_page: Vec<ScheduleItem> = if offset < total {
                sortable[offset..slice_end]
                    .iter()
                    .filter_map(|(_, info)| {
                        let sid = info.execution.as_ref()?.workflow_id.as_str();
                        matched_by_id.remove(sid)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let token = if slice_end < total {
                (slice_end as u64).to_le_bytes().to_vec()
            } else {
                Vec::new()
            };
            (items_page, token)
        };
        // A spec that excludes too much costs a long search to find that out. One request
        // pays for at most one such search, and the outcome is stored with the schedule.
        let mut searched_to_the_limit = false;
        let schedules = page_items
            .into_iter()
            .map(|it| {
                // A stored spec or memo that cannot be read leaves its part of the entry
                // empty here; `DescribeSchedule` on that schedule says what is wrong.
                let spec = schedule_item_to_proto_spec(&it).unwrap_or_default();
                let future_action_times = if searched_to_the_limit {
                    Vec::new()
                } else {
                    match future_action_times_for_item(&it, FUTURE_ACTION_COUNT_FOR_LIST) {
                        Ok(times) => times,
                        Err(ActionTimesError::ComputeLimit) if !it.compute_limit_hit => {
                            searched_to_the_limit = true;
                            remember_compute_limit_hit(&eng, &it.namespace, &it.schedule_id);
                            Vec::new()
                        }
                        Err(_) => Vec::new(),
                    }
                };
                sched_v1::ScheduleListEntry {
                    memo: schedule_memo(&it).unwrap_or_default(),
                    search_attributes: schedule_search_attributes(&it).unwrap_or_default(),
                    info: Some(sched_v1::ScheduleListInfo {
                        spec: Some(spec),
                        workflow_type: (!it.no_action).then(|| WorkflowType {
                            name: it.workflow_type.clone(),
                        }),
                        recent_actions: recent_actions_for_item(&it, RECENT_ACTION_COUNT_FOR_LIST),
                        future_action_times,
                        notes: it.notes,
                        paused: it.paused,
                        state_size_bytes: 0,
                    }),
                    schedule_id: it.schedule_id,
                }
            })
            .collect();
        Ok(Response::new(ws_v1::ListSchedulesResponse {
            schedules,
            next_page_token,
        }))
    }

    pub(super) async fn handle_list_schedule_matching_times(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListScheduleMatchingTimesRequest>,
    ) -> Result<Response<ws_v1::ListScheduleMatchingTimesResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("schedule_id", &inner.schedule_id)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/ListScheduleMatchingTimes",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        let item = eng
            .get(&ns, &inner.schedule_id)
            .ok_or_else(|| Status::not_found(format!("schedule '{}' not found", inner.schedule_id)))?;
        validate_patch_timestamp(inner.start_time.as_ref(), "start time")?;
        validate_patch_timestamp(inner.end_time.as_ref(), "end time")?;
        let now = now_epoch_ms();
        let start_ms = inner
            .start_time
            .as_ref()
            .map(proto_ts_to_millis)
            .unwrap_or(now);
        let end_ms = inner
            .end_time
            .as_ref()
            .map(proto_ts_to_millis)
            .unwrap_or_else(|| start_ms.saturating_add(86_400_000));
        // Strictly after the start of the window, up to and including its end.
        let start_time = action_times_for_item(&item, start_ms, end_ms, MAX_LIST_MATCHING_TIMES)
            .map_err(|e| Status::invalid_argument(e.message()))?
            .into_iter()
            .map(|t| ProtoTimestamp::from_epoch_millis(t.next_ms.max(0) as u64))
            .collect();
        Ok(Response::new(ws_v1::ListScheduleMatchingTimesResponse {
            start_time,
        }))
    }

    pub(super) async fn handle_count_schedules(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::CountSchedulesRequest>,
    ) -> Result<Response<ws_v1::CountSchedulesResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;
        if let Some(s0) = self.shards.first() {
            if !is_forwarded {
                if let Some(fwd) = self
                    .forward_unary_to_leader_with_timeout(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/CountSchedules",
                        caller_to,
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
            if s0.is_clustered() && !s0.is_leader() {
                return Err(Status::unavailable("no active shard leader"));
            }
        }
        crate::edge::visibility_filter::validate_schedule_query(&inner.query)?;
        let compiled_query =
            crate::edge::visibility_filter::compile_visibility_query(&inner.query)?;
        let ns = normalize_ns(&inner.namespace);
        let eng = self.resolve_schedule_engine();
        let count = if inner.query.trim().is_empty() {
            eng.count_namespace(&ns) as i64
        } else {
            let mut matched = 0i64;
            for it in eng.list(Some(&ns)) {
                let synth = schedule_item_to_visibility_info(&it);
                if crate::edge::visibility_filter::evaluate_compiled_visibility_query(
                    &synth,
                    compiled_query.as_ref(),
                )? {
                    matched += 1;
                }
            }
            matched
        };
        Ok(Response::new(ws_v1::CountSchedulesResponse {
            count,
            groups: Vec::new(),
        }))
    }

    pub(super) async fn handle_get_cluster_info(
        &self,
        _r: Request<ws_v1::GetClusterInfoRequest>,
    ) -> Result<Response<ws_v1::GetClusterInfoResponse>, Status> {
        let mut supported_clients = HashMap::new();
        supported_clients.insert("temporal-go".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-python".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-typescript".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-java".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-ruby".to_string(), ">=0.1.0".to_string());
        supported_clients.insert("temporal-php".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-core".to_string(), ">=0.1.0".to_string());
        supported_clients.insert("temporal-dotnet".to_string(), ">=1.0.0".to_string());
        supported_clients.insert("temporal-cli".to_string(), ">=0.1.0".to_string());
        Ok(Response::new(ws_v1::GetClusterInfoResponse {
            supported_clients,
            server_version: "1.26.0-flux".to_string(),
            cluster_id: "flux-cluster".to_string(),
            version_info: None,
            cluster_name: "flux".to_string(),
            history_shard_count: self.shards.len() as i32,
            persistence_store: "flux-nvme-wal".to_string(),
            visibility_store: "flux-sqlite-fts".to_string(),
            initial_failover_version: 1,
            failover_version_increment: 10,
        }))
    }

    pub(super) async fn handle_get_search_attributes(
        &self,
        _r: Request<ws_v1::GetSearchAttributesRequest>,
    ) -> Result<Response<ws_v1::GetSearchAttributesResponse>, Status> {
        // IndexedValueType: 1 = TEXT, 2 = KEYWORD, 3 = INT, 4 = DOUBLE, 5 = BOOL, 6 = DATETIME, 7 = KEYWORD_LIST
        let mut keys = HashMap::new();
        keys.insert("WorkflowId".to_string(), 2);
        keys.insert("WorkflowType".to_string(), 2);
        keys.insert("RunId".to_string(), 2);
        keys.insert("ExecutionStatus".to_string(), 2);
        keys.insert("TaskQueue".to_string(), 2);
        keys.insert("StartTime".to_string(), 6);
        keys.insert("CloseTime".to_string(), 6);
        keys.insert("ExecutionDuration".to_string(), 3);
        keys.insert("HistoryLength".to_string(), 3);
        keys.insert("HistorySizeBytes".to_string(), 3);
        keys.insert("BinaryChecksums".to_string(), 7);
        keys.insert("BuildIds".to_string(), 7);
        keys.insert("TemporalScheduledById".to_string(), 2);
        keys.insert("TemporalScheduledStartTime".to_string(), 6);
        Ok(Response::new(ws_v1::GetSearchAttributesResponse { keys }))
    }

    pub(super) async fn handle_list_open_workflow_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListOpenWorkflowExecutionsRequest>,
    ) -> Result<Response<ws_v1::ListOpenWorkflowExecutionsResponse>, Status> {
        let inner = r.into_inner();
        let mut clauses = vec!["(ExecutionStatus = 'Running' OR ExecutionStatus = 'Paused')".to_string()];
        if let Some(ref st) = inner.start_time_filter {
            if let Some(ref earliest) = st.earliest_time {
                if let Some(iso) = ts_to_rfc3339_utc(earliest) {
                    clauses.push(format!("StartTime >= '{iso}'"));
                }
            }
            if let Some(ref latest) = st.latest_time {
                if let Some(iso) = ts_to_rfc3339_utc(latest) {
                    clauses.push(format!("StartTime <= '{iso}'"));
                }
            }
        }
        match inner.filters {
            Some(ws_v1::list_open_workflow_executions_request::Filters::ExecutionFilter(ef)) => {
                if !ef.workflow_id.is_empty() {
                    clauses.push(format!(
                        "WorkflowId = '{}'",
                        sql_escape_literal(&ef.workflow_id)
                    ));
                }
            }
            Some(ws_v1::list_open_workflow_executions_request::Filters::TypeFilter(tf)) => {
                if !tf.name.is_empty() {
                    clauses.push(format!("WorkflowType = '{}'", sql_escape_literal(&tf.name)));
                }
            }
            None => {}
        }
        let res = self
            .execute_list_workflow_executions_internal(
                scope,
                ListWorkflowExecutionsRequest {
                    namespace: inner.namespace,
                    page_size: inner.maximum_page_size,
                    next_page_token: inner.next_page_token,
                    query: clauses.join(" AND "),
                },
                false,
                None,
            )
            .await?;
        Ok(Response::new(ws_v1::ListOpenWorkflowExecutionsResponse {
            executions: res.executions,
            next_page_token: res.next_page_token,
        }))
    }

    pub(super) async fn handle_list_closed_workflow_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListClosedWorkflowExecutionsRequest>,
    ) -> Result<Response<ws_v1::ListClosedWorkflowExecutionsResponse>, Status> {
        let inner = r.into_inner();
        let mut clauses = vec!["(ExecutionStatus != 'Running' AND ExecutionStatus != 'Paused')".to_string()];
        if let Some(ref st) = inner.start_time_filter {
            if let Some(ref earliest) = st.earliest_time {
                if let Some(iso) = ts_to_rfc3339_utc(earliest) {
                    clauses.push(format!("StartTime >= '{iso}'"));
                }
            }
            if let Some(ref latest) = st.latest_time {
                if let Some(iso) = ts_to_rfc3339_utc(latest) {
                    clauses.push(format!("StartTime <= '{iso}'"));
                }
            }
        }
        match inner.filters {
            Some(ws_v1::list_closed_workflow_executions_request::Filters::ExecutionFilter(ef)) => {
                if !ef.workflow_id.is_empty() {
                    clauses.push(format!(
                        "WorkflowId = '{}'",
                        sql_escape_literal(&ef.workflow_id)
                    ));
                }
            }
            Some(ws_v1::list_closed_workflow_executions_request::Filters::TypeFilter(tf)) => {
                if !tf.name.is_empty() {
                    clauses.push(format!("WorkflowType = '{}'", sql_escape_literal(&tf.name)));
                }
            }
            Some(ws_v1::list_closed_workflow_executions_request::Filters::StatusFilter(sf)) => {
                if let Some(name) = status_enum_to_name(sf.status) {
                    clauses.push(format!("ExecutionStatus = '{name}'"));
                }
            }
            None => {}
        }
        let res = self
            .execute_list_workflow_executions_internal(
                scope,
                ListWorkflowExecutionsRequest {
                    namespace: inner.namespace,
                    page_size: inner.maximum_page_size,
                    next_page_token: inner.next_page_token,
                    query: clauses.join(" AND "),
                },
                false,
                None,
            )
            .await?;
        Ok(Response::new(ws_v1::ListClosedWorkflowExecutionsResponse {
            executions: res.executions,
            next_page_token: res.next_page_token,
        }))
    }

    pub(super) async fn ingest_worker_heartbeats_cluster(
        &self,
        scope: &AuthScope,
        is_forwarded: bool,
        namespace: &str,
        identity: &str,
        resource_id: &str,
        heartbeats: Vec<worker_v1::WorkerHeartbeat>,
    ) {
        if heartbeats.is_empty() {
            return;
        }
        let ns_norm = normalize_ns(namespace);
        if !self.strict_registered_namespaces {
            if let Ok(mut g) = self.registered_namespaces.lock() {
                if g.len() < 4096 {
                    g.insert(ns_norm.clone());
                }
            }
        }
        self.worker_heartbeats
            .upsert_batch(&ns_norm, &heartbeats, now_epoch_ms());

        if !is_forwarded {
            let fwd_req = ws_v1::RecordWorkerHeartbeatRequest {
                namespace: namespace.to_string(),
                identity: identity.to_string(),
                worker_heartbeat: heartbeats,
                resource_id: resource_id.to_string(),
            };
            let peers = self.known_remote_peer_grpc_addrs();
            for peer_url in peers {
                let _ = self
                    .forward_unary_to_peer_url::<
                        ws_v1::RecordWorkerHeartbeatRequest,
                        ws_v1::RecordWorkerHeartbeatResponse,
                    >(
                        &peer_url,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
                        Duration::from_secs(3),
                        None,
                        &fwd_req,
                    )
                    .await;
            }
        }
    }

    pub(super) async fn handle_record_worker_heartbeat(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::RecordWorkerHeartbeatRequest>,
    ) -> Result<Response<ws_v1::RecordWorkerHeartbeatResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("identity", &inner.identity)?;
        check_ident_len("resource_id", &inner.resource_id)?;
        scope.check_namespace(&inner.namespace)?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        for hb in &inner.worker_heartbeat {
            check_ident_len("worker_instance_key", &hb.worker_instance_key)?;
            check_ident_len("worker_identity", &hb.worker_identity)?;
            check_ident_len("task_queue", &hb.task_queue)?;
        }
        self.ingest_worker_heartbeats_cluster(
            scope,
            is_forwarded,
            &inner.namespace,
            &inner.identity,
            &inner.resource_id,
            inner.worker_heartbeat,
        )
        .await;
        Ok(Response::new(ws_v1::RecordWorkerHeartbeatResponse {}))
    }

    pub(super) async fn collect_cluster_worker_entries(
        &self,
        scope: &AuthScope,
        is_forwarded: bool,
        namespace: &str,
        include_system_workers: bool,
    ) -> Result<Vec<crate::worker_registry::CandidateWorkerEntry>, Status> {
        use crate::worker_registry::{
            is_system_worker_heartbeat, merge_worker_heartbeat_pair, CandidateWorkerEntry,
        };

        let ns = normalize_ns(namespace);
        let now = now_epoch_ms();

        // 1. Real `WorkerHeartbeat`s recorded locally.
        let mut real_hb_map = self.worker_heartbeats.list_namespace_heartbeats(&ns, now);

        // 2. Local fallback `poller_registry` entries (for legacy pollers that never sent
        //    `RecordWorkerHeartbeat`).
        let mut fallback_pollers: Vec<(String, String)> = Vec::new();
        let mut seen_fallback: HashSet<(String, String)> = HashSet::new();
        if let Ok(guard) = self.poller_registry.lock() {
            for ((p_ns, tq, _kind), id_map) in guard.iter() {
                if p_ns != &ns {
                    continue;
                }
                for (ident, &last_ms) in id_map.iter() {
                    if now.saturating_sub(last_ms) > 120_000 {
                        continue;
                    }
                    let pair = (tq.clone(), ident.clone());
                    if seen_fallback.insert(pair.clone()) {
                        fallback_pollers.push(pair);
                    }
                }
            }
        }

        // 3. Fan out across distinct shard leaders so HAProxy round-robin reads on any replica
        //    observe heartbeats and active pollers from the authoritative cluster leader(s).
        if !is_forwarded {
            let remote_req = ws_v1::ListWorkersRequest {
                namespace: namespace.to_string(),
                include_system_workers: true,
                ..Default::default()
            };
            let mut visited_leaders = HashSet::new();
            for s in self.shards.iter() {
                if !s.is_clustered() || s.is_leader() {
                    continue;
                }
                let Some(addr) = s.known_leader_addr() else {
                    continue;
                };
                if addr.is_empty() || addr == self.local_addr || !visited_leaders.insert(addr) {
                    continue;
                }
                if let Some(Ok(remote)) = self
                    .forward_unary_to_leader_with_timeout::<
                        ws_v1::ListWorkersRequest,
                        ws_v1::ListWorkersResponse,
                    >(
                        s,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
                        Some(Duration::from_secs(4)),
                        &remote_req,
                    )
                    .await
                {
                    let mut remote_real_keys = HashSet::new();
                    #[allow(deprecated)]
                    for wi in remote.workers_info {
                        if let Some(hb) = wi.worker_heartbeat {
                            let wik = hb.worker_instance_key.clone();
                            remote_real_keys.insert(wik.clone());
                            real_hb_map
                                .entry(wik)
                                .and_modify(|existing| {
                                    *existing = merge_worker_heartbeat_pair(existing, &hb);
                                })
                                .or_insert(hb);
                        }
                    }
                    for w in remote.workers {
                        if remote_real_keys.contains(&w.worker_instance_key) {
                            continue;
                        }
                        let pair = (w.task_queue, w.worker_identity);
                        if seen_fallback.insert(pair.clone()) {
                            fallback_pollers.push(pair);
                        }
                    }
                }
            }
        }

        let covered_tq_ident: HashSet<(String, String)> = real_hb_map
            .values()
            .map(|hb| (hb.task_queue.clone(), hb.worker_identity.clone()))
            .collect();

        let mut out = Vec::with_capacity(real_hb_map.len() + fallback_pollers.len());
        for (wik, hb) in real_hb_map {
            if !include_system_workers && is_system_worker_heartbeat(&hb) {
                continue;
            }
            out.push(CandidateWorkerEntry {
                worker_instance_key: wik,
                heartbeat: hb,
                is_real_heartbeat: true,
            });
        }

        for (tq, ident) in fallback_pollers {
            if covered_tq_ident.contains(&(tq.clone(), ident.clone())) {
                continue;
            }
            let synth_key = format!("{tq}:{ident}");
            if out.iter().any(|e| e.worker_instance_key == synth_key) {
                continue;
            }
            let synth_hb = worker_v1::WorkerHeartbeat {
                worker_instance_key: synth_key.clone(),
                worker_identity: ident,
                task_queue: tq,
                sdk_name: "temporal-sdk".to_string(),
                status: 1, // WORKER_STATUS_RUNNING
                ..Default::default()
            };
            if !include_system_workers && is_system_worker_heartbeat(&synth_hb) {
                continue;
            }
            out.push(CandidateWorkerEntry {
                worker_instance_key: synth_key,
                heartbeat: synth_hb,
                is_real_heartbeat: false,
            });
        }

        Ok(out)
    }

    pub(super) async fn handle_list_workers(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListWorkersRequest>,
    ) -> Result<Response<ws_v1::ListWorkersResponse>, Status> {
        use crate::worker_registry::{
            compile_worker_query, paginate_worker_entries, worker_heartbeat_to_list_info,
        };

        let is_forwarded = check_forwarded_header(r.metadata())?;
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;

        let compiled_query = compile_worker_query(&inner.query)?;
        let candidates = self
            .collect_cluster_worker_entries(
                scope,
                is_forwarded,
                &inner.namespace,
                inner.include_system_workers,
            )
            .await?;

        let filtered: Vec<_> = match compiled_query {
            Some(ref q) => candidates
                .into_iter()
                .filter(|c| q.matches(&c.heartbeat))
                .collect(),
            None => candidates,
        };

        let (page, next_page_token) =
            paginate_worker_entries(filtered, inner.page_size, &inner.next_page_token)?;

        let mut workers_info = Vec::with_capacity(page.len());
        let mut workers = Vec::with_capacity(page.len());
        for entry in page {
            workers.push(worker_heartbeat_to_list_info(&entry.heartbeat));
            if entry.is_real_heartbeat {
                workers_info.push(worker_v1::WorkerInfo {
                    worker_heartbeat: Some(entry.heartbeat),
                });
            }
        }

        #[allow(deprecated)]
        Ok(Response::new(ws_v1::ListWorkersResponse {
            workers_info,
            workers,
            next_page_token,
        }))
    }

    async fn fetch_existing_describe(
        &self,
        scope: &AuthScope,
        namespace: &str,
        wf_id: &str,
        run_id: &str,
    ) -> Result<DescribeWorkflowExecutionResponse, Status> {
        check_ident_len("namespace", namespace)?;
        check_ident_len("workflow_id", wf_id)?;
        check_ident_len("run_id", run_id)?;
        if wf_id.trim().is_empty() {
            return Err(Status::not_found("workflow execution not found"));
        }
        scope.check_namespace(namespace)?;
        let desc_req = DescribeWorkflowExecutionRequest {
            namespace: namespace.to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: wf_id.to_string(),
                run_id: run_id.to_string(),
            }),
        };
        let s = self.route_by_ns_workflow_id(namespace, wf_id).clone();
        if let Some(fwd) = self
            .forward_unary_to_leader(
                &s,
                scope,
                "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
                &desc_req,
            )
            .await
        {
            return fwd;
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::DescribeWorkflow {
            req: desc_req,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))?
    }

    pub(super) async fn handle_reset_workflow_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ResetWorkflowExecutionRequest>,
    ) -> Result<Response<ws_v1::ResetWorkflowExecutionResponse>, Status> {
        let is_forwarded = check_forwarded_header(r.metadata())?;
        let inner = r.into_inner();
        let ex = inner.workflow_execution.clone().unwrap_or_default();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("workflow_id", &ex.workflow_id)?;
        check_ident_len("run_id", &ex.run_id)?;
        check_ident_len("request_id", &inner.request_id)?;
        check_ident_len("identity", &inner.identity)?;
        scope.check_namespace(&inner.namespace)?;
        if ex.workflow_id.trim().is_empty() {
            return Err(Status::invalid_argument("workflow_id is required"));
        }
        // A reset creates a run, so it is admitted and billed as a start is.
        self.license_guard.check_new_workflow_admission()?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        let mut charge_guard = if is_forwarded {
            BillableActionGuard::noop()
        } else {
            scope.charge_billable_actions_guarded(1)?
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &ex.workflow_id)
            .clone();
        let ns_for_bill = inner.namespace.clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
                    &inner,
                )
                .await
            {
                if fwd.is_ok() {
                    charge_guard.commit();
                    self.telemetry.record_billable_steps(&ns_for_bill, 1);
                }
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }

        // The whole reset is one shard command: it validates, copies the history, terminates the
        // current run and registers the new one without another request running in between.
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::ResetWorkflow {
            req: inner,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let resp = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        charge_guard.commit();
        if !is_forwarded {
            self.telemetry.record_billable_steps(&ns_for_bill, 1);
        }
        Ok(Response::new(resp))
    }

    /// Reset one workflow of a batch: read its history to find the event its target names, then
    /// reset to it, as Temporal's batch worker does.
    #[allow(clippy::too_many_arguments)]
    async fn batch_reset_one(
        &self,
        scope: &AuthScope,
        shard: &ShardEdgeHandle,
        namespace: &str,
        execution: Option<WorkflowExecution>,
        op: &flux_proto::temporal::api::batch::v1::BatchOperationReset,
        reason: &str,
        request_id: String,
    ) -> Result<(), Status> {
        let target = reset_workflow::BatchResetTarget::from_operation(op)?;
        let finish_event_id = match target {
            reset_workflow::BatchResetTarget::EventId(id) => id,
            _ => {
                let events = self
                    .fetch_full_history(scope, shard, namespace, execution.clone())
                    .await?;
                target.finish_event_id(&events)?
            }
        };
        let (reapply_type, exclude_types) = match op.options.as_ref() {
            Some(options) => (
                options.reset_reapply_type,
                options.reset_reapply_exclude_types.clone(),
            ),
            None => (op.reset_reapply_type, Vec::new()),
        };
        let req = ws_v1::ResetWorkflowExecutionRequest {
            namespace: namespace.to_string(),
            workflow_execution: execution,
            reason: reason.to_string(),
            workflow_task_finish_event_id: finish_event_id,
            request_id,
            reset_reapply_type: reapply_type,
            reset_reapply_exclude_types: exclude_types,
            post_reset_operations: op.post_reset_operations.clone(),
            identity: op.identity.clone(),
        };
        self.handle_reset_workflow_execution(scope, Request::new(req))
            .await
            .map(|_| ())
    }

    /// Every event of one run, read page by page from the shard's leader.
    async fn fetch_full_history(
        &self,
        scope: &AuthScope,
        shard: &ShardEdgeHandle,
        namespace: &str,
        execution: Option<WorkflowExecution>,
    ) -> Result<Vec<HistoryEvent>, Status> {
        let mut events = Vec::new();
        let mut next_page_token = Vec::new();
        loop {
            let req = GetWorkflowExecutionHistoryRequest {
                namespace: namespace.to_string(),
                execution: execution.clone(),
                maximum_page_size: 1000,
                next_page_token,
                ..Default::default()
            };
            let forwarded = self
                .forward_unary_to_leader::<
                    GetWorkflowExecutionHistoryRequest,
                    GetWorkflowExecutionHistoryResponse,
                >(
                    shard,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory",
                    &req,
                )
                .await;
            let page = match forwarded {
                Some(resp) => resp?,
                None => shard.get_history_parked(req).await?,
            };
            events.extend(page.history.map(|h| h.events).unwrap_or_default());
            if page.next_page_token.is_empty() {
                return Ok(events);
            }
            next_page_token = page.next_page_token;
        }
    }

    pub(super) async fn handle_update_workflow_execution_options(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UpdateWorkflowExecutionOptionsRequest>,
    ) -> Result<Response<ws_v1::UpdateWorkflowExecutionOptionsResponse>, Status> {
        let inner = r.into_inner();
        let ex = inner.workflow_execution.unwrap_or_default();
        let _ = self
            .fetch_existing_describe(scope, &inner.namespace, &ex.workflow_id, &ex.run_id)
            .await?;
        // The only options this RPC can change are the worker-versioning override and priority.
        // Flux has neither, so it says so: echoing the request back would tell the caller that
        // an override is in force when nothing was applied.
        Err(Status::unimplemented(
            "UpdateWorkflowExecutionOptions: worker versioning overrides are not supported by Flux",
        ))
    }

    pub(super) async fn handle_pause_workflow_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::PauseWorkflowExecutionRequest>,
    ) -> Result<Response<ws_v1::PauseWorkflowExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &inner.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutateWorkflowPause {
            namespace: inner.namespace,
            workflow_id: inner.workflow_id,
            run_id: inner.run_id,
            is_pause: true,
            identity: inner.identity,
            reason: inner.reason,
            request_id: inner.request_id,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        rx.await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::PauseWorkflowExecutionResponse {}))
    }

    pub(super) async fn handle_unpause_workflow_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UnpauseWorkflowExecutionRequest>,
    ) -> Result<Response<ws_v1::UnpauseWorkflowExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &inner.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutateWorkflowPause {
            namespace: inner.namespace,
            workflow_id: inner.workflow_id,
            run_id: inner.run_id,
            is_pause: false,
            identity: inner.identity,
            reason: inner.reason,
            request_id: inner.request_id,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        rx.await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::UnpauseWorkflowExecutionResponse {}))
    }

    pub(super) async fn handle_pause_activity(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::PauseActivityRequest>,
    ) -> Result<Response<ws_v1::PauseActivityResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let ex = inner.execution.clone().unwrap_or_default();
        if ex.workflow_id.trim().is_empty() {
            return Err(Status::invalid_argument("execution.workflow_id is required"));
        }
        let selector = match inner.activity.clone() {
            Some(ws_v1::pause_activity_request::Activity::Id(id)) if !id.is_empty() => {
                PendingActivitySelector::Id(id)
            }
            Some(ws_v1::pause_activity_request::Activity::Type(ty)) if !ty.is_empty() => {
                PendingActivitySelector::Type(ty)
            }
            _ => {
                return Err(Status::invalid_argument(
                    "either activity id or activity type must be provided",
                ));
            }
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &ex.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: ex.workflow_id,
            run_id: ex.run_id,
            selector,
            op: PendingActivityControlOp::Pause {
                identity: inner.identity,
                reason: inner.reason,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::PauseActivityResponse {}))
    }

    pub(super) async fn handle_unpause_activity(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UnpauseActivityRequest>,
    ) -> Result<Response<ws_v1::UnpauseActivityResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let ex = inner.execution.clone().unwrap_or_default();
        if ex.workflow_id.trim().is_empty() {
            return Err(Status::invalid_argument("execution.workflow_id is required"));
        }
        let selector = match inner.activity.clone() {
            Some(ws_v1::unpause_activity_request::Activity::Id(id)) if !id.is_empty() => {
                PendingActivitySelector::Id(id)
            }
            Some(ws_v1::unpause_activity_request::Activity::Type(ty)) if !ty.is_empty() => {
                PendingActivitySelector::Type(ty)
            }
            Some(ws_v1::unpause_activity_request::Activity::UnpauseAll(true)) => {
                PendingActivitySelector::All
            }
            _ => {
                return Err(Status::invalid_argument(
                    "activity id, activity type, or unpause_all must be provided",
                ));
            }
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &ex.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: ex.workflow_id,
            run_id: ex.run_id,
            selector,
            op: PendingActivityControlOp::Unpause {
                reset_attempts: inner.reset_attempts,
                reset_heartbeat: inner.reset_heartbeat,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::UnpauseActivityResponse {}))
    }

    pub(super) async fn handle_reset_activity(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ResetActivityRequest>,
    ) -> Result<Response<ws_v1::ResetActivityResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let ex = inner.execution.clone().unwrap_or_default();
        if ex.workflow_id.trim().is_empty() {
            return Err(Status::invalid_argument("execution.workflow_id is required"));
        }
        let selector = match inner.activity.clone() {
            Some(ws_v1::reset_activity_request::Activity::Id(id)) if !id.is_empty() => {
                PendingActivitySelector::Id(id)
            }
            Some(ws_v1::reset_activity_request::Activity::Type(ty)) if !ty.is_empty() => {
                PendingActivitySelector::Type(ty)
            }
            Some(ws_v1::reset_activity_request::Activity::MatchAll(true)) => {
                PendingActivitySelector::All
            }
            _ => {
                return Err(Status::invalid_argument(
                    "activity id, activity type, or match_all must be provided",
                ));
            }
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &ex.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetActivity",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: ex.workflow_id,
            run_id: ex.run_id,
            selector,
            op: PendingActivityControlOp::Reset {
                keep_paused: inner.keep_paused,
                reset_heartbeat: inner.reset_heartbeat,
                restore_original_options: inner.restore_original_options,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::ResetActivityResponse {}))
    }

    pub(super) async fn handle_update_activity_options(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UpdateActivityOptionsRequest>,
    ) -> Result<Response<ws_v1::UpdateActivityOptionsResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let ex = inner.execution.clone().unwrap_or_default();
        if ex.workflow_id.trim().is_empty() {
            return Err(Status::invalid_argument("execution.workflow_id is required"));
        }
        let selector = match inner.activity.clone() {
            Some(ws_v1::update_activity_options_request::Activity::Id(id)) if !id.is_empty() => {
                PendingActivitySelector::Id(id)
            }
            Some(ws_v1::update_activity_options_request::Activity::Type(ty)) if !ty.is_empty() => {
                PendingActivitySelector::Type(ty)
            }
            Some(ws_v1::update_activity_options_request::Activity::MatchAll(true)) => {
                PendingActivitySelector::All
            }
            _ => {
                return Err(Status::invalid_argument(
                    "activity id, activity type, or match_all must be provided",
                ));
            }
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &ex.workflow_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityOptions",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let paths = inner
            .update_mask
            .as_ref()
            .map(|m| m.paths.clone())
            .unwrap_or_default();
        let req_opts = inner.activity_options.clone().unwrap_or_default();
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: ex.workflow_id,
            run_id: ex.run_id,
            selector,
            op: PendingActivityControlOp::UpdateOptions {
                options: req_opts,
                paths,
                restore_original: inner.restore_original,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let out_opts = rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::UpdateActivityOptionsResponse {
            activity_options: out_opts.or(inner.activity_options),
        }))
    }
}

fn wrap_multi_op_start_error(start_err: Status) -> Status {
    use prost::Message as _;
    if matches!(
        start_err.code(),
        tonic::Code::InvalidArgument
            | tonic::Code::Unauthenticated
            | tonic::Code::PermissionDenied
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Unavailable
    ) {
        return start_err;
    }
    let inner_details = tonic_types::Status::decode(start_err.details())
        .map(|s| s.details)
        .unwrap_or_default();
    let op0 = multi_operation_execution_failure::OperationStatus {
        code: start_err.code() as i32,
        message: start_err.message().to_string(),
        details: inner_details,
    };
    let op1 = multi_operation_execution_failure::OperationStatus {
        code: tonic::Code::Aborted as i32,
        message: "Operation was aborted.".to_string(),
        details: vec![ProtoAny {
            type_url: "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
                .to_string(),
            value: MultiOperationExecutionAborted {}.encode_to_vec(),
        }],
    };
    status_with_temporal_detail(
        start_err.code(),
        "Update-with-Start could not be executed.",
        "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure",
        &MultiOperationExecutionFailure {
            statuses: vec![op0, op1],
        },
    )
}

fn wrap_multi_op_update_error(upd_err: Status, workflow_was_started: bool) -> Status {
    use prost::Message as _;
    if matches!(
        upd_err.code(),
        tonic::Code::InvalidArgument
            | tonic::Code::Unauthenticated
            | tonic::Code::PermissionDenied
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Unavailable
    ) {
        return upd_err;
    }
    let op0 = if workflow_was_started {
        multi_operation_execution_failure::OperationStatus {
            code: tonic::Code::Ok as i32,
            message: String::new(),
            details: Vec::new(),
        }
    } else {
        multi_operation_execution_failure::OperationStatus {
            code: tonic::Code::Aborted as i32,
            message: "Operation was aborted.".to_string(),
            details: vec![ProtoAny {
                type_url:
                    "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
                        .to_string(),
                value: MultiOperationExecutionAborted {}.encode_to_vec(),
            }],
        }
    };
    let inner_details = tonic_types::Status::decode(upd_err.details())
        .map(|s| s.details)
        .unwrap_or_default();
    let op1 = multi_operation_execution_failure::OperationStatus {
        code: upd_err.code() as i32,
        message: upd_err.message().to_string(),
        details: inner_details,
    };
    status_with_temporal_detail(
        upd_err.code(),
        format!(
            "MultiOperation could not be executed: Update failed: {}",
            upd_err.message()
        ),
        "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure",
        &MultiOperationExecutionFailure {
            statuses: vec![op0, op1],
        },
    )
}

impl TemporalWorkflowServiceServer {
    pub(super) async fn handle_execute_multi_operation(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ExecuteMultiOperationRequest>,
    ) -> Result<Response<ws_v1::ExecuteMultiOperationResponse>, Status> {
        use ws_v1::execute_multi_operation_request::operation::Operation as ReqOp;
        use ws_v1::execute_multi_operation_response::{
            response::Response as RespVariant, Response as RespItem,
        };

        let is_forwarded = is_forwarded_request(&r)?;
        let multi_caller_to = crate::grpc_server::caller_timeout(r.metadata());
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        if inner.operations.len() != 2 {
            return Err(Status::invalid_argument(
                "ExecuteMultiOperation requires exactly 2 operations: [StartWorkflow, UpdateWorkflow]",
            ));
        }
        let mut start_req = match inner.operations[0].operation.clone() {
            Some(ReqOp::StartWorkflow(sr)) => sr,
            _ => {
                return Err(Status::invalid_argument(
                    "ExecuteMultiOperation operations[0] must be StartWorkflow",
                ));
            }
        };
        let mut upd_req = match inner.operations[1].operation.clone() {
            Some(ReqOp::UpdateWorkflow(ur)) => ur,
            _ => {
                return Err(Status::invalid_argument(
                    "ExecuteMultiOperation operations[1] must be UpdateWorkflow",
                ));
            }
        };

        if start_req.namespace.trim().is_empty() {
            start_req.namespace = inner.namespace.clone();
        }
        let ns = self.authorize_namespace(scope, &start_req.namespace)?;
        inner.namespace = ns.clone();
        start_req.namespace = ns.clone();
        upd_req.namespace = ns.clone();

        if start_req.workflow_id.is_empty() {
            return Err(Status::invalid_argument(
                "StartWorkflow.workflow_id is required",
            ));
        }
        if !start_req.cron_schedule.is_empty() {
            return Err(Status::invalid_argument(
                "StartWorkflow.cron_schedule cannot be set in ExecuteMultiOperation",
            ));
        }
        if let Some(ref ex) = upd_req.workflow_execution {
            if !ex.workflow_id.is_empty() && ex.workflow_id != start_req.workflow_id {
                return Err(Status::invalid_argument(
                    "UpdateWorkflow.workflow_execution.workflow_id must match StartWorkflow.workflow_id",
                ));
            }
            if !ex.run_id.is_empty() {
                return Err(Status::invalid_argument(
                    "UpdateWorkflow.workflow_execution.run_id cannot be set in ExecuteMultiOperation",
                ));
            }
        }
        check_ident_len("workflow_id", &start_req.workflow_id)?;
        check_ident_len("request_id", &start_req.request_id)?;
        check_ident_len("identity", &start_req.identity)?;
        validate_opt_duration(
            start_req.workflow_execution_timeout.as_ref(),
            "workflow_execution_timeout",
        )?;
        validate_opt_duration(
            start_req.workflow_run_timeout.as_ref(),
            "workflow_run_timeout",
        )?;
        validate_opt_duration(
            start_req.workflow_task_timeout.as_ref(),
            "workflow_task_timeout",
        )?;
        validate_opt_retry_policy(start_req.retry_policy.as_ref(), "retry_policy")?;
        check_memo_and_sa_ident_lens(start_req.memo.as_ref(), start_req.search_attributes.as_ref())?;
        self.license_guard.check_new_workflow_admission()?;
        let start_blobs = crate::grpc_server::start_workflow_blob_bytes(&start_req);
        let upd_blobs = crate::grpc_server::update_request_blob_bytes(upd_req.request.as_ref());
        scope.check_blob_size(start_blobs.saturating_add(upd_blobs))?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        if let Some(ref sa) = start_req.search_attributes {
            self.visibility.register_search_attributes(
                &ns,
                sa.indexed_fields.keys().map(String::as_str),
            );
        }

        {
            let meta = upd_req
                .request
                .get_or_insert_with(UpdateRequest::default)
                .meta
                .get_or_insert_with(UpdateMeta::default);
            if meta.update_id.is_empty() {
                meta.update_id = next_unique_update_id();
            }
        }
        let upd_id_copy = upd_req
            .request
            .as_ref()
            .and_then(|rq| rq.meta.as_ref())
            .map(|m| m.update_id.clone())
            .unwrap_or_default();
        inner.operations[0].operation = Some(ReqOp::StartWorkflow(start_req.clone()));
        inner.operations[1].operation = Some(ReqOp::UpdateWorkflow(upd_req.clone()));

        let mut charge_guard = if !is_forwarded {
            scope.charge_billable_actions_guarded(2)?
        } else {
            BillableActionGuard::noop()
        };

        let wf_id = start_req.workflow_id.clone();
        let s = self.route_by_ns_workflow_id(&ns, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader_with_timeout(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
                    multi_caller_to,
                    &inner,
                )
                .await
            {
                if fwd.is_ok() {
                    charge_guard.commit();
                    self.telemetry.record_billable_steps(&ns, 2);
                }
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }

        let wait_dur = multi_caller_to
            .map(|d| d.min(Duration::from_secs(20)))
            .unwrap_or(Duration::from_secs(20));
        let caller_deadline_hits_first =
            multi_caller_to.is_some_and(|d| d < Duration::from_secs(20));
        let deadline_instant = tokio::time::Instant::now() + wait_dur;

        // Execute Start + Update admission atomically on the owning shard, with Temporal's
        // single server-side retry (`service/history/api/multioperation/api.go`) if we attached
        // to an already-running workflow that closed before accepting the update.
        let mut attempt = 0usize;
        let (start_resp, upd_resp) = loop {
            let (m_tx, m_rx) = oneshot::channel();
            s.tx.send(ShardRpcCommand::ExecuteUpdateWithStart {
                start_req: Box::new(start_req.clone()),
                upd_req: Box::new(upd_req.clone()),
                reply: m_tx,
            })
            .map_err(|_| Status::unavailable("shard stopped"))?;
            let shard_outcome = m_rx
                .await
                .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;

            let (sr, workflow_was_started, update_wait) = match shard_outcome {
                crate::grpc_server::MultiOpShardOutcome::StartErr(st_err) => {
                    return Err(wrap_multi_op_start_error(st_err));
                }
                crate::grpc_server::MultiOpShardOutcome::UpdateErr {
                    workflow_was_started,
                    err,
                } => {
                    if !workflow_was_started
                        && err.code() == tonic::Code::NotFound
                        && err.message() == crate::grpc_server::ABORTED_BY_CLOSING_WORKFLOW_MSG
                    {
                        if attempt == 0 {
                            attempt += 1;
                            continue;
                        }
                        return Err(wrap_multi_op_update_error(
                            Status::aborted(err.message().to_string()),
                            false,
                        ));
                    }
                    return Err(wrap_multi_op_update_error(err, workflow_was_started));
                }
                crate::grpc_server::MultiOpShardOutcome::Ready {
                    start_resp,
                    workflow_was_started,
                    update_outcome,
                } => (start_resp, workflow_was_started, update_outcome),
            };

            let target_run_id = sr.run_id.clone();
            let ur = match update_wait {
                crate::grpc_server::MultiOpUpdateWait::Immediate(resp) => resp,
                crate::grpc_server::MultiOpUpdateWait::Waiter(u_rx) => {
                    match tokio::time::timeout_at(deadline_instant, u_rx).await {
                        Ok(Ok(Ok(resp))) => resp,
                        Ok(Ok(Err(upd_err))) => {
                            if !workflow_was_started
                                && upd_err.code() == tonic::Code::NotFound
                                && upd_err.message()
                                    == crate::grpc_server::ABORTED_BY_CLOSING_WORKFLOW_MSG
                            {
                                if attempt == 0 {
                                    attempt += 1;
                                    continue;
                                }
                                return Err(wrap_multi_op_update_error(
                                    Status::aborted(upd_err.message().to_string()),
                                    false,
                                ));
                            }
                            return Err(wrap_multi_op_update_error(upd_err, workflow_was_started));
                        }
                        Ok(Err(_)) => {
                            return Err(Status::unavailable("request dropped by the shard; retry"));
                        }
                        Err(_) if caller_deadline_hits_first => {
                            return Err(Status::deadline_exceeded("workflow update timed out"));
                        }
                        Err(_) => {
                            let (ptx, prx) = oneshot::channel();
                            let _ = s.tx.send(ShardRpcCommand::PeekWorkflowUpdateStage {
                                namespace: ns.clone(),
                                workflow_id: wf_id.clone(),
                                run_id: target_run_id.clone(),
                                update_id: upd_id_copy.clone(),
                                reply: ptx,
                            });
                            if let Ok(Some((uref, stage, outcome))) = prx.await {
                                UpdateWorkflowExecutionResponse {
                                    update_ref: Some(uref),
                                    outcome,
                                    stage,
                                    ..Default::default()
                                }
                            } else {
                                return Err(Status::deadline_exceeded("workflow update timed out"));
                            }
                        }
                    }
                }
            };
            break (sr, ur);
        };

        charge_guard.commit();
        if !is_forwarded {
            self.telemetry.record_billable_steps(&ns, 2);
        }
        Ok(Response::new(ws_v1::ExecuteMultiOperationResponse {
            responses: vec![
                RespItem {
                    response: Some(RespVariant::StartWorkflow(start_resp)),
                },
                RespItem {
                    response: Some(RespVariant::UpdateWorkflow(upd_resp)),
                },
            ],
        }))
    }

    pub(super) async fn handle_start_batch_operation(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::StartBatchOperationRequest>,
    ) -> Result<Response<ws_v1::StartBatchOperationResponse>, Status> {
        use ws_v1::start_batch_operation_request::Operation as BatchOp;

        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("job_id", &inner.job_id)?;
        check_ident_len("reason", &inner.reason)?;
        if inner.job_id.trim().is_empty() {
            return Err(Status::invalid_argument("job_id is required"));
        }
        if inner.reason.trim().is_empty() {
            return Err(Status::invalid_argument("reason is required"));
        }
        let Some(op) = inner.operation.clone() else {
            return Err(Status::invalid_argument("operation is required"));
        };
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        inner.namespace = ns.clone();
        self.license_guard.check_new_workflow_admission()?;

        if !is_forwarded {
            if let Some(s0) = self.shards.first() {
                if let Some(fwd) = self
                    .forward_unary_to_leader(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/StartBatchOperation",
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
        }

        let job_id_trimmed = inner.job_id.trim().to_string();
        let job_key = (ns.clone(), job_id_trimmed.clone());
        let already_exists = {
            let guard = self
                .batch_jobs
                .read()
                .unwrap_or_else(|e| e.into_inner());
            guard.contains_key(&job_key)
        } || self
            .visibility
            .get_batch_operation(&ns, &job_id_trimmed)
            .is_some();
        if already_exists {
            return Err(Status::already_exists(format!(
                "batch operation '{}' already exists",
                inner.job_id
            )));
        }

        let (op_type, identity) = match &op {
            BatchOp::TerminationOperation(t) => (1, t.identity.clone()),
            BatchOp::CancellationOperation(c) => (2, c.identity.clone()),
            BatchOp::SignalOperation(sg) => {
                if sg.signal.trim().is_empty() {
                    return Err(Status::invalid_argument("signal name is required"));
                }
                (3, sg.identity.clone())
            }
            BatchOp::DeletionOperation(d) => (4, d.identity.clone()),
            BatchOp::ResetOperation(rs) => (5, rs.identity.clone()),
            _ => {
                return Err(Status::invalid_argument(
                    "unsupported batch operation variant",
                ));
            }
        };

        #[allow(deprecated)]
        let mut targets: Vec<(String, String)> = if !inner.executions.is_empty() {
            inner
                .executions
                .iter()
                .filter(|e| !e.workflow_id.is_empty())
                .map(|e| (e.workflow_id.clone(), e.run_id.clone()))
                .collect()
        } else {
            let mut acc = Vec::new();
            let mut next_tok = Vec::new();
            for _ in 0..20 {
                let page = self
                    .execute_list_workflow_executions_internal(
                        scope,
                        ListWorkflowExecutionsRequest {
                            namespace: ns.clone(),
                            page_size: 500,
                            next_page_token: next_tok,
                            query: inner.visibility_query.clone(),
                        },
                        false,
                        None,
                    )
                    .await?;
                for info in page.executions {
                    if let Some(ex) = info.execution {
                        if !ex.workflow_id.is_empty() {
                            acc.push((ex.workflow_id, ex.run_id));
                        }
                    }
                }
                if page.next_page_token.is_empty() {
                    break;
                }
                next_tok = page.next_page_token;
            }
            acc
        };
        targets.dedup();

        let start_ms = now_epoch_ms();
        let total_count = targets.len() as i64;
        let running_rec = BatchJobRecord {
            namespace: ns.clone(),
            job_id: job_id_trimmed.clone(),
            operation_type: op_type,
            state: 1, // BATCH_OPERATION_STATE_RUNNING
            start_time_ms: start_ms,
            close_time_ms: None,
            total_count,
            complete_count: 0,
            failure_count: 0,
            identity: identity.clone(),
            reason: inner.reason.clone(),
        };
        let running_stored = self
            .visibility
            .upsert_batch_operation(running_rec.clone())
            .unwrap_or(running_rec);
        {
            let mut guard = self
                .batch_jobs
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if guard.len() >= 1024 {
                if let Some(oldest_k) = guard
                    .iter()
                    .min_by_key(|(_, v)| v.start_time_ms)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_k);
                }
            }
            guard.insert(job_key.clone(), running_stored.clone());
        }
        self.replicate_batch_operation_to_peers(&running_stored).await;

        let mut complete_count = 0i64;
        let mut failure_count = 0i64;
        for (idx, (wf_id, run_id)) in targets.into_iter().enumerate() {
            let target_shard = self.route_by_ns_workflow_id(&ns, &wf_id).clone();
            let exec_opt = Some(WorkflowExecution {
                workflow_id: wf_id.clone(),
                run_id: run_id.clone(),
            });
            let res: Result<(), Status> = match &op {
                BatchOp::TerminationOperation(t) => {
                    let req = TerminateWorkflowExecutionRequest {
                        namespace: ns.clone(),
                        workflow_execution: exec_opt,
                        reason: inner.reason.clone(),
                        details: t.details.clone(),
                        identity: t.identity.clone(),
                        ..Default::default()
                    };
                    if let Some(fwd) = self
                        .forward_unary_to_leader::<
                            TerminateWorkflowExecutionRequest,
                            TerminateWorkflowExecutionResponse,
                        >(
                            &target_shard,
                            scope,
                            "/temporal.api.workflowservice.v1.WorkflowService/TerminateWorkflowExecution",
                            &req,
                        )
                        .await
                    {
                        fwd.map(|_| ())
                    } else {
                        let (tx, rx) = oneshot::channel();
                        target_shard
                            .tx
                            .send(ShardRpcCommand::TerminateWorkflow { req, reply: tx })
                            .map_err(|_| Status::unavailable("shard stopped"))?;
                        rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))?.map(|_| ())
                    }
                }
                BatchOp::CancellationOperation(c) => {
                    let req = RequestCancelWorkflowExecutionRequest {
                        namespace: ns.clone(),
                        workflow_execution: exec_opt,
                        identity: c.identity.clone(),
                        request_id: format!("batch-cancel-{}-{idx}", inner.job_id),
                        reason: inner.reason.clone(),
                        ..Default::default()
                    };
                    if let Some(fwd) = self
                        .forward_unary_to_leader::<
                            RequestCancelWorkflowExecutionRequest,
                            RequestCancelWorkflowExecutionResponse,
                        >(
                            &target_shard,
                            scope,
                            "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelWorkflowExecution",
                            &req,
                        )
                        .await
                    {
                        fwd.map(|_| ())
                    } else {
                        let (tx, rx) = oneshot::channel();
                        target_shard
                            .tx
                            .send(ShardRpcCommand::RequestCancelWorkflow { req, reply: tx })
                            .map_err(|_| Status::unavailable("shard stopped"))?;
                        rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))?.map(|_| ())
                    }
                }
                BatchOp::SignalOperation(sg) => {
                    let req = SignalWorkflowExecutionRequest {
                        namespace: ns.clone(),
                        workflow_execution: exec_opt,
                        signal_name: sg.signal.clone(),
                        input: sg.input.clone(),
                        identity: sg.identity.clone(),
                        request_id: format!("batch-sig-{}-{idx}", inner.job_id),
                        header: sg.header.clone(),
                        ..Default::default()
                    };
                    if let Some(fwd) = self
                        .forward_unary_to_leader::<
                            SignalWorkflowExecutionRequest,
                            SignalWorkflowExecutionResponse,
                        >(
                            &target_shard,
                            scope,
                            "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution",
                            &req,
                        )
                        .await
                    {
                        fwd.map(|_| ())
                    } else {
                        let (tx, rx) = oneshot::channel();
                        target_shard
                            .tx
                            .send(ShardRpcCommand::SignalWorkflow { req, reply: tx })
                            .map_err(|_| Status::unavailable("shard stopped"))?;
                        rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))?.map(|_| ())
                    }
                }
                BatchOp::DeletionOperation(_) => {
                    let req = DeleteWorkflowExecutionRequest {
                        namespace: ns.clone(),
                        workflow_execution: exec_opt,
                    };
                    if let Some(fwd) = self
                        .forward_unary_to_leader::<
                            DeleteWorkflowExecutionRequest,
                            DeleteWorkflowExecutionResponse,
                        >(
                            &target_shard,
                            scope,
                            "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowExecution",
                            &req,
                        )
                        .await
                    {
                        fwd.map(|_| ())
                    } else {
                        let (tx, rx) = oneshot::channel();
                        target_shard
                            .tx
                            .send(ShardRpcCommand::DeleteWorkflow { req, reply: tx })
                            .map_err(|_| Status::unavailable("shard stopped"))?;
                        rx.await.map_err(|_| Status::unavailable("request dropped by the shard; retry"))?.map(|_| ())
                    }
                }
                BatchOp::ResetOperation(rs) => {
                    let request_id = format!("batch-reset-{}-{idx}", inner.job_id);
                    self.batch_reset_one(scope, &target_shard, &ns, exec_opt, rs, &inner.reason, request_id)
                        .await
                }
                _ => Err(Status::invalid_argument("unsupported batch operation")),
            };

            match res {
                Ok(()) => complete_count += 1,
                Err(st) if st.code() == tonic::Code::NotFound => complete_count += 1,
                Err(_) => failure_count += 1,
            }
        }

        let close_ms = now_epoch_ms();
        let completed_candidate = BatchJobRecord {
            namespace: ns.clone(),
            job_id: job_id_trimmed,
            operation_type: op_type,
            state: 2, // BATCH_OPERATION_STATE_COMPLETED
            start_time_ms: start_ms,
            close_time_ms: Some(close_ms),
            total_count,
            complete_count,
            failure_count,
            identity,
            reason: inner.reason,
        };
        let final_stored = self
            .visibility
            .upsert_batch_operation(completed_candidate.clone())
            .unwrap_or(completed_candidate);
        {
            let mut guard = self
                .batch_jobs
                .write()
                .unwrap_or_else(|e| e.into_inner());
            guard.insert(job_key, final_stored.clone());
        }
        self.replicate_batch_operation_to_peers(&final_stored).await;

        Ok(Response::new(ws_v1::StartBatchOperationResponse {}))
    }

    pub(super) async fn handle_list_batch_operations(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListBatchOperationsRequest>,
    ) -> Result<Response<ws_v1::ListBatchOperationsResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        inner.namespace = ns.clone();
        if !is_forwarded {
            if let Some(s0) = self.shards.first() {
                if let Some(fwd) = self
                    .forward_unary_to_leader(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/ListBatchOperations",
                        &inner,
                    )
                    .await
                {
                    return fwd.map(Response::new);
                }
            }
        }
        let limit = if inner.page_size <= 0 {
            100usize
        } else {
            (inner.page_size as usize).min(1000)
        };
        let mut by_job: HashMap<String, BatchJobRecord> = HashMap::new();
        for rec in self.visibility.list_batch_operations(&ns, limit) {
            by_job.insert(rec.job_id.clone(), rec);
        }
        {
            let guard = self
                .batch_jobs
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for rec in guard.values().filter(|j| j.namespace == ns) {
                by_job
                    .entry(rec.job_id.clone())
                    .and_modify(|existing| {
                        if rec.state > existing.state
                            || (rec.state == existing.state
                                && rec.close_time_ms > existing.close_time_ms)
                        {
                            *existing = rec.clone();
                        }
                    })
                    .or_insert_with(|| rec.clone());
            }
        }
        if !is_forwarded {
            for peer_url in self.known_remote_peer_grpc_addrs() {
                if let Ok(remote) = self
                    .forward_unary_to_peer_url::<
                        ws_v1::ListBatchOperationsRequest,
                        ws_v1::ListBatchOperationsResponse,
                    >(
                        &peer_url,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/ListBatchOperations",
                        Duration::from_secs(2),
                        None,
                        &inner,
                    )
                    .await
                {
                    for info in remote.operation_info {
                        let start_ms = info
                            .start_time
                            .as_ref()
                            .map(proto_ts_to_millis)
                            .unwrap_or(0);
                        let close_ms = info.close_time.as_ref().map(proto_ts_to_millis);
                        let synth = BatchJobRecord {
                            namespace: ns.clone(),
                            job_id: info.job_id.clone(),
                            operation_type: info.operation_type,
                            state: info.state,
                            start_time_ms: start_ms,
                            close_time_ms: close_ms,
                            total_count: 0,
                            complete_count: 0,
                            failure_count: 0,
                            identity: String::new(),
                            reason: String::new(),
                        };
                        by_job
                            .entry(info.job_id)
                            .and_modify(|existing| {
                                if synth.state > existing.state {
                                    existing.state = synth.state;
                                    existing.close_time_ms =
                                        synth.close_time_ms.or(existing.close_time_ms);
                                }
                            })
                            .or_insert(synth);
                    }
                }
            }
        }
        let mut recs: Vec<BatchJobRecord> = by_job.into_values().collect();
        recs.sort_by(|a, b| {
            b.start_time_ms
                .cmp(&a.start_time_ms)
                .then_with(|| b.job_id.cmp(&a.job_id))
        });
        let operation_info = recs
            .into_iter()
            .take(limit)
            .map(|j| flux_proto::temporal::api::batch::v1::BatchOperationInfo {
                job_id: j.job_id,
                state: j.state,
                start_time: Some(ProtoTimestamp::from_epoch_millis(j.start_time_ms)),
                close_time: j.close_time_ms.map(ProtoTimestamp::from_epoch_millis),
                operation_type: j.operation_type,
            })
            .collect();
        Ok(Response::new(ws_v1::ListBatchOperationsResponse {
            operation_info,
            next_page_token: Vec::new(),
        }))
    }

    pub(super) async fn handle_describe_batch_operation(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DescribeBatchOperationRequest>,
    ) -> Result<Response<ws_v1::DescribeBatchOperationResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("job_id", &inner.job_id)?;
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        inner.namespace = ns.clone();
        if !is_forwarded {
            if let Some(s0) = self.shards.first() {
                if let Some(fwd) = self
                    .forward_unary_to_leader(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeBatchOperation",
                        &inner,
                    )
                    .await
                {
                    if let Ok(resp) = fwd {
                        return Ok(Response::new(resp));
                    }
                }
            }
        }
        let job_id_trimmed = inner.job_id.trim().to_string();
        let mem_rec = {
            let guard = self
                .batch_jobs
                .read()
                .unwrap_or_else(|e| e.into_inner());
            guard.get(&(ns.clone(), job_id_trimmed.clone())).cloned()
        };
        let vis_rec = self.visibility.get_batch_operation(&ns, &job_id_trimmed);
        let local_rec = match (vis_rec, mem_rec) {
            (Some(v), Some(m)) => {
                if m.state > v.state {
                    Some(m)
                } else {
                    Some(v)
                }
            }
            (Some(v), None) => Some(v),
            (None, Some(m)) => Some(m),
            (None, None) => None,
        };
        if let Some(rec) = local_rec {
            return Ok(Response::new(ws_v1::DescribeBatchOperationResponse {
                operation_type: rec.operation_type,
                job_id: rec.job_id,
                state: rec.state,
                start_time: Some(ProtoTimestamp::from_epoch_millis(rec.start_time_ms)),
                close_time: rec.close_time_ms.map(ProtoTimestamp::from_epoch_millis),
                total_operation_count: rec.total_count,
                complete_operation_count: rec.complete_count,
                failure_operation_count: rec.failure_count,
                identity: rec.identity,
                reason: rec.reason,
                ..Default::default()
            }));
        }
        if !is_forwarded {
            for peer_url in self.known_remote_peer_grpc_addrs() {
                if let Ok(remote) = self
                    .forward_unary_to_peer_url::<
                        ws_v1::DescribeBatchOperationRequest,
                        ws_v1::DescribeBatchOperationResponse,
                    >(
                        &peer_url,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeBatchOperation",
                        Duration::from_secs(2),
                        None,
                        &inner,
                    )
                    .await
                {
                    let recovered = BatchJobRecord {
                        namespace: ns.clone(),
                        job_id: remote.job_id.clone(),
                        operation_type: remote.operation_type,
                        state: remote.state,
                        start_time_ms: remote
                            .start_time
                            .as_ref()
                            .map(proto_ts_to_millis)
                            .unwrap_or(0),
                        close_time_ms: remote.close_time.as_ref().map(proto_ts_to_millis),
                        total_count: remote.total_operation_count,
                        complete_count: remote.complete_operation_count,
                        failure_count: remote.failure_operation_count,
                        identity: remote.identity.clone(),
                        reason: remote.reason.clone(),
                    };
                    if let Ok(stored) = self.visibility.upsert_batch_operation(recovered) {
                        if let Ok(mut guard) = self.batch_jobs.write() {
                            guard.insert((stored.namespace.clone(), stored.job_id.clone()), stored);
                        }
                    }
                    return Ok(Response::new(remote));
                }
            }
        }
        Err(Status::not_found(format!(
            "batch operation '{}' not found",
            inner.job_id
        )))
    }

    pub(super) async fn handle_stop_batch_operation(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::StopBatchOperationRequest>,
    ) -> Result<Response<ws_v1::StopBatchOperationResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("job_id", &inner.job_id)?;
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        inner.namespace = ns.clone();
        if !is_forwarded {
            if let Some(s0) = self.shards.first() {
                if let Some(fwd) = self
                    .forward_unary_to_leader(
                        s0,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/StopBatchOperation",
                        &inner,
                    )
                    .await
                {
                    if let Ok(resp) = fwd {
                        return Ok(Response::new(resp));
                    }
                }
            }
        }
        let job_id_trimmed = inner.job_id.trim().to_string();
        let now_ms = now_epoch_ms();
        let mut stopped_opt = self
            .visibility
            .stop_batch_operation(&ns, &job_id_trimmed, &inner.reason, now_ms)
            .map_err(Status::internal)?;
        if stopped_opt.is_none() {
            let mut guard = self
                .batch_jobs
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(rec) = guard.get_mut(&(ns.clone(), job_id_trimmed.clone())) {
                if rec.state == 1 {
                    rec.state = 3; // BATCH_OPERATION_STATE_FAILED / stopped
                    rec.close_time_ms = Some(now_ms);
                    if !inner.reason.is_empty() {
                        rec.reason = inner.reason.clone();
                    }
                }
                let cloned = rec.clone();
                drop(guard);
                let _ = self.visibility.upsert_batch_operation(cloned.clone());
                stopped_opt = Some(cloned);
            }
        }
        if stopped_opt.is_none() && !is_forwarded {
            for peer_url in self.known_remote_peer_grpc_addrs() {
                if let Ok(remote) = self
                    .forward_unary_to_peer_url::<
                        ws_v1::DescribeBatchOperationRequest,
                        ws_v1::DescribeBatchOperationResponse,
                    >(
                        &peer_url,
                        scope,
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeBatchOperation",
                        Duration::from_secs(2),
                        None,
                        &ws_v1::DescribeBatchOperationRequest {
                            namespace: ns.clone(),
                            job_id: job_id_trimmed.clone(),
                        },
                    )
                    .await
                {
                    let mut recovered = BatchJobRecord {
                        namespace: ns.clone(),
                        job_id: remote.job_id,
                        operation_type: remote.operation_type,
                        state: remote.state,
                        start_time_ms: remote
                            .start_time
                            .as_ref()
                            .map(proto_ts_to_millis)
                            .unwrap_or(0),
                        close_time_ms: remote.close_time.as_ref().map(proto_ts_to_millis),
                        total_count: remote.total_operation_count,
                        complete_count: remote.complete_operation_count,
                        failure_count: remote.failure_operation_count,
                        identity: remote.identity,
                        reason: remote.reason,
                    };
                    if recovered.state == 1 {
                        recovered.state = 3;
                        recovered.close_time_ms = Some(now_ms);
                        if !inner.reason.is_empty() {
                            recovered.reason = inner.reason.clone();
                        }
                    }
                    let stored = self
                        .visibility
                        .upsert_batch_operation(recovered.clone())
                        .unwrap_or(recovered);
                    stopped_opt = Some(stored);
                    break;
                }
            }
        }
        let Some(stopped_rec) = stopped_opt else {
            return Err(Status::not_found(format!(
                "batch operation '{}' not found",
                inner.job_id
            )));
        };
        {
            let mut guard = self
                .batch_jobs
                .write()
                .unwrap_or_else(|e| e.into_inner());
            guard.insert((ns, job_id_trimmed), stopped_rec.clone());
        }
        self.replicate_batch_operation_to_peers(&stopped_rec).await;
        Ok(Response::new(ws_v1::StopBatchOperationResponse {}))
    }

    pub(super) async fn handle_get_worker_build_id_compatibility(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::GetWorkerBuildIdCompatibilityRequest>,
    ) -> Result<Response<ws_v1::GetWorkerBuildIdCompatibilityResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("task_queue", &inner.task_queue)?;
        scope.check_namespace(&inner.namespace)?;
        Ok(Response::new(ws_v1::GetWorkerBuildIdCompatibilityResponse {
            major_version_sets: Vec::new(),
        }))
    }

    pub(super) async fn handle_get_worker_versioning_rules(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::GetWorkerVersioningRulesRequest>,
    ) -> Result<Response<ws_v1::GetWorkerVersioningRulesResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("task_queue", &inner.task_queue)?;
        scope.check_namespace(&inner.namespace)?;
        Ok(Response::new(ws_v1::GetWorkerVersioningRulesResponse {
            assignment_rules: Vec::new(),
            compatible_redirect_rules: Vec::new(),
            conflict_token: Vec::new(),
        }))
    }

    pub(super) async fn handle_list_worker_deployments(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListWorkerDeploymentsRequest>,
    ) -> Result<Response<ws_v1::ListWorkerDeploymentsResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        scope.check_namespace(&inner.namespace)?;
        Ok(Response::new(ws_v1::ListWorkerDeploymentsResponse {
            next_page_token: Vec::new(),
            worker_deployments: Vec::new(),
        }))
    }

    pub(super) async fn handle_describe_worker_deployment(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DescribeWorkerDeploymentRequest>,
    ) -> Result<Response<ws_v1::DescribeWorkerDeploymentResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("deployment_name", &inner.deployment_name)?;
        scope.check_namespace(&inner.namespace)?;
        Err(Status::not_found(format!(
            "worker deployment '{}' not found",
            inner.deployment_name
        )))
    }

    pub(super) async fn handle_start_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::StartActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::StartActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("identity", &inner.identity)?;
        check_ident_len("request_id", &inner.request_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        if inner
            .activity_type
            .as_ref()
            .is_none_or(|a| a.name.trim().is_empty())
        {
            return Err(Status::invalid_argument("activity_type is required"));
        }
        if inner
            .task_queue
            .as_ref()
            .is_none_or(|t| t.name.trim().is_empty())
        {
            return Err(Status::invalid_argument("task_queue is required"));
        }
        let has_s2c = inner
            .schedule_to_close_timeout
            .as_ref()
            .is_some_and(|d| d.seconds > 0 || d.nanos > 0);
        let has_st2c = inner
            .start_to_close_timeout
            .as_ref()
            .is_some_and(|d| d.seconds > 0 || d.nanos > 0);
        if !has_s2c && !has_st2c {
            return Err(Status::invalid_argument(
                "either schedule_to_close_timeout or start_to_close_timeout must be set",
            ));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        scope.check_payload_size(prost::Message::encoded_len(&inner))?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/StartActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let ns_for_bill = inner.namespace.clone();
        let mut bill_guard = scope.charge_billable_actions_guarded(1)?;
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::StartStandaloneActivity {
            req: Box::new(inner),
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let resp = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        bill_guard.commit();
        self.telemetry.record_billable_steps(&ns_for_bill, 1);
        Ok(Response::new(resp))
    }

    pub(super) async fn handle_describe_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DescribeActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::DescribeActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::DescribeStandaloneActivity {
            req: inner,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let resp = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(resp))
    }

    pub(super) async fn handle_poll_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::PollActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::PollActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let caller_timeout = crate::grpc_server::caller_timeout(r.metadata());
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader_with_timeout(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/PollActivityExecution",
                    caller_timeout,
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }

        let default_poll = Duration::from_secs(20);
        let has_explicit_deadline = caller_timeout.is_some();
        let wait_dur = caller_timeout
            .map(|d| d.min(Duration::from_secs(60)))
            .unwrap_or(default_poll);
        let deadline = Instant::now() + wait_dur;

        loop {
            let notified = s.workflow_completed_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (tx, rx) = oneshot::channel();
            s.tx.send(ShardRpcCommand::DescribeStandaloneActivity {
                req: ws_v1::DescribeActivityExecutionRequest {
                    namespace: inner.namespace.clone(),
                    activity_id: inner.activity_id.clone(),
                    run_id: inner.run_id.clone(),
                    include_outcome: true,
                    ..Default::default()
                },
                reply: tx,
            })
            .map_err(|_| Status::unavailable("shard stopped"))?;
            let desc = rx
                .await
                .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
            if desc.outcome.is_some() {
                return Ok(Response::new(ws_v1::PollActivityExecutionResponse {
                    run_id: desc.run_id,
                    outcome: desc.outcome,
                    ..Default::default()
                }));
            }

            let now_inst = Instant::now();
            if now_inst >= deadline {
                if has_explicit_deadline && caller_timeout.unwrap_or(default_poll) < default_poll {
                    return Err(Status::deadline_exceeded(
                        "context deadline exceeded before activity execution completed",
                    ));
                }
                return Ok(Response::new(ws_v1::PollActivityExecutionResponse {
                    run_id: desc.run_id,
                    outcome: None,
                    ..Default::default()
                }));
            }
            let slice = (deadline - now_inst).min(Duration::from_millis(250));
            let _ = tokio::time::timeout(slice, notified).await;
        }
    }

    pub(super) async fn handle_request_cancel_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::RequestCancelActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::RequestCancelActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::CancelStandaloneActivity {
            req: inner,
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let resp = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(resp))
    }

    pub(super) async fn handle_terminate_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::TerminateActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::TerminateActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/TerminateActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::TerminateWorkflow {
            req: TerminateWorkflowExecutionRequest {
                namespace: inner.namespace,
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: wf_id,
                    run_id: inner.run_id,
                }),
                reason: inner.reason,
                identity: inner.identity,
                ..Default::default()
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::TerminateActivityExecutionResponse {}))
    }

    pub(super) async fn handle_delete_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::DeleteActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::DeleteActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let wf_id = standalone_wf_id(&inner.activity_id);
        let s = self.route_by_ns_workflow_id(&inner.namespace, &wf_id).clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/DeleteActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::DeleteWorkflow {
            req: DeleteWorkflowExecutionRequest {
                namespace: inner.namespace,
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: wf_id,
                    run_id: inner.run_id,
                }),
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::DeleteActivityExecutionResponse {}))
    }

    pub(super) async fn handle_list_activity_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ListActivityExecutionsRequest>,
    ) -> Result<Response<ws_v1::ListActivityExecutionsResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        let query = grpc_activity_ext::ActivityQuery::for_list(&inner.query)?;
        let mut merged: Vec<(u64, flux_proto::temporal::api::activity::v1::ActivityExecutionListInfo)> =
            Vec::new();
        for s in self.shards.iter() {
            let (tx, rx) = oneshot::channel();
            if s.tx
                .send(ShardRpcCommand::ListShardStandaloneActivities {
                    namespace: ns.clone(),
                    reply: tx,
                })
                .is_ok()
            {
                if let Ok(Ok(part)) = rx.await {
                    for entry in part {
                        if query.matches(&entry.1)? {
                            merged.push(entry);
                        }
                    }
                }
            }
        }
        merged.sort_by(|a, b| b.0.cmp(&a.0));
        let limit = if inner.page_size > 0 {
            (inner.page_size as usize).min(1000)
        } else {
            1000
        };
        let executions = merged.into_iter().take(limit).map(|(_, v)| v).collect();
        Ok(Response::new(ws_v1::ListActivityExecutionsResponse {
            executions,
            next_page_token: Vec::new(),
        }))
    }

    pub(super) async fn handle_count_activity_executions(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::CountActivityExecutionsRequest>,
    ) -> Result<Response<ws_v1::CountActivityExecutionsResponse>, Status> {
        let inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        let ns = self.authorize_namespace(scope, &inner.namespace)?;
        let query = grpc_activity_ext::ActivityQuery::for_count(&inner.query)?;
        let mut total = 0i64;
        let mut by_status: std::collections::BTreeMap<&'static str, i64> =
            std::collections::BTreeMap::new();
        for s in self.shards.iter() {
            let (tx, rx) = oneshot::channel();
            if s.tx
                .send(ShardRpcCommand::ListShardStandaloneActivities {
                    namespace: ns.clone(),
                    reply: tx,
                })
                .is_ok()
            {
                if let Ok(Ok(part)) = rx.await {
                    for (_, info) in part {
                        if !query.matches(&info)? {
                            continue;
                        }
                        total += 1;
                        *by_status
                            .entry(grpc_activity_ext::activity_status_label(info.status))
                            .or_insert(0) += 1;
                    }
                }
            }
        }
        let groups = if query.group_by_status {
            by_status
                .into_iter()
                .map(|(label, count)| grpc_activity_ext::activity_status_group(label, count))
                .collect()
        } else {
            Vec::new()
        };
        Ok(Response::new(ws_v1::CountActivityExecutionsResponse {
            count: total,
            groups,
        }))
    }

    pub(super) async fn handle_pause_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::PauseActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::PauseActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("workflow_id", &inner.workflow_id)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let target_wf_id = if inner.workflow_id.trim().is_empty() {
            standalone_wf_id(&inner.activity_id)
        } else {
            inner.workflow_id.clone()
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &target_wf_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/PauseActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: target_wf_id,
            run_id: inner.run_id,
            selector: PendingActivitySelector::Id(inner.activity_id),
            op: PendingActivityControlOp::Pause {
                identity: inner.identity,
                reason: inner.reason,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::PauseActivityExecutionResponse {}))
    }

    pub(super) async fn handle_unpause_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UnpauseActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::UnpauseActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("workflow_id", &inner.workflow_id)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let target_wf_id = if inner.workflow_id.trim().is_empty() {
            standalone_wf_id(&inner.activity_id)
        } else {
            inner.workflow_id.clone()
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &target_wf_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: target_wf_id,
            run_id: inner.run_id,
            selector: PendingActivitySelector::Id(inner.activity_id),
            op: PendingActivityControlOp::Unpause {
                reset_attempts: false,
                reset_heartbeat: false,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::UnpauseActivityExecutionResponse {}))
    }

    pub(super) async fn handle_reset_activity_execution(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::ResetActivityExecutionRequest>,
    ) -> Result<Response<ws_v1::ResetActivityExecutionResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("workflow_id", &inner.workflow_id)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let target_wf_id = if inner.workflow_id.trim().is_empty() {
            standalone_wf_id(&inner.activity_id)
        } else {
            inner.workflow_id.clone()
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &target_wf_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/ResetActivityExecution",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: target_wf_id,
            run_id: inner.run_id,
            selector: PendingActivitySelector::Id(inner.activity_id),
            op: PendingActivityControlOp::Reset {
                keep_paused: inner.keep_paused,
                reset_heartbeat: inner.reset_heartbeat,
                restore_original_options: inner.restore_original_options,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let _ = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::ResetActivityExecutionResponse {}))
    }

    pub(super) async fn handle_update_activity_execution_options(
        &self,
        scope: &AuthScope,
        r: Request<ws_v1::UpdateActivityExecutionOptionsRequest>,
    ) -> Result<Response<ws_v1::UpdateActivityExecutionOptionsResponse>, Status> {
        let is_forwarded = is_forwarded_request(&r)?;
        let mut inner = r.into_inner();
        check_ident_len("namespace", &inner.namespace)?;
        check_ident_len("workflow_id", &inner.workflow_id)?;
        check_ident_len("activity_id", &inner.activity_id)?;
        check_ident_len("run_id", &inner.run_id)?;
        if inner.activity_id.trim().is_empty() {
            return Err(Status::invalid_argument("activity_id is required"));
        }
        inner.namespace = self.authorize_namespace(scope, &inner.namespace)?;
        let target_wf_id = if inner.workflow_id.trim().is_empty() {
            standalone_wf_id(&inner.activity_id)
        } else {
            inner.workflow_id.clone()
        };
        let s = self
            .route_by_ns_workflow_id(&inner.namespace, &target_wf_id)
            .clone();
        if !is_forwarded {
            if let Some(fwd) = self
                .forward_unary_to_leader(
                    &s,
                    scope,
                    "/temporal.api.workflowservice.v1.WorkflowService/UpdateActivityExecutionOptions",
                    &inner,
                )
                .await
            {
                return fwd.map(Response::new);
            }
        }
        if s.is_clustered() && !s.is_leader() {
            return Err(Status::unavailable("no active shard leader"));
        }
        let paths = inner
            .update_mask
            .as_ref()
            .map(|m| m.paths.clone())
            .unwrap_or_default();
        if inner.restore_original && !paths.is_empty() {
            return Err(Status::invalid_argument(
                "restore_original cannot be combined with update_mask",
            ));
        }
        let req_opts = inner.activity_options.clone().unwrap_or_default();
        let (tx, rx) = oneshot::channel();
        s.tx.send(ShardRpcCommand::MutatePendingActivity {
            namespace: inner.namespace,
            workflow_id: target_wf_id,
            run_id: inner.run_id,
            selector: PendingActivitySelector::Id(inner.activity_id),
            op: PendingActivityControlOp::UpdateOptions {
                options: req_opts,
                paths,
                restore_original: inner.restore_original,
            },
            reply: tx,
        })
        .map_err(|_| Status::unavailable("shard stopped"))?;
        let out_opts = rx
            .await
            .map_err(|_| Status::unavailable("request dropped by the shard; retry"))??;
        Ok(Response::new(ws_v1::UpdateActivityExecutionOptionsResponse {
            activity_options: out_opts.or(inner.activity_options),
        }))
    }
}

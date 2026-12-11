//! On-the-Fly Canonical Temporal History Synthesizer verified against Temporal Rust `sdk-core`
//! (`temporalio/api` official protobuf definitions).
#![allow(deprecated)]

use crate::temporal_proto::*;
use crate::activity_parity::{self, ActivityAttemptMap, ActivityAttemptMeta};
use flux_core::{
    ArchivedTerminalSummary, DagArena, DagChunkNode, ExecutionSlot, ExecutionStatus,
    FusedStepKind, HotStepEntry, STEP_AUX_ACT_RETRY_STATE_MASK, STEP_AUX_ACT_RETRY_STATE_SHIFT,
    STEP_AUX_ACT_WAS_STARTED, STEP_AUX_SAME_TURN_CONT,
};
use flux_wal::CasTicket;
use prost::Message;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Where a `ResetWorkflowExecution` cut this run's history, and the events that sit there.
///
/// `events` are emitted in order immediately before the step with sequence `at_step_seq` (or at
/// the end of history while no such step exists): the workflow task of the base run that the
/// reset landed on, as the base run recorded it, then `WorkflowTaskFailed` with cause
/// `RESET_WORKFLOW`. SDKs reseed workflow randomness from that event's `new_run_id`.
#[derive(Clone, Debug)]
pub struct ResetPoint {
    pub at_step_seq: u32,
    /// First step after those the reset itself appended (the reapplied signals and child
    /// events). Temporal schedules the new run's workflow task after reapplying them, so its
    /// `WorkflowTaskScheduled` is written before this step at the earliest.
    pub resume_seq: u32,
    pub events: Vec<HistoryEvent>,
}

/// What the history of one fork branch adds to its root's: the run id its shared history was
/// executed under, and every reset or fork marker on the way from the root to the branch.
#[derive(Clone, Debug, Default)]
pub struct BranchLineage {
    pub original_execution_run_id: String,
    pub points: Vec<ResetPoint>,
}

/// A workflow task that ended without completing, recorded at the step position it was started
/// at. Only first attempts are recorded: Temporal writes no events for a retried (transient) task.
#[derive(Clone, Debug)]
pub struct RecordedWftFailure {
    pub cause: i32,
    pub failure: Option<Failure>,
    pub identity: String,
    pub binary_checksum: String,
    pub worker_version: Option<WorkerVersionStamp>,
    pub scheduled_at_ms: u64,
    pub started_at_ms: u64,
    pub failed_at_ms: u64,
    /// `0` for `WorkflowTaskFailed`; otherwise the `TimeoutType` of a `WorkflowTaskTimedOut`.
    pub timeout_type: i32,
    /// What follows the last task that ended at this position. Later attempts at the same
    /// position are not recorded, but they update this on the last record.
    pub retry: WftRetry,
    /// Step position when the last task at this position ended. Steps from the task's own
    /// position up to here arrived while it was out: Temporal flushes them after its events and
    /// only then schedules an ordinary retry.
    pub closed_seq: u32,
}

/// What follows a workflow task that ended without completing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WftRetry {
    /// An ordinary first attempt, whose `WorkflowTaskScheduled` is written when it is scheduled.
    Ordinary,
    /// A transient task: Temporal writes its events only once it starts.
    Transient,
    /// None: the server failed the task because it closed the run (`FORCE_CLOSE_COMMAND`).
    NoRetry,
}

/// Where a change of the run's sticky queue takes effect in history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StickyChangeAt {
    /// Set by the completion of the turn whose first step is at the keyed position.
    AfterTurn,
    /// Made while no task was out (`ResetStickyTaskQueue`, a discarded speculative task): it
    /// applies to tasks scheduled from the keyed step position on.
    BeforeStep,
}

/// What a completed workflow task's events need beyond its command steps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WftTurnNote {
    /// First step that arrived while the task was started. Steps from here up to the turn's
    /// first step were buffered: Temporal writes them after the turn's own events.
    pub buffered_from: u32,
    /// One past the last step the completion itself appended.
    pub end_seq: u32,
    /// Attempt recorded on the turn's `WorkflowTaskScheduled`.
    pub attempt: u32,
}

/// One durable `PauseWorkflowExecution` or `UnpauseWorkflowExecution` transition on a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PauseTransition {
    pub step_seq_anchor: u32,
    pub prior_closed_wfts: u32,
    pub is_pause: bool,
    pub failed_unstarted_wft: bool,
    pub identity: String,
    pub reason: String,
    pub request_id: String,
    pub timestamp_ms: u64,
}

/// Per-branch pause state persisted in `.flux.meta` (`META_TAG_WORKFLOW_PAUSE = 63`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BranchPauseState {
    pub is_paused: bool,
    pub transitions: Vec<PauseTransition>,
}

/// Exact per-activity timeout configuration persisted alongside `ActivityScheduled`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ActivityTimeoutAttr {
    pub schedule_to_close_ms: Option<u64>,
    pub schedule_to_start_ms: Option<u64>,
    pub start_to_close_ms: Option<u64>,
    pub heartbeat_ms: Option<u64>,
    pub scheduled_at_ms: u64,
}

/// What the request that delivered a signal said about its origin.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SignalOrigin {
    pub request_id: String,
    pub external_workflow_execution: Option<WorkflowExecution>,
}

/// The worker that held a workflow task, as its `RespondWorkflowTaskCompleted` stated it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WftWorkerAttrs {
    pub identity: String,
    pub binary_checksum: String,
    pub worker_version: Option<WorkerVersionStamp>,
    pub metering_metadata: Option<MeteringMetadata>,
    pub worker_deployment_name: String,
}

/// `ScheduleActivityTask` set a header, even an empty one.
pub const ACTIVITY_CMD_HEADER_PRESENT: u8 = 0x10;
/// `ScheduleActivityTask.use_workflow_build_id`.
pub const ACTIVITY_CMD_USE_WORKFLOW_BUILD_ID: u8 = 0x20;

const DEFAULT_RETRY_INITIAL_INTERVAL_MS: u64 = 1_000;
const DEFAULT_RETRY_BACKOFF_COEFFICIENT: f64 = 2.0;
const DEFAULT_RETRY_MAX_INTERVAL_FACTOR: u64 = 100;
const MAX_AUTO_RESET_POINTS: usize = 20;
const DEFAULT_WORKFLOW_TASK_TIMEOUT_MS: u64 = 10_000;

/// The id a namespace reports in `DescribeNamespace`, and so the `namespace_id` of its events.
pub fn namespace_uuid(name: &str) -> String {
    let ns_hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        (ns_hash >> 32) as u32,
        ((ns_hash >> 16) & 0xFFFF) as u16,
        (ns_hash & 0x0FFF) as u16,
        ((ns_hash >> 48) & 0x0FFF) as u16,
        ns_hash & 0xFFFF_FFFF_FFFF,
    )
}

fn duration_total_nanos(d: &ProtoDuration) -> u128 {
    let secs = d.seconds.max(0) as u128;
    let nanos = d.nanos.max(0) as u128;
    secs.saturating_mul(1_000_000_000).saturating_add(nanos)
}

fn duration_from_total_nanos(total: u128) -> ProtoDuration {
    let secs = (total / 1_000_000_000).min(i64::MAX as u128) as i64;
    let nanos = (total % 1_000_000_000) as i32;
    ProtoDuration {
        seconds: secs,
        nanos,
    }
}

/// A retry policy with the fields its author left unset filled in, as Temporal records it
/// (`retrypolicy.EnsureDefaults`). The retry engine applies the same values when it backs off,
/// so the recorded policy is the one in force.
pub fn retry_policy_with_defaults(policy: Option<&RetryPolicy>) -> RetryPolicy {
    let mut filled = policy.cloned().unwrap_or_default();
    let initial_nanos = filled
        .initial_interval
        .as_ref()
        .map(duration_total_nanos)
        .filter(|&n| n > 0)
        .unwrap_or((DEFAULT_RETRY_INITIAL_INTERVAL_MS as u128) * 1_000_000);
    if filled
        .initial_interval
        .as_ref()
        .is_none_or(|d| duration_total_nanos(d) == 0)
    {
        filled.initial_interval = Some(duration_from_total_nanos(initial_nanos));
    }
    if filled
        .maximum_interval
        .as_ref()
        .is_none_or(|d| duration_total_nanos(d) == 0)
    {
        filled.maximum_interval = Some(duration_from_total_nanos(
            initial_nanos.saturating_mul(DEFAULT_RETRY_MAX_INTERVAL_FACTOR as u128),
        ));
    }
    if filled.backoff_coefficient == 0.0 {
        filled.backoff_coefficient = DEFAULT_RETRY_BACKOFF_COEFFICIENT;
    }
    filled
}

/// The run timeout in force: the shorter of the run and execution timeouts, where zero means
/// unset (`common.OverrideWorkflowRunTimeout`).
pub fn effective_run_timeout_ms(run_timeout_ms: Option<u64>, execution_timeout_ms: Option<u64>) -> u64 {
    match (
        run_timeout_ms.unwrap_or(0),
        execution_timeout_ms.unwrap_or(0),
    ) {
        (0, exec) => exec,
        (run, 0) => run,
        (run, exec) => run.min(exec),
    }
}

/// The four timeouts of an activity after Temporal's deduction of the ones the workflow left
/// out, in milliseconds, zero meaning none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EffectiveActivityTimeouts {
    pub schedule_to_close_ms: u64,
    pub schedule_to_start_ms: u64,
    pub start_to_close_ms: u64,
    pub heartbeat_ms: u64,
}

impl ActivityTimeoutAttr {
    /// Temporal's `validateAndNormalizeTimeouts`: an unset schedule-to-start or start-to-close
    /// takes the schedule-to-close timeout, an unset schedule-to-close takes the run timeout,
    /// and nothing exceeds the run timeout. The engine already bounds an activity this way; this
    /// states the bound in the same terms Temporal's history does.
    pub fn effective(&self, run_timeout_ms: u64) -> EffectiveActivityTimeouts {
        let given = |v: Option<u64>| v.unwrap_or(0);
        let mut out = EffectiveActivityTimeouts {
            schedule_to_close_ms: given(self.schedule_to_close_ms),
            schedule_to_start_ms: given(self.schedule_to_start_ms),
            start_to_close_ms: given(self.start_to_close_ms),
            heartbeat_ms: given(self.heartbeat_ms),
        };
        if out.schedule_to_close_ms > 0 {
            out.schedule_to_start_ms = match out.schedule_to_start_ms {
                0 => out.schedule_to_close_ms,
                s2s => s2s.min(out.schedule_to_close_ms),
            };
            out.start_to_close_ms = match out.start_to_close_ms {
                0 => out.schedule_to_close_ms,
                st2c => st2c.min(out.schedule_to_close_ms),
            };
        } else if out.start_to_close_ms > 0 {
            out.schedule_to_close_ms = run_timeout_ms;
            if out.schedule_to_start_ms == 0 {
                out.schedule_to_start_ms = run_timeout_ms;
            }
        } else {
            return out;
        }
        if run_timeout_ms > 0 {
            out.schedule_to_close_ms = out.schedule_to_close_ms.min(run_timeout_ms);
            out.schedule_to_start_ms = out.schedule_to_start_ms.min(run_timeout_ms);
            out.start_to_close_ms = out.start_to_close_ms.min(run_timeout_ms);
            out.heartbeat_ms = out.heartbeat_ms.min(run_timeout_ms);
        }
        out.heartbeat_ms = out.heartbeat_ms.min(out.start_to_close_ms);
        out
    }
}

/// What Temporal keeps in mutable state about the workers that completed workflow tasks, and
/// reports in `DescribeWorkflowExecution`. Derived from the history so the two cannot disagree.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkerFootprint {
    pub auto_reset_points: ResetPoints,
    pub most_recent_worker_version_stamp: Option<WorkerVersionStamp>,
    pub worker_deployment_name: String,
    pub build_ids: Vec<String>,
}

impl WorkerFootprint {
    /// Mirrors `addResetPointFromCompletion`, `updateBuildIdsAndDeploymentSearchAttributes`
    /// and `updateBinaryChecksumSearchAttribute` (`workflow_task_state_machine.go`) for workers
    /// that do not use versioning, the only kind this server serves.
    pub fn from_history(run_id: &str, events: &[HistoryEvent]) -> Self {
        let mut out = Self::default();
        for ev in events {
            match ev.attributes {
                Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(ref a)) => {
                    if a.source_version_stamp.is_some() {
                        out.most_recent_worker_version_stamp = a.source_version_stamp.clone();
                    }
                }
                Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref a)) => {
                    out.most_recent_worker_version_stamp = a.worker_version.clone();
                    out.worker_deployment_name = a.worker_deployment_name.clone();
                    let build_id = a
                        .worker_version
                        .as_ref()
                        .map(|v| v.build_id.as_str())
                        .unwrap_or("");
                    out.record_completion(run_id, ev, &a.binary_checksum, build_id);
                }
                _ => {}
            }
        }
        out
    }

    fn record_completion(
        &mut self,
        run_id: &str,
        ev: &HistoryEvent,
        binary_checksum: &str,
        build_id: &str,
    ) {
        if self.build_ids.is_empty() {
            self.build_ids.push("unversioned".to_string());
        }
        if !build_id.is_empty() {
            let tagged = format!("unversioned:{build_id}");
            if !self.build_ids.contains(&tagged) {
                self.build_ids.push(tagged);
            }
        }
        let points = &mut self.auto_reset_points.points;
        if points
            .iter()
            .any(|p| p.binary_checksum == binary_checksum && p.build_id == build_id)
        {
            return;
        }
        points.push(ResetPointInfo {
            binary_checksum: binary_checksum.to_string(),
            build_id: build_id.to_string(),
            run_id: run_id.to_string(),
            first_workflow_task_completed_id: ev.event_id,
            create_time: ev.event_time,
            resettable: true,
            ..Default::default()
        });
        if points.len() > MAX_AUTO_RESET_POINTS {
            let excess = points.len() - MAX_AUTO_RESET_POINTS;
            points.drain(..excess);
        }
    }

    /// The `BuildIds` search attribute, a `KeywordList`, or `None` before any workflow task
    /// has completed.
    pub fn build_ids_payload(&self) -> Option<Payload> {
        keyword_list_payload(&self.build_ids)
    }

    /// The `BinaryChecksums` search attribute, a `KeywordList` of non-empty `binary_checksum`s
    /// on `auto_reset_points`, or `None` when workers reported `worker_version_stamp` instead.
    pub fn binary_checksums_payload(&self) -> Option<Payload> {
        let checksums: Vec<String> = self
            .auto_reset_points
            .points
            .iter()
            .filter(|p| !p.binary_checksum.is_empty())
            .map(|p| p.binary_checksum.clone())
            .collect();
        keyword_list_payload(&checksums)
    }
}

pub(crate) fn keyword_list_payload(values: &[String]) -> Option<Payload> {
    if values.is_empty() {
        return None;
    }
    let data = serde_json::Value::from(values.to_vec())
        .to_string()
        .into_bytes();
    let mut metadata = HashMap::with_capacity(2);
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    metadata.insert("type".to_string(), b"KeywordList".to_vec());
    Some(Payload {
        metadata,
        data,
        ..Default::default()
    })
}

/// Controls how trailing `WorkflowTaskScheduled` / `WorkflowTaskStarted` events are emitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryTailMode {
    /// Active `PollWorkflowTaskQueue` dispatch: appends both `WFT_Scheduled` + `WFT_Started`.
    WorkerPoll,
    /// `GetWorkflowExecutionHistory` external read: appends `WFT_Scheduled`, and only appends
    /// `WFT_Started` if a worker currently holds the active WFT lease (`slot.workflow_task_leased`).
    ExternalRead,
    /// Read-only `@workflow.query` evaluation: emits NO new trailing WFT events.
    ReadOnlyQuery,
    /// `HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT`: skips resolving CAS blobs on non-terminal steps!
    CloseEventOnly,
}

/// Decode lossless `Payloads` protobuf bytes stored inside `HotStepEntry` (or wrap raw bytes as fallback).
#[inline]
pub(crate) fn decode_stored_payloads(raw: &[u8]) -> Option<Payloads> {
    if raw.is_empty() {
        return None;
    }
    if let Some(preview_slice) = raw.strip_prefix(FLUX_CAS_PREVIEW_V1_PREFIX) {
        let mut metadata = HashMap::new();
        metadata.insert("encoding".to_string(), b"binary/cas-ticket".to_vec());
        metadata.insert("x-flux-cas-preview".to_string(), b"1".to_vec());
        return Some(Payloads {
            payloads: vec![Payload {
                metadata,
                data: preview_slice.to_vec(),
                ..Default::default()
            }],
        });
    }
    Payloads::decode(raw)
        .ok()
        .map(|mut p| {
            // Strip internal preview marker from any user-supplied payload metadata to prevent spoofing.
            for item in &mut p.payloads {
                item.metadata.remove("x-flux-cas-preview");
            }
            p
        })
        .filter(|p| !p.payloads.is_empty())
        .or_else(|| Some(Payloads::from_single_bytes(raw.to_vec())))
}

/// Per-step SDK `UserMetadata` (`summary` / `details`) and `EventGroupMarker`s recorded from `Command`.
#[derive(Clone, Debug, Default)]
pub struct StepCmdMeta {
    pub user_metadata: Option<UserMetadata>,
    pub event_group_markers: Vec<EventGroupMarker>,
}

/// Optional Continue-As-New lineage, start attributes & per-turn WFT metadata (`sdk_metadata` + long-poll start overrides).
#[derive(Clone, Copy, Debug, Default)]
pub struct RunChainLinks<'a> {
    pub workflow_id: &'a str,
    pub first_execution_run_id: &'a str,
    pub continued_execution_run_id: &'a str,
    pub parent_workflow_namespace: &'a str,
    pub parent_workflow_id: &'a str,
    pub parent_run_id: &'a str,
    pub parent_initiated_event_id: i64,
    pub root_workflow_id: &'a str,
    pub root_run_id: &'a str,
    pub continued_failure: Option<&'a Failure>,
    pub priority: Option<&'a Priority>,
    pub user_metadata: Option<&'a UserMetadata>,
    pub activity_priorities: Option<&'a HashMap<(u32, u32), Priority>>,
    pub step_cmd_meta: Option<&'a HashMap<(u32, u32), StepCmdMeta>>,
    pub wft_started_overrides: Option<&'a HashMap<(u32, u32), u64>>,
    pub wft_sdk_metadata: Option<&'a HashMap<(u32, u32), WorkflowTaskCompletedMetadata>>,
    pub workflow_execution_timeout_ms: Option<u64>,
    pub workflow_run_timeout_ms: Option<u64>,
    pub workflow_task_timeout_ms: Option<u64>,
    pub last_completion_result: Option<&'a Payloads>,
    pub memo: Option<&'a Memo>,
    pub header: Option<&'a Header>,
    pub search_attributes: Option<&'a SearchAttributes>,
    pub timer_custom_ids: Option<&'a HashMap<(u32, u32), String>>,
    pub activity_heartbeat_details: Option<&'a HashMap<(u32, u32), Payloads>>,
    pub activity_task_queues: Option<&'a HashMap<(u32, u32), String>>,
    pub attempt: i32,
    pub identity: &'a str,
    pub cron_schedule: &'a str,
    pub retry_policy: Option<&'a RetryPolicy>,
    pub next_execution_run_id: &'a str,
    pub first_workflow_task_backoff_ms: Option<u64>,
    pub activity_headers: Option<&'a HashMap<(u32, u32), Header>>,
    pub signal_headers: Option<&'a HashMap<u32, Header>>,
    pub signal_identities: Option<&'a HashMap<u32, String>>,
    pub recorded_wft_failures: Option<&'a HashMap<(u32, u32), Vec<RecordedWftFailure>>>,
    pub wft_turn_notes: Option<&'a HashMap<(u32, u32), WftTurnNote>>,
    /// Sticky queue name (empty: the normal queue) from a turn's completion on, keyed by the
    /// turn's first step.
    pub sticky_after_turn: Option<&'a HashMap<(u32, u32), String>>,
    /// Sticky queue name for tasks scheduled from the keyed step position on.
    pub sticky_before_step: Option<&'a HashMap<(u32, u32), String>>,
    /// Attempt of the workflow task that is pending at the end of history (`0` means `1`).
    pub pending_wft_attempt: i32,
    /// The first workflow task is still held back by a start delay or backoff. Temporal
    /// schedules it only when the delay ends, so a reader sees no `WorkflowTaskScheduled` yet.
    pub first_wft_delayed: bool,
    pub namespace: &'a str,
    pub initiator: i32,
    /// The start attributes carry a run timeout even when it is zero (a child, or a run
    /// started by a continue-as-new command, always does on Temporal).
    pub run_timeout_recorded: bool,
    pub chain_started_at_ms: u64,
    pub signal_origins: Option<&'a HashMap<u32, SignalOrigin>>,
    pub cancel_requests:
        Option<&'a HashMap<(u32, u32), WorkflowExecutionCancelRequestedEventAttributes>>,
    pub wft_workers: Option<&'a BTreeMap<(u32, u32), WftWorkerAttrs>>,
    pub leased_wft_worker: Option<&'a WftWorkerAttrs>,
    pub activity_cmd_flags: Option<&'a HashMap<(u32, u32), u8>>,
    pub activity_attempts: Option<&'a ActivityAttemptMap>,
    /// Run id SDKs seed workflow randomness from. Empty: the run being synthesized.
    pub original_execution_run_id: &'a str,
    /// Reset markers of this run, ascending by `at_step_seq`.
    pub reset_points: &'a [ResetPoint],
    /// Per fork branch, what replaces the two fields above for that branch.
    pub branch_lineages: Option<&'a HashMap<u32, BranchLineage>>,
    /// Per-branch pause/unpause state and ordered history transitions.
    pub pause_states: Option<&'a HashMap<u32, BranchPauseState>>,
    /// Filled with the step sequence that produced each event (the next step sequence for
    /// events after the last step), so a caller can map an event id back to a step.
    pub event_step_seqs: Option<&'a RefCell<Vec<u32>>>,
    /// When `Some(id)`, skip reading CAS blobs, decoding payloads, and constructing `HistoryEvent`
    /// structs for any event with `event_id <= id` while preserving 100% exact `event_id`,
    /// cross-event ID reference, and `history_size_bytes` progression for all events `> id`.
    pub min_event_id_exclusive: Option<i64>,
}

#[inline]
fn activity_attempt_meta<'a>(
    run_links: &RunChainLinks<'a>,
    step_branch_id: u32,
    slot_branch_id: u32,
    activity_id: u32,
) -> Option<&'a ActivityAttemptMeta> {
    let map = run_links.activity_attempts?;
    map.get(&(step_branch_id, activity_id)).or_else(|| {
        if slot_branch_id == 0 {
            map.get(&(0, activity_id))
        } else {
            None
        }
    })
}

/// `(started, closing)` worker identities for an activity's events.
#[inline]
fn activity_event_identities(meta: Option<&ActivityAttemptMeta>) -> (String, String) {
    match meta {
        Some(m) => (m.started_identity.clone(), m.closing_identity().to_string()),
        None => (
            UNRECORDED_WORKER_IDENTITY.to_string(),
            UNRECORDED_WORKER_IDENTITY.to_string(),
        ),
    }
}

/// Returns `(History, previous_started_event_id, current_started_event_id)`.
pub fn synthesize_temporal_history(
    dag: &DagArena,
    slot: &ExecutionSlot,
    run_id: &str,
    workflow_type_name: &str,
    task_queue_name: &str,
    activity_names: &HashMap<u32, String>,
) -> (History, i64, i64) {
    let branched_names: HashMap<(u32, u32), String> = activity_names
        .iter()
        .map(|(&aid, v)| ((0u32, aid), v.clone()))
        .collect();
    let empty_sigs = HashMap::new();
    let empty_policies = HashMap::new();
    let empty_timeouts = HashMap::new();
    let empty_custom_ids = HashMap::new();
    synthesize_temporal_history_full(
        dag,
        slot,
        run_id,
        RunChainLinks::default(),
        workflow_type_name,
        task_queue_name,
        &branched_names,
        &empty_custom_ids,
        &empty_sigs,
        &empty_policies,
        &empty_timeouts,
        None,
        HistoryTailMode::WorkerPoll,
        |_| None,
    )
}

pub fn synthesize_temporal_history_with_cas<F>(
    dag: &DagArena,
    slot: &ExecutionSlot,
    run_id: &str,
    workflow_type_name: &str,
    task_queue_name: &str,
    activity_names: &HashMap<(u32, u32), String>,
    resolve_cas: F,
) -> (History, i64, i64)
where
    F: FnMut(&CasTicket) -> Option<Vec<u8>>,
{
    let empty_sigs = HashMap::new();
    let empty_policies = HashMap::new();
    let empty_timeouts = HashMap::new();
    let empty_custom_ids = HashMap::new();
    synthesize_temporal_history_full(
        dag,
        slot,
        run_id,
        RunChainLinks::default(),
        workflow_type_name,
        task_queue_name,
        activity_names,
        &empty_custom_ids,
        &empty_sigs,
        &empty_policies,
        &empty_timeouts,
        None,
        HistoryTailMode::WorkerPoll,
        resolve_cas,
    )
}

#[inline]
fn default_application_failure(message: String, source: &str) -> Failure {
    Failure {
        message,
        source: source.to_string(),
        stack_trace: String::new(),
        encoded_attributes: None,
        cause: None,
        failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: "ApplicationError".to_string(),
                non_retryable: true,
                details: None,
                next_retry_delay: None,
                category: 0,
            },
        )),
    }
}

/// Full canonical Temporal history synthesizer supporting parallel `asyncio.gather` multi-activity
/// batches (up to 64 concurrent), out-of-order completions, per-branch `(branch_id, act_id)` isolation,
/// custom string `activity_id`s, `@workflow.signal`, `CancelTimer`, `RequestCancelWorkflowExecution` / `Canceled`,
/// `WorkflowTerminated`, `ActivityTimedOut`, `UpsertSearchAttributes`, `MarkerRecorded` (`workflow.patched`),
/// `ContinueAsNew`, zero-drift immutable event timestamps, consensus LSN visibility filtering, and
/// `> 256B` `Blake3CasArena` blobs.
#[allow(clippy::too_many_arguments)]
pub fn synthesize_temporal_history_full<F>(
    dag: &DagArena,
    slot: &ExecutionSlot,
    run_id: &str,
    run_links: RunChainLinks<'_>,
    workflow_type_name: &str,
    task_queue_name: &str,
    activity_names: &HashMap<(u32, u32), String>,
    activity_custom_ids: &HashMap<(u32, u32), String>,
    signal_names: &HashMap<u32, String>,
    activity_policies: &HashMap<(u32, u32), RetryPolicy>,
    activity_timeouts: &HashMap<(u32, u32), ActivityTimeoutAttr>,
    max_visible_lsn: Option<u64>,
    tail_mode: HistoryTailMode,
    mut resolve_cas: F,
) -> (History, i64, i64)
where
    F: FnMut(&CasTicket) -> Option<Vec<u8>>,
{
    synthesize_temporal_history_full_with_step_kind(
        dag,
        slot,
        run_id,
        run_links,
        workflow_type_name,
        task_queue_name,
        activity_names,
        activity_custom_ids,
        signal_names,
        activity_policies,
        activity_timeouts,
        max_visible_lsn,
        tail_mode,
        |_kind, t| resolve_cas(t),
    )
}

#[inline]
fn step_header_byte_len(
    step: &HotStepEntry,
    tail_mode: HistoryTailMode,
    is_terminal_step: bool,
) -> i64 {
    if matches!(tail_mode, HistoryTailMode::CloseEventOnly) && !is_terminal_step {
        0
    } else if step.is_cas_ticket {
        CasTicket::from_bytes(step.payload_slice()).map_or(0i64, |t| t.byte_len as i64)
    } else {
        step.inline_len as i64
    }
}

#[inline]
fn load_step_raw_bytes<F>(
    step: &HotStepEntry,
    tail_mode: HistoryTailMode,
    is_terminal_step: bool,
    loaded_byte_len: &mut Option<i64>,
    resolve_cas: &mut F,
) -> Option<Vec<u8>>
where
    F: FnMut(FusedStepKind, &CasTicket) -> Option<Vec<u8>>,
{
    let raw = if matches!(tail_mode, HistoryTailMode::CloseEventOnly) && !is_terminal_step {
        None
    } else if step.is_cas_ticket {
        CasTicket::from_bytes(step.payload_slice()).and_then(|t| resolve_cas(step.kind, &t))
    } else if step.inline_len > 0 {
        Some(step.payload_slice().to_vec())
    } else {
        None
    };
    *loaded_byte_len = Some(raw.as_ref().map_or(0i64, |b| b.len() as i64));
    raw
}

fn resolve_child_init_meta<F>(
    aid: u32,
    tail_mode: HistoryTailMode,
    child_wf_init_meta: &mut HashMap<u32, (String, String, Option<WorkflowType>, Option<Header>)>,
    child_wf_init_steps: &HashMap<u32, HotStepEntry>,
    resolve_cas: &mut F,
) -> (String, String, Option<WorkflowType>, Option<Header>)
where
    F: FnMut(FusedStepKind, &CasTicket) -> Option<Vec<u8>>,
{
    if let Some(meta) = child_wf_init_meta.get(&aid) {
        return meta.clone();
    }
    if let Some(init_step) = child_wf_init_steps.get(&aid) {
        let mut ignored_len = None;
        let bytes = load_step_raw_bytes(init_step, tail_mode, false, &mut ignored_len, resolve_cas);
        let cmd_attrs = bytes
            .as_deref()
            .and_then(|b| StartChildWorkflowExecutionCommandAttributes::decode(b).ok())
            .unwrap_or_default();
        let meta = (
            cmd_attrs.namespace,
            cmd_attrs.workflow_id,
            cmd_attrs.workflow_type,
            cmd_attrs.header,
        );
        child_wf_init_meta.insert(aid, meta.clone());
        return meta;
    }
    Default::default()
}

fn resolve_cancel_ext_target<F>(
    aid: u32,
    tail_mode: HistoryTailMode,
    cancel_ext_targets: &mut HashMap<u32, WorkflowExecution>,
    cancel_ext_init_steps: &HashMap<u32, HotStepEntry>,
    resolve_cas: &mut F,
) -> Option<WorkflowExecution>
where
    F: FnMut(FusedStepKind, &CasTicket) -> Option<Vec<u8>>,
{
    if let Some(target) = cancel_ext_targets.get(&aid) {
        return Some(target.clone());
    }
    if let Some(init_step) = cancel_ext_init_steps.get(&aid) {
        let mut ignored_len = None;
        let bytes = load_step_raw_bytes(init_step, tail_mode, false, &mut ignored_len, resolve_cas);
        let cmd_attrs = bytes
            .as_deref()
            .and_then(|b| RequestCancelExternalWorkflowExecutionCommandAttributes::decode(b).ok())
            .unwrap_or_default();
        let target = WorkflowExecution {
            workflow_id: cmd_attrs.workflow_id,
            run_id: cmd_attrs.run_id,
        };
        cancel_ext_targets.insert(aid, target.clone());
        return Some(target);
    }
    None
}

#[allow(clippy::too_many_arguments)]
pub fn synthesize_temporal_history_full_with_step_kind<F>(
    dag: &DagArena,
    slot: &ExecutionSlot,
    run_id: &str,
    run_links: RunChainLinks<'_>,
    workflow_type_name: &str,
    task_queue_name: &str,
    activity_names: &HashMap<(u32, u32), String>,
    activity_custom_ids: &HashMap<(u32, u32), String>,
    signal_names: &HashMap<u32, String>,
    activity_policies: &HashMap<(u32, u32), RetryPolicy>,
    activity_timeouts: &HashMap<(u32, u32), ActivityTimeoutAttr>,
    max_visible_lsn: Option<u64>,
    tail_mode: HistoryTailMode,
    mut resolve_cas: F,
) -> (History, i64, i64)
where
    F: FnMut(FusedStepKind, &CasTicket) -> Option<Vec<u8>>,
{
    let min_eid = run_links.min_event_id_exclusive.unwrap_or(0);
    let mut events = if min_eid > 0 {
        Vec::with_capacity(16)
    } else {
        Vec::with_capacity((slot.next_step_seq as usize) * 4 + 4)
    };
    let mut cum_history_bytes = 0i64;
    let wft_timeout_ms = run_links
        .workflow_task_timeout_ms
        .filter(|&m| m > 0)
        .unwrap_or(10_000);
    let mut next_event_id = 1i64;
    let mut prev_started_wft_id = 0i64;
    let mut current_started_wft_id = 0i64;
    let mut last_wft_comp_id = 0i64;
    let mut last_ts = ProtoTimestamp::from_epoch_millis(slot.last_active_ms);
    let mut pending_wft_sched_ts: Option<ProtoTimestamp> = None;
    let mut has_open_wft_trigger = false;
    let mut wft_emitted_for_open_trigger = false;
    let mut last_emitted_wft_started_ms = 0u64;
    let mut saw_terminal_step = false;
    let mut scheduled_act_ids: HashMap<u32, i64> = HashMap::new();
    let mut act_cancel_req_ids: HashMap<u32, i64> = HashMap::new();
    let mut started_timer_ids: HashMap<u32, i64> = HashMap::new();
    let mut open_timer_ids: HashMap<u32, i64> = HashMap::new();
    let mut started_timer_strs: HashMap<u32, String> = HashMap::new();
    let mut child_wf_event_ids: HashMap<u32, (i64, i64, i64)> = HashMap::new();
    let mut child_wf_init_meta: HashMap<
        u32,
        (String, String, Option<WorkflowType>, Option<Header>),
    > = HashMap::new();
    let mut child_wf_init_steps: HashMap<u32, HotStepEntry> = HashMap::new();
    let mut cancel_ext_init_ids: HashMap<u32, (i64, i64)> = HashMap::new();
    let mut cancel_ext_targets: HashMap<u32, WorkflowExecution> = HashMap::new();
    let mut cancel_ext_init_steps: HashMap<u32, HotStepEntry> = HashMap::new();
    let mut sig_ext_init_ids: HashMap<u32, (i64, i64)> = HashMap::new();
    let mut upd_accepted_ids: HashMap<u32, i64> = HashMap::new();
    let mut emitted_failed_wft_seqs: HashSet<u32> = HashSet::new();
    let branch_lineage = run_links
        .branch_lineages
        .and_then(|m| m.get(&slot.key.branch_id));
    let reset_points = branch_lineage.map_or(run_links.reset_points, |l| l.points.as_slice());
    let original_run_id = branch_lineage.map_or(run_links.original_execution_run_id, |l| {
        l.original_execution_run_id.as_str()
    });
    let mut next_reset_point = 0usize;
    let pause_transitions: &[PauseTransition] =
        if matches!(tail_mode, HistoryTailMode::CloseEventOnly) {
            &[]
        } else {
            run_links
                .pause_states
                .and_then(|m| m.get(&slot.key.branch_id))
                .map_or(&[], |s| s.transitions.as_slice())
        };
    let mut next_pause_transition = 0usize;
    let mut in_paused_span = false;
    let mut hid_uncommitted_step = false;
    // The workflow task pending since the last closed task has no `WorkflowTaskScheduled` in
    // Temporal's history: a transient retry is written only once it starts, and a task the
    // server force-closed has no retry at all because the run closes with it.
    let mut pending_wft_unrecorded = false;
    // `WorkflowTaskScheduled` of the pending task, once written. Temporal writes it when the
    // task is scheduled, so events recorded before the task starts follow it.
    let mut wft_scheduled_id: Option<i64> = None;
    // Steps before this position were flushed together after a task that ended without
    // completing; Temporal schedules its ordinary retry only after all of them.
    let mut flush_until_seq = 0u32;
    // Timers and activity timeouts that expire together fire in one transaction on Temporal
    // (`timer_queue_active_task_executor.go`), which schedules one task after all of them.
    let mut last_rendered_step: Option<(FusedStepKind, u64)> = None;
    let mut first_wft_not_before_ms = 0u64;
    // `MutableState.CurrentTaskQueue`: a task scheduled while the run is sticky goes to the
    // sticky queue, and its `WorkflowTaskScheduled` says so.
    let mut sticky_queue: &str = "";
    let tq = TaskQueue {
        name: task_queue_name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    };
    let namespace_id = if run_links.namespace.is_empty() {
        String::new()
    } else {
        namespace_uuid(run_links.namespace)
    };
    let run_timeout_ms = effective_run_timeout_ms(
        run_links.workflow_run_timeout_ms,
        run_links.workflow_execution_timeout_ms,
    );
    let mut last_wft_sched_id = 0i64;

    let closed_wft_notes = run_links
        .recorded_wft_failures
        .filter(|m| !m.is_empty() && !matches!(tail_mode, HistoryTailMode::CloseEventOnly));
    let turn_notes = run_links.wft_turn_notes.filter(|m| !m.is_empty());
    let sticky_after_turn = run_links.sticky_after_turn.filter(|m| !m.is_empty());
    let sticky_before_step = run_links.sticky_before_step.filter(|m| !m.is_empty());

    let mut process = |chunk: &DagChunkNode, step: &HotStepEntry, pass: StepPass| {
        if pass == StepPass::ClosedTasks {
            while let Some(point) = reset_points
                .get(next_reset_point)
                .filter(|p| p.at_step_seq <= step.step_seq)
            {
                next_reset_point += 1;
                let reset_ts = push_reset_point(
                    &mut events,
                    &mut next_event_id,
                    point,
                    wft_scheduled_id.take(),
                    min_eid,
                );
                if let Some(reset_ts) = reset_ts {
                    last_ts = reset_ts;
                    pending_wft_sched_ts = Some(reset_ts);
                }
                // As after any failed task: the next one is an ordinary first attempt on the
                // normal queue, scheduled once the reset's own events are written.
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
                pending_wft_unrecorded = false;
                sticky_queue = "";
                flush_until_seq = point.resume_seq;
                first_wft_not_before_ms = 0;
            }
            // A change journaled while no task was scheduled: every task from here on goes to
            // this queue, including one still to be written for an earlier event.
            if let Some(queue) = sticky_before_step.and_then(|m| {
                lookup_by_step(m, chunk.branch_id, slot.key.branch_id, step.step_seq)
            }) {
                sticky_queue = queue.as_str();
            }
            let notes_slice = closed_wft_notes
                .and_then(|m| lookup_by_step(m, chunk.branch_id, slot.key.branch_id, step.step_seq))
                .filter(|_| emitted_failed_wft_seqs.insert(step.step_seq))
                .map_or(&[][..], Vec::as_slice);
            while let Some(tr) = pause_transitions
                .get(next_pause_transition)
                .filter(|t| t.step_seq_anchor < step.step_seq)
            {
                next_pause_transition += 1;
                push_pause_transition_events(
                    &mut events,
                    &mut next_event_id,
                    tr,
                    &mut wft_scheduled_id,
                    &mut pending_wft_sched_ts,
                    &mut last_ts,
                    &mut last_wft_sched_id,
                    &tq,
                    &mut sticky_queue,
                    wft_timeout_ms,
                    &mut in_paused_span,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    &mut pending_wft_unrecorded,
                    &mut first_wft_not_before_ms,
                    min_eid,
                );
            }
            let mut notes_idx = 0usize;
            while let Some(tr) = pause_transitions
                .get(next_pause_transition)
                .filter(|t| t.step_seq_anchor == step.step_seq)
            {
                let emit_up_to = (tr.prior_closed_wfts as usize)
                    .min(notes_slice.len())
                    .max(notes_idx);
                if notes_idx < emit_up_to {
                    for note in &notes_slice[notes_idx..emit_up_to] {
                        let sched_ts = pending_wft_sched_ts.take().unwrap_or(last_ts);
                        let (closed_ts, closed_sched_id) = push_closed_wft_events(
                            &mut events,
                            &mut next_event_id,
                            note,
                            wft_scheduled_id.take(),
                            sched_ts,
                            &scheduled_task_queue(&tq, sticky_queue),
                            wft_timeout_ms,
                            cum_history_bytes,
                            min_eid,
                        );
                        last_wft_sched_id = closed_sched_id;
                        pending_wft_sched_ts = Some(closed_ts);
                        sticky_queue = "";
                        pending_wft_unrecorded = note.retry != WftRetry::Ordinary;
                        flush_until_seq = note.closed_seq;
                    }
                    has_open_wft_trigger = true;
                    wft_emitted_for_open_trigger = false;
                    first_wft_not_before_ms = 0;
                    notes_idx = emit_up_to;
                }
                next_pause_transition += 1;
                push_pause_transition_events(
                    &mut events,
                    &mut next_event_id,
                    tr,
                    &mut wft_scheduled_id,
                    &mut pending_wft_sched_ts,
                    &mut last_ts,
                    &mut last_wft_sched_id,
                    &tq,
                    &mut sticky_queue,
                    wft_timeout_ms,
                    &mut in_paused_span,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    &mut pending_wft_unrecorded,
                    &mut first_wft_not_before_ms,
                    min_eid,
                );
            }
            if notes_idx < notes_slice.len() {
                for note in &notes_slice[notes_idx..] {
                    let sched_ts = pending_wft_sched_ts.take().unwrap_or(last_ts);
                    let (closed_ts, closed_sched_id) = push_closed_wft_events(
                        &mut events,
                        &mut next_event_id,
                        note,
                        wft_scheduled_id.take(),
                        sched_ts,
                        &scheduled_task_queue(&tq, sticky_queue),
                        wft_timeout_ms,
                        cum_history_bytes,
                        min_eid,
                    );
                    last_wft_sched_id = closed_sched_id;
                    pending_wft_sched_ts = Some(closed_ts);
                    // `failWorkflowTask` clears the sticky queue: the retry goes to the normal one.
                    sticky_queue = "";
                    pending_wft_unrecorded = note.retry != WftRetry::Ordinary;
                    flush_until_seq = note.closed_seq;
                }
                // The retry is pending from here on, whatever the next step turns out to be.
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
                first_wft_not_before_ms = 0;
            }
            if let Some(sink) = run_links.event_step_seqs {
                sink.borrow_mut().resize(events.len(), step.step_seq);
            }
            return;
        }
        let in_flush = pass == StepPass::FlushedStep;
        // The pending task was scheduled by the event before this step, so its
        // `WorkflowTaskScheduled` comes first. A transient retry has none yet, a first task
        // held back by a start delay is scheduled only when the delay ends, and events flushed
        // or fired together get one task after the last of them.
        let fires_with_previous = matches!(
            step.kind,
            FusedStepKind::TimerFired | FusedStepKind::ActivityTimedOut
        ) && last_rendered_step == Some((step.kind, step.timestamp_ms));
        if has_open_wft_trigger
            && !in_paused_span
            && wft_scheduled_id.is_none()
            && !pending_wft_unrecorded
            && !in_flush
            && !fires_with_previous
            && step.step_seq >= flush_until_seq
            && step.timestamp_ms >= first_wft_not_before_ms
        {
            let sched_ts = pending_wft_sched_ts.take().unwrap_or(last_ts);
            let sched_ts = if first_wft_not_before_ms > 0 {
                later_timestamp(sched_ts, first_wft_not_before_ms)
            } else {
                sched_ts
            };
            let sched_id = next_event_id;
            if sched_id > min_eid {
                events.push(wft_scheduled_event(
                    sched_id,
                    sched_ts,
                    &scheduled_task_queue(&tq, sticky_queue),
                    wft_timeout_ms,
                ));
            }
            wft_scheduled_id = Some(sched_id);
            next_event_id += 1;
            first_wft_not_before_ms = 0;
        }
        last_rendered_step = Some((step.kind, step.timestamp_ms));
        let ts = if step.timestamp_ms > 0 {
            let t = ProtoTimestamp::from_epoch_millis(step.timestamp_ms);
            last_ts = t;
            t
        } else {
            last_ts
        };
        let is_terminal_step = matches!(
            step.kind,
            FusedStepKind::WorkflowCompleted
                | FusedStepKind::WorkflowFailed
                | FusedStepKind::WorkflowCanceled
                | FusedStepKind::WorkflowTerminated
                | FusedStepKind::WorkflowTimedOut
                | FusedStepKind::WorkflowContinuedAsNew
        );
        // Command-produced steps occur *after* `WorkflowTaskStarted` in history, so their payload
        // bytes must only be added to `cum_history_bytes` after `emit_or_reuse_wft` emits
        // `WorkflowTaskStarted` — keeping `history_size_bytes` and `suggest_continue_as_new`
        // 100% identical between live `WorkerPoll` execution and replay!
        let is_command_step = matches!(
            step.kind,
            FusedStepKind::ActivityScheduled
                | FusedStepKind::TimerStarted
                | FusedStepKind::TimerCanceled
                | FusedStepKind::WorkflowTaskEmpty
                | FusedStepKind::WorkflowCompleted
                | FusedStepKind::WorkflowFailed
                | FusedStepKind::WorkflowCanceled
                | FusedStepKind::MarkerRecorded
                | FusedStepKind::UpsertSearchAttributes
                | FusedStepKind::WorkflowContinuedAsNew
                | FusedStepKind::ActivityCancelRequested
                | FusedStepKind::ChildWorkflowInitiated
                | FusedStepKind::CancelExternalInitiated
                | FusedStepKind::SignalExternalInitiated
                | FusedStepKind::WorkflowUpdateAccepted
                | FusedStepKind::WorkflowUpdateCompleted
        );
        let mut loaded_byte_len: Option<i64> = None;

        let same_turn = (step.aux_attempt_or_ms & STEP_AUX_SAME_TURN_CONT) != 0;
        let was_act_started = (step.aux_attempt_or_ms & STEP_AUX_ACT_WAS_STARTED) != 0;
        let clean_aux =
            step.aux_attempt_or_ms & !(STEP_AUX_SAME_TURN_CONT | STEP_AUX_ACT_WAS_STARTED);

        let eff_wft_started_ms = run_links
            .wft_started_overrides
            .and_then(|m| {
                m.get(&(chunk.branch_id, step.step_seq))
                    .or_else(|| m.get(&(slot.key.branch_id, step.step_seq)))
                    .or_else(|| m.get(&(0, step.step_seq)))
                    .copied()
            })
            .unwrap_or(step.wft_started_ms);

        let step_worker = run_links
            .wft_workers
            .and_then(|m| wft_worker_for(m, chunk.branch_id, step.step_seq));

        let mut emit_or_reuse_wft =
            |events: &mut Vec<HistoryEvent>,
             step_ts: ProtoTimestamp,
             _wft_started_ms: u64,
             pending_sched_ts: &mut Option<ProtoTimestamp>,
             open_trigger: &mut bool,
             emitted_for_trigger: &mut bool,
             cur_cum_bytes: i64|
             -> i64 {
                let same_wft_lease = eff_wft_started_ms == 0
                    || last_emitted_wft_started_ms == 0
                    || eff_wft_started_ms == last_emitted_wft_started_ms;
                if same_turn
                    && !*open_trigger
                    && *emitted_for_trigger
                    && same_wft_lease
                    && last_wft_comp_id > 0
                {
                    return last_wft_comp_id;
                }
                let sched_ts = pending_sched_ts.take().unwrap_or(step_ts);
                let start_ts = if eff_wft_started_ms > 0 {
                    ProtoTimestamp::from_epoch_millis(eff_wft_started_ms)
                } else {
                    step_ts
                };
                *open_trigger = false;
                *emitted_for_trigger = true;
                last_emitted_wft_started_ms = eff_wft_started_ms;
                pending_wft_unrecorded = false;

                first_wft_not_before_ms = 0;

                // A transient or speculative task's `WorkflowTaskScheduled` is written only now
                // that it ran; any other task's was written when it was scheduled.
                let wft_sched_id = match wft_scheduled_id.take() {
                    Some(id) => id,
                    None => {
                        let id = next_event_id;
                        if id > min_eid {
                            let turn_attempt = turn_notes
                                .and_then(|m| {
                                    lookup_by_step(
                                        m,
                                        chunk.branch_id,
                                        slot.key.branch_id,
                                        step.step_seq,
                                    )
                                })
                                .map_or(1, |n| n.attempt.max(1) as i32);
                            let mut sched_ev = wft_scheduled_event(
                                id,
                                sched_ts,
                                &scheduled_task_queue(&tq, sticky_queue),
                                wft_timeout_ms,
                            );
                            set_wft_scheduled_attempt(&mut sched_ev, turn_attempt);
                            events.push(sched_ev);
                        }
                        next_event_id += 1;
                        id
                    }
                };
                last_wft_sched_id = wft_sched_id;

                let wft_start_id = next_event_id;
                prev_started_wft_id = current_started_wft_id;
                current_started_wft_id = wft_start_id;
                if wft_start_id > min_eid {
                    let approx_bytes = cur_cum_bytes.saturating_add((wft_start_id - 1) * 96);
                    events.push(wft_started_event(
                        wft_start_id,
                        start_ts,
                        wft_sched_id,
                        approx_bytes,
                        step_worker,
                    ));
                }
                next_event_id += 1;

                let wft_comp_id = next_event_id;
                if wft_comp_id > min_eid {
                    let step_sdk_meta = run_links.wft_sdk_metadata.and_then(|m| {
                        m.get(&(chunk.branch_id, step.step_seq))
                            .or_else(|| m.get(&(slot.key.branch_id, step.step_seq)))
                            .or_else(|| m.get(&(0, step.step_seq)))
                            .cloned()
                    });
                    events.push(wft_completed_event(
                        wft_comp_id,
                        step_ts,
                        wft_sched_id,
                        wft_start_id,
                        step_sdk_meta,
                        step_worker,
                    ));
                }
                next_event_id += 1;
                last_wft_comp_id = wft_comp_id;
                // The completion sets or clears the sticky queue for the tasks after it.
                if let Some(queue) = sticky_after_turn.and_then(|m| {
                    lookup_by_step(m, chunk.branch_id, slot.key.branch_id, step.step_seq)
                }) {
                    sticky_queue = queue.as_str();
                }
                wft_comp_id
            };

        let aid = step.activity_or_timer_id;
        let act_started_ts = if step.wft_started_ms > 0 {
            let clamped = if step.timestamp_ms > 0 {
                step.wft_started_ms.min(step.timestamp_ms)
            } else {
                step.wft_started_ms
            };
            ProtoTimestamp::from_epoch_millis(clamped)
        } else {
            ts
        };

        let events_len_before_step = events.len();

        match step.kind {
            FusedStepKind::WorkflowStarted => {
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                    let step_meta_opt = run_links.step_cmd_meta.and_then(|m| {
                        m.get(&(chunk.branch_id, step.step_seq))
                            .or_else(|| m.get(&(slot.key.branch_id, step.step_seq)))
                            .or_else(|| m.get(&(0, step.step_seq)))
                    });
                    let first_run = if run_links.first_execution_run_id.is_empty() {
                        run_id.to_string()
                    } else {
                        run_links.first_execution_run_id.to_string()
                    };
                    // Temporal names a root only on a workflow that has a parent; a workflow
                    // without one is its own root and the event leaves the field out.
                    let root_exec_opt = (!run_links.parent_workflow_id.is_empty()).then(|| {
                        if run_links.root_workflow_id.is_empty() {
                            WorkflowExecution {
                                workflow_id: run_links.parent_workflow_id.to_string(),
                                run_id: run_links.parent_run_id.to_string(),
                            }
                        } else {
                            WorkflowExecution {
                                workflow_id: run_links.root_workflow_id.to_string(),
                                run_id: if run_links.root_run_id.is_empty() {
                                    run_links.parent_run_id.to_string()
                                } else {
                                    run_links.root_run_id.to_string()
                                },
                            }
                        }
                    });
                    let exec_timeout_ms = run_links
                        .workflow_execution_timeout_ms
                        .filter(|&m| m > 0);
                    let chain_start_ms = if run_links.chain_started_at_ms > 0 {
                        run_links.chain_started_at_ms
                    } else {
                        step.timestamp_ms
                    };
                    let mut started_ev = make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
                        history_event::Attributes::WorkflowExecutionStartedEventAttributes(
                            WorkflowExecutionStartedEventAttributes {
                                workflow_type: Some(WorkflowType {
                                    name: workflow_type_name.to_string(),
                                }),
                                parent_workflow_namespace: run_links
                                    .parent_workflow_namespace
                                    .to_string(),
                                parent_workflow_namespace_id: if run_links
                                    .parent_workflow_id
                                    .is_empty()
                                    || run_links.parent_workflow_namespace.is_empty()
                                {
                                    String::new()
                                } else {
                                    namespace_uuid(run_links.parent_workflow_namespace)
                                },
                                parent_workflow_execution: if run_links
                                    .parent_workflow_id
                                    .is_empty()
                                {
                                    None
                                } else {
                                    Some(WorkflowExecution {
                                        workflow_id: run_links.parent_workflow_id.to_string(),
                                        run_id: run_links.parent_run_id.to_string(),
                                    })
                                },
                                parent_initiated_event_id: run_links.parent_initiated_event_id,
                                root_workflow_execution: root_exec_opt,
                                task_queue: Some(tq.clone()),
                                input: payloads_opt,
                                workflow_execution_timeout: exec_timeout_ms
                                    .map(ProtoDuration::from_millis),
                                workflow_run_timeout: (run_timeout_ms > 0
                                    || run_links.run_timeout_recorded)
                                    .then(|| ProtoDuration::from_millis(run_timeout_ms)),
                                workflow_task_timeout: Some(ProtoDuration::from_millis(
                                    wft_timeout_ms,
                                )),
                                initiator: run_links.initiator,
                                workflow_execution_expiration_time: exec_timeout_ms.map(|t| {
                                    ProtoTimestamp::from_epoch_millis(
                                        chain_start_ms.saturating_add(t),
                                    )
                                }),
                                workflow_id: run_links.workflow_id.to_string(),
                                continued_execution_run_id: run_links
                                    .continued_execution_run_id
                                    .to_string(),
                                continued_failure: run_links.continued_failure.cloned(),
                                last_completion_result: run_links.last_completion_result.cloned(),
                                original_execution_run_id: if original_run_id.is_empty() {
                                    run_id.to_string()
                                } else {
                                    original_run_id.to_string()
                                },
                                identity: run_links.identity.to_string(),
                                first_execution_run_id: first_run,
                                retry_policy: run_links
                                    .retry_policy
                                    .map(|p| retry_policy_with_defaults(Some(p))),
                                attempt: run_links.attempt.max(1),
                                cron_schedule: run_links.cron_schedule.to_string(),
                                memo: non_empty_memo(run_links.memo.cloned()),
                                search_attributes: non_empty_search_attributes(
                                    run_links.search_attributes.cloned(),
                                ),
                                header: run_links.header.cloned(),
                                first_workflow_task_backoff: Some(ProtoDuration::from_millis(
                                    run_links.first_workflow_task_backoff_ms.unwrap_or(0),
                                )),
                                priority: run_links.priority.cloned(),
                                ..Default::default()
                            },
                        ),
                    );
                    started_ev.user_metadata = run_links
                        .user_metadata
                        .cloned()
                        .or_else(|| step_meta_opt.and_then(|sm| sm.user_metadata.clone()));
                    events.push(started_ev);
                }
                first_wft_not_before_ms = step.timestamp_ms.saturating_add(
                    run_links.first_workflow_task_backoff_ms.unwrap_or(0),
                );
                pending_wft_sched_ts = Some(ts);
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ActivityScheduled => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let sched_id = next_event_id;
                next_event_id += 1;
                scheduled_act_ids.insert(aid, sched_id);
                if sched_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                    let act_name = activity_names
                        .get(&(chunk.branch_id, aid))
                        .or_else(|| activity_names.get(&(slot.key.branch_id, aid)))
                        .or_else(|| activity_names.get(&(0, aid)))
                        .cloned()
                        .unwrap_or_else(|| format!("activity_{aid}"));
                    let rp = retry_policy_with_defaults(
                        activity_policies
                            .get(&(chunk.branch_id, aid))
                            .or_else(|| activity_policies.get(&(slot.key.branch_id, aid)))
                            .or_else(|| activity_policies.get(&(0, aid))),
                    );
                    // An activity scheduled before timeouts were recorded ran under the engine's
                    // 30 s fallback.
                    let to_spec = activity_timeouts
                        .get(&(chunk.branch_id, aid))
                        .or_else(|| activity_timeouts.get(&(slot.key.branch_id, aid)))
                        .or_else(|| activity_timeouts.get(&(0, aid)))
                        .copied()
                        .unwrap_or(ActivityTimeoutAttr {
                            schedule_to_close_ms: Some(30_000),
                            start_to_close_ms: Some(30_000),
                            ..Default::default()
                        });
                    let eff_to = to_spec.effective(run_timeout_ms);
                    let cmd_flags = run_links
                        .activity_cmd_flags
                        .and_then(|m| {
                            m.get(&(chunk.branch_id, aid))
                                .or_else(|| m.get(&(slot.key.branch_id, aid)))
                                .or_else(|| m.get(&(0, aid)))
                                .copied()
                        })
                        .unwrap_or(0);
                    let act_id_str = activity_custom_ids
                        .get(&(chunk.branch_id, aid))
                        .or_else(|| activity_custom_ids.get(&(slot.key.branch_id, aid)))
                        .or_else(|| activity_custom_ids.get(&(0, aid)))
                        .cloned()
                        .unwrap_or_else(|| aid.to_string());
                    let act_tq = run_links
                        .activity_task_queues
                        .and_then(|m| {
                            m.get(&(chunk.branch_id, aid))
                                .or_else(|| m.get(&(slot.key.branch_id, aid)))
                                .or_else(|| m.get(&(0, aid)))
                        })
                        .filter(|s| !s.is_empty())
                        .map(|name| TaskQueue {
                            name: name.clone(),
                            kind: TASK_QUEUE_KIND_NORMAL,
                            ..Default::default()
                        })
                        .unwrap_or_else(|| tq.clone());
                    let act_hdr = run_links.activity_headers.and_then(|m| {
                        m.get(&(chunk.branch_id, aid))
                            .or_else(|| m.get(&(slot.key.branch_id, aid)))
                            .or_else(|| m.get(&(0, aid)))
                            .cloned()
                    });
                    let act_prio = run_links.activity_priorities.and_then(|m| {
                        m.get(&(chunk.branch_id, aid))
                            .or_else(|| m.get(&(slot.key.branch_id, aid)))
                            .or_else(|| m.get(&(0, aid)))
                            .cloned()
                    });
                    events.push(make_history_event(
                        sched_id,
                        Some(ts),
                        EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
                        history_event::Attributes::ActivityTaskScheduledEventAttributes(
                            ActivityTaskScheduledEventAttributes {
                                activity_id: act_id_str,
                                activity_type: Some(ActivityType { name: act_name }),
                                task_queue: Some(act_tq),
                                header: act_hdr.or_else(|| {
                                    (cmd_flags & ACTIVITY_CMD_HEADER_PRESENT != 0)
                                        .then(Header::default)
                                }),
                                input: payloads_opt,
                                schedule_to_close_timeout: Some(ProtoDuration::from_millis(
                                    eff_to.schedule_to_close_ms,
                                )),
                                schedule_to_start_timeout: Some(ProtoDuration::from_millis(
                                    eff_to.schedule_to_start_ms,
                                )),
                                start_to_close_timeout: Some(ProtoDuration::from_millis(
                                    eff_to.start_to_close_ms,
                                )),
                                heartbeat_timeout: Some(ProtoDuration::from_millis(
                                    eff_to.heartbeat_ms,
                                )),
                                workflow_task_completed_event_id: wft_comp_id,
                                retry_policy: Some(rp),
                                use_workflow_build_id: cmd_flags
                                    & ACTIVITY_CMD_USE_WORKFLOW_BUILD_ID
                                    != 0,
                                priority: act_prio,
                                ..Default::default()
                            },
                        ),
                    ));
                }
            }
            FusedStepKind::ActivityCompleted => {
                let sched_id = scheduled_act_ids.get(&aid).copied().unwrap_or(1);
                let act_start_id = next_event_id;
                next_event_id += 1;
                let act_comp_id = next_event_id;
                next_event_id += 1;
                if act_start_id > min_eid || act_comp_id > min_eid {
                    let attempt_meta =
                        activity_attempt_meta(&run_links, chunk.branch_id, slot.key.branch_id, aid);
                    let (started_identity, closing_identity) =
                        activity_event_identities(attempt_meta);
                    if act_start_id > min_eid {
                        events.push(activity_started_event(
                            act_start_id,
                            act_started_ts,
                            sched_id,
                            (clean_aux.max(1)) as i32,
                            started_identity,
                            attempt_meta.and_then(|m| m.retry_last_failure.as_ref()),
                            attempt_meta.and_then(|m| m.worker_version.clone()),
                        ));
                    }
                    if act_comp_id > min_eid {
                        let raw_bytes = load_step_raw_bytes(
                            step,
                            tail_mode,
                            is_terminal_step,
                            &mut loaded_byte_len,
                            &mut resolve_cas,
                        );
                        let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                        events.push(make_history_event(
                            act_comp_id,
                            Some(ts),
                            EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
                            history_event::Attributes::ActivityTaskCompletedEventAttributes(
                                ActivityTaskCompletedEventAttributes {
                                    result: payloads_opt,
                                    scheduled_event_id: sched_id,
                                    started_event_id: act_start_id,
                                    identity: closing_identity,
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ActivityFailed => {
                let sched_id = scheduled_act_ids.get(&aid).copied().unwrap_or(1);
                let act_start_id = next_event_id;
                next_event_id += 1;
                let act_fail_id = next_event_id;
                next_event_id += 1;
                if act_start_id > min_eid || act_fail_id > min_eid {
                    let attempt_meta =
                        activity_attempt_meta(&run_links, chunk.branch_id, slot.key.branch_id, aid);
                    let (started_identity, closing_identity) =
                        activity_event_identities(attempt_meta);
                    let recorded_retry_state = ((clean_aux & STEP_AUX_ACT_RETRY_STATE_MASK)
                        >> STEP_AUX_ACT_RETRY_STATE_SHIFT) as i32;
                    let failed_attempt = clean_aux & !STEP_AUX_ACT_RETRY_STATE_MASK;
                    if act_start_id > min_eid {
                        events.push(activity_started_event(
                            act_start_id,
                            act_started_ts,
                            sched_id,
                            (failed_attempt.max(1)) as i32,
                            started_identity,
                            attempt_meta.and_then(|m| m.retry_last_failure.as_ref()),
                            attempt_meta.and_then(|m| m.worker_version.clone()),
                        ));
                    }
                    if act_fail_id > min_eid {
                        let raw_bytes = load_step_raw_bytes(
                            step,
                            tail_mode,
                            is_terminal_step,
                            &mut loaded_byte_len,
                            &mut resolve_cas,
                        );
                        // Preserves `encoded_attributes` (tag 20), `server_failure_info`, `cause`, etc. verbatim!
                        let failure_obj = raw_bytes
                            .as_deref()
                            .and_then(|b| Failure::decode(b).ok())
                            .unwrap_or_else(|| {
                                default_application_failure(
                                    "activity failed".to_string(),
                                    "PythonSDK",
                                )
                            });
                        let rp_for_fail = activity_policies
                            .get(&(chunk.branch_id, aid))
                            .or_else(|| activity_policies.get(&(slot.key.branch_id, aid)))
                            .or_else(|| activity_policies.get(&(0, aid)));
                        let retry_state = if recorded_retry_state != 0 {
                            recorded_retry_state
                        } else {
                            activity_parity::legacy_failed_retry_state(&failure_obj, rp_for_fail)
                        };
                        events.push(make_history_event(
                            act_fail_id,
                            Some(ts),
                            EVENT_TYPE_ACTIVITY_TASK_FAILED,
                            history_event::Attributes::ActivityTaskFailedEventAttributes(
                                ActivityTaskFailedEventAttributes {
                                    failure: Some(failure_obj),
                                    scheduled_event_id: sched_id,
                                    started_event_id: act_start_id,
                                    identity: closing_identity,
                                    retry_state,
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ActivityTimedOut => {
                let sched_id = scheduled_act_ids.get(&aid).copied().unwrap_or(1);
                let act_start_id = if was_act_started {
                    let sid = next_event_id;
                    next_event_id += 1;
                    sid
                } else {
                    0
                };
                let act_to_id = next_event_id;
                next_event_id += 1;
                if (was_act_started && act_start_id > min_eid) || act_to_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let attempt_meta =
                        activity_attempt_meta(&run_links, chunk.branch_id, slot.key.branch_id, aid);
                    // The attempt before this one ended either on a timeout, whose type the step
                    // carries, or on a failure a worker reported, which the edge kept.
                    let previous_attempt_timeout = raw_bytes
                        .as_deref()
                        .and_then(|b| b.get(8).copied())
                        .map_or(0, i32::from);
                    let previous_attempt_failure = if previous_attempt_timeout != 0 {
                        Some(activity_parity::attempt_timeout_failure(
                            previous_attempt_timeout,
                        ))
                    } else {
                        attempt_meta.and_then(|m| m.retry_last_failure.clone())
                    };
                    if was_act_started && act_start_id > min_eid {
                        events.push(activity_started_event(
                            act_start_id,
                            act_started_ts,
                            sched_id,
                            (clean_aux.max(1)) as i32,
                            activity_event_identities(attempt_meta).0,
                            previous_attempt_failure.as_ref(),
                            None,
                        ));
                    }
                    if act_to_id > min_eid {
                        let (timeout_type, retry_state) = match raw_bytes.as_deref() {
                            Some(b) if b.len() >= 8 => (
                                i32::from_le_bytes(b[0..4].try_into().unwrap()),
                                i32::from_le_bytes(b[4..8].try_into().unwrap()),
                            ),
                            _ => (TIMEOUT_TYPE_START_TO_CLOSE, RETRY_STATE_TIMEOUT),
                        };
                        let last_hb = run_links.activity_heartbeat_details.and_then(|m| {
                            m.get(&(chunk.branch_id, aid))
                                .or_else(|| {
                                    if slot.key.branch_id == 0 {
                                        m.get(&(0, aid))
                                    } else {
                                        None
                                    }
                                })
                                .cloned()
                        });
                        let failure_obj = activity_parity::closing_timeout_failure(
                            timeout_type,
                            retry_state,
                            last_hb,
                            previous_attempt_failure,
                        );
                        events.push(make_history_event(
                            act_to_id,
                            Some(ts),
                            EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
                            history_event::Attributes::ActivityTaskTimedOutEventAttributes(
                                ActivityTaskTimedOutEventAttributes {
                                    failure: Some(failure_obj),
                                    scheduled_event_id: sched_id,
                                    started_event_id: act_start_id,
                                    retry_state,
                                },
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::TimerStarted => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let t_start_id = next_event_id;
                next_event_id += 1;
                started_timer_ids.insert(aid, t_start_id);
                open_timer_ids.insert(aid, t_start_id);
                let custom_timer_id = run_links.timer_custom_ids.and_then(|m| {
                    m.get(&(chunk.branch_id, aid))
                        .or_else(|| m.get(&(slot.key.branch_id, aid)))
                        .or_else(|| m.get(&(0, aid)))
                });
                if let Some(custom) = custom_timer_id {
                    started_timer_strs.insert(aid, custom.clone());
                }
                if t_start_id > min_eid {
                    let timer_id_str = custom_timer_id
                        .cloned()
                        .unwrap_or_else(|| aid.to_string());
                    events.push(make_history_event(
                        t_start_id,
                        Some(ts),
                        EVENT_TYPE_TIMER_STARTED,
                        history_event::Attributes::TimerStartedEventAttributes(
                            TimerStartedEventAttributes {
                                timer_id: timer_id_str,
                                start_to_fire_timeout: Some(ProtoDuration::from_millis(
                                    step.timer_duration_ms(),
                                )),
                                workflow_task_completed_event_id: wft_comp_id,
                            },
                        ),
                    ));
                }
            }
            FusedStepKind::TimerFired => {
                if let Some(started_id) = open_timer_ids.remove(&aid) {
                    let ev_id = next_event_id;
                    next_event_id += 1;
                    if ev_id > min_eid {
                        let timer_id_str = started_timer_strs
                            .get(&aid)
                            .cloned()
                            .or_else(|| {
                                run_links.timer_custom_ids.and_then(|m| {
                                    m.get(&(chunk.branch_id, aid))
                                        .or_else(|| m.get(&(slot.key.branch_id, aid)))
                                        .or_else(|| m.get(&(0, aid)))
                                        .cloned()
                                })
                            })
                            .unwrap_or_else(|| aid.to_string());
                        events.push(make_history_event(
                            ev_id,
                            Some(ts),
                            EVENT_TYPE_TIMER_FIRED,
                            history_event::Attributes::TimerFiredEventAttributes(
                                TimerFiredEventAttributes {
                                    timer_id: timer_id_str,
                                    started_event_id: started_id,
                                },
                            ),
                        ));
                    }
                    if pending_wft_sched_ts.is_none() {
                        pending_wft_sched_ts = Some(ts);
                    }
                    has_open_wft_trigger = true;
                    wft_emitted_for_open_trigger = false;
                }
            }
            FusedStepKind::TimerCanceled => {
                if let Some(started_id) = open_timer_ids.remove(&aid) {
                    let wft_comp_id = emit_or_reuse_wft(
                        &mut events,
                        ts,
                        step.wft_started_ms,
                        &mut pending_wft_sched_ts,
                        &mut has_open_wft_trigger,
                        &mut wft_emitted_for_open_trigger,
                        cum_history_bytes,
                    );
                    let ev_id = next_event_id;
                    next_event_id += 1;
                    if ev_id > min_eid {
                        let timer_id_str = started_timer_strs
                            .get(&aid)
                            .cloned()
                            .or_else(|| {
                                run_links.timer_custom_ids.and_then(|m| {
                                    m.get(&(chunk.branch_id, aid))
                                        .or_else(|| m.get(&(slot.key.branch_id, aid)))
                                        .or_else(|| m.get(&(0, aid)))
                                        .cloned()
                                })
                            })
                            .unwrap_or_else(|| aid.to_string());
                        events.push(make_history_event(
                            ev_id,
                            Some(ts),
                            EVENT_TYPE_TIMER_CANCELED,
                            history_event::Attributes::TimerCanceledEventAttributes(
                                TimerCanceledEventAttributes {
                                    timer_id: timer_id_str,
                                    started_event_id: started_id,
                                    workflow_task_completed_event_id: wft_comp_id,
                                    identity: recorded_identity(
                                        step_worker.map(|w| w.identity.as_str()),
                                    ),
                                },
                            ),
                        ));
                    }
                }
            }
            FusedStepKind::WorkflowSignaled => {
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                    let sig_name = signal_names
                        .get(&aid)
                        .cloned()
                        .unwrap_or_else(|| "signal".to_string());
                    let sig_hdr = run_links.signal_headers.and_then(|m| m.get(&aid).cloned());
                    let sig_origin = run_links.signal_origins.and_then(|m| m.get(&aid));
                    let sig_ident = run_links
                        .signal_identities
                        .and_then(|m| m.get(&aid).map(String::as_str))
                        .filter(|s| !s.is_empty())
                        .unwrap_or("flux-signal")
                        .to_string();
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
                        history_event::Attributes::WorkflowExecutionSignaledEventAttributes(
                            WorkflowExecutionSignaledEventAttributes {
                                signal_name: sig_name,
                                input: payloads_opt,
                                identity: sig_ident,
                                header: sig_hdr,
                                request_id: sig_origin
                                    .map(|o| o.request_id.clone())
                                    .unwrap_or_default(),
                                external_workflow_execution: sig_origin
                                    .and_then(|o| o.external_workflow_execution.clone()),
                                ..Default::default()
                            },
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::WorkflowCancelRequested => {
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let cause_str = raw_bytes
                        .as_deref()
                        .map(|b| String::from_utf8_lossy(b).into_owned())
                        .unwrap_or_default();
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
                        history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(
                            run_links
                                .cancel_requests
                                .and_then(|m| {
                                    m.get(&(chunk.branch_id, step.step_seq))
                                        .or_else(|| m.get(&(slot.key.branch_id, step.step_seq)))
                                })
                                .cloned()
                                .unwrap_or(WorkflowExecutionCancelRequestedEventAttributes {
                                    cause: cause_str,
                                    external_initiated_event_id: 0,
                                    external_workflow_execution: None,
                                    identity: "flux-client".to_string(),
                                }),
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::WorkflowTaskEmpty => {
                let _ = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
            }
            FusedStepKind::WorkflowCompleted => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
                        history_event::Attributes::WorkflowExecutionCompletedEventAttributes(
                            WorkflowExecutionCompletedEventAttributes {
                                result: payloads_opt,
                                workflow_task_completed_event_id: wft_comp_id,
                                new_execution_run_id: run_links.next_execution_run_id.to_string(),
                            },
                        ),
                    ));
                }
                saw_terminal_step = true;
            }
            FusedStepKind::WorkflowFailed => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let failure_obj = raw_bytes
                        .as_deref()
                        .and_then(|b| Failure::decode(b).ok())
                        .unwrap_or_else(|| {
                            let msg = raw_bytes
                                .as_deref()
                                .map(|b| String::from_utf8_lossy(b).into_owned())
                                .unwrap_or_else(|| "workflow failed".to_string());
                            default_application_failure(msg, "PythonSDK")
                        });
                    let fail_retry_state = workflow_failure_retry_state(
                        run_links.retry_policy,
                        run_links.attempt,
                        &failure_obj,
                        !run_links.next_execution_run_id.is_empty(),
                    );
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
                        history_event::Attributes::WorkflowExecutionFailedEventAttributes(
                            WorkflowExecutionFailedEventAttributes {
                                failure: Some(failure_obj),
                                retry_state: fail_retry_state,
                                workflow_task_completed_event_id: wft_comp_id,
                                new_execution_run_id: run_links.next_execution_run_id.to_string(),
                            },
                        ),
                    ));
                }
                saw_terminal_step = true;
            }
            FusedStepKind::WorkflowCanceled => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
                        history_event::Attributes::WorkflowExecutionCanceledEventAttributes(
                            WorkflowExecutionCanceledEventAttributes {
                                workflow_task_completed_event_id: wft_comp_id,
                                details: payloads_opt,
                            },
                        ),
                    ));
                }
                saw_terminal_step = true;
            }
            FusedStepKind::WorkflowTerminated => {
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let term_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| WorkflowExecutionTerminatedEventAttributes::decode(b).ok())
                        .unwrap_or_else(|| WorkflowExecutionTerminatedEventAttributes {
                            reason: raw_bytes
                                .as_deref()
                                .map(|b| String::from_utf8_lossy(b).into_owned())
                                .unwrap_or_else(|| "terminated".to_string()),
                            details: None,
                            identity: "flux-server".to_string(),
                        });
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
                        history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(
                            term_attrs,
                        ),
                    ));
                }
                pending_wft_sched_ts = None;
                has_open_wft_trigger = false;
                wft_emitted_for_open_trigger = false;
                saw_terminal_step = true;
            }
            FusedStepKind::WorkflowTimedOut => {
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut to_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| WorkflowExecutionTimedOutEventAttributes::decode(b).ok())
                        .unwrap_or(WorkflowExecutionTimedOutEventAttributes {
                            retry_state: RETRY_STATE_TIMEOUT,
                            new_execution_run_id: String::new(),
                        });
                    if to_attrs.new_execution_run_id.is_empty()
                        && !run_links.next_execution_run_id.is_empty()
                    {
                        to_attrs.retry_state = 1; // RETRY_STATE_IN_PROGRESS
                        to_attrs.new_execution_run_id = run_links.next_execution_run_id.to_string();
                    }
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
                        history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(
                            to_attrs,
                        ),
                    ));
                }
                pending_wft_sched_ts = None;
                has_open_wft_trigger = false;
                wft_emitted_for_open_trigger = false;
                saw_terminal_step = true;
            }
            FusedStepKind::MarkerRecorded => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let cmd_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| RecordMarkerCommandAttributes::decode(b).ok())
                        .unwrap_or_default();
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_MARKER_RECORDED,
                        history_event::Attributes::MarkerRecordedEventAttributes(
                            MarkerRecordedEventAttributes {
                                marker_name: cmd_attrs.marker_name,
                                details: cmd_attrs.details,
                                workflow_task_completed_event_id: wft_comp_id,
                                header: cmd_attrs.header,
                                failure: cmd_attrs.failure,
                            },
                        ),
                    ));
                }
            }
            FusedStepKind::UpsertSearchAttributes => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    if let Some(memo_bytes) = raw_bytes
                        .as_deref()
                        .and_then(|b| b.strip_prefix(FLUX_MOD_PROPS_V1_PREFIX))
                    {
                        let upserted_memo = Memo::decode(memo_bytes).ok();
                        events.push(make_history_event(
                            ev_id,
                            Some(ts),
                            EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED,
                            history_event::Attributes::WorkflowPropertiesModifiedEventAttributes(
                                WorkflowPropertiesModifiedEventAttributes {
                                    workflow_task_completed_event_id: wft_comp_id,
                                    upserted_memo,
                                },
                            ),
                        ));
                    } else {
                        let cmd_attrs = raw_bytes
                            .as_deref()
                            .and_then(|b| {
                                UpsertWorkflowSearchAttributesCommandAttributes::decode(b).ok()
                            })
                            .unwrap_or_default();
                        events.push(make_history_event(
                            ev_id,
                            Some(ts),
                            EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
                            history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(
                                UpsertWorkflowSearchAttributesEventAttributes {
                                    workflow_task_completed_event_id: wft_comp_id,
                                    search_attributes: cmd_attrs.search_attributes,
                                },
                            ),
                        ));
                    }
                }
            }
            FusedStepKind::WorkflowContinuedAsNew => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut can_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| WorkflowExecutionContinuedAsNewEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    can_attrs.workflow_task_completed_event_id = wft_comp_id;
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
                        history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
                            can_attrs,
                        ),
                    ));
                }
                saw_terminal_step = true;
            }
            FusedStepKind::ActivityCancelRequested => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let sched_id = scheduled_act_ids.get(&aid).copied().unwrap_or(1);
                let req_eid = next_event_id;
                next_event_id += 1;
                act_cancel_req_ids.insert(aid, req_eid);
                if req_eid > min_eid {
                    events.push(make_history_event(
                        req_eid,
                        Some(ts),
                        EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
                        history_event::Attributes::ActivityTaskCancelRequestedEventAttributes(
                            ActivityTaskCancelRequestedEventAttributes {
                                scheduled_event_id: sched_id,
                                workflow_task_completed_event_id: wft_comp_id,
                            },
                        ),
                    ));
                }
            }
            FusedStepKind::ActivityCanceled => {
                let sched_id = scheduled_act_ids.get(&aid).copied().unwrap_or(1);
                let act_start_id = if was_act_started {
                    let sid = next_event_id;
                    next_event_id += 1;
                    sid
                } else {
                    0
                };
                let cancel_eid = next_event_id;
                next_event_id += 1;
                if (was_act_started && act_start_id > min_eid) || cancel_eid > min_eid {
                    let attempt_meta =
                        activity_attempt_meta(&run_links, chunk.branch_id, slot.key.branch_id, aid);
                    let (started_identity, closing_identity) =
                        activity_event_identities(attempt_meta);
                    if was_act_started && act_start_id > min_eid {
                        events.push(activity_started_event(
                            act_start_id,
                            act_started_ts,
                            sched_id,
                            (clean_aux.max(1)) as i32,
                            started_identity,
                            attempt_meta.and_then(|m| m.retry_last_failure.as_ref()),
                            None,
                        ));
                    }
                    if cancel_eid > min_eid {
                        let raw_bytes = load_step_raw_bytes(
                            step,
                            tail_mode,
                            is_terminal_step,
                            &mut loaded_byte_len,
                            &mut resolve_cas,
                        );
                        let payloads_opt = raw_bytes.as_deref().and_then(decode_stored_payloads);
                        let cancel_req_id = act_cancel_req_ids.get(&aid).copied().unwrap_or(sched_id);
                        // No worker holds an activity that never started: the workflow task that asked
                        // for the cancellation closes it, under that worker's identity.
                        let canceled_by = if was_act_started {
                            closing_identity
                        } else {
                            recorded_identity(step_worker.map(|w| w.identity.as_str()))
                        };
                        events.push(make_history_event(
                            cancel_eid,
                            Some(ts),
                            EVENT_TYPE_ACTIVITY_TASK_CANCELED,
                            history_event::Attributes::ActivityTaskCanceledEventAttributes(
                                ActivityTaskCanceledEventAttributes {
                                    details: payloads_opt.or_else(|| {
                                        (!was_act_started).then(activity_not_started_details)
                                    }),
                                    latest_cancel_requested_event_id: cancel_req_id,
                                    scheduled_event_id: sched_id,
                                    started_event_id: act_start_id,
                                    identity: canceled_by,
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowInitiated => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let init_eid = next_event_id;
                next_event_id += 1;
                child_wf_event_ids.insert(aid, (init_eid, 0, wft_comp_id));
                if init_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let cmd_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| StartChildWorkflowExecutionCommandAttributes::decode(b).ok())
                        .unwrap_or_default();
                    child_wf_init_meta.insert(
                        aid,
                        (
                            cmd_attrs.namespace.clone(),
                            cmd_attrs.workflow_id.clone(),
                            cmd_attrs.workflow_type.clone(),
                            cmd_attrs.header.clone(),
                        ),
                    );
                    events.push(make_history_event(
                        init_eid,
                        Some(ts),
                        EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
                        history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                            child_initiated_attrs(
                                cmd_attrs,
                                wft_comp_id,
                                run_links.namespace,
                                &tq,
                            ),
                        ),
                    ));
                } else {
                    child_wf_init_steps.insert(aid, *step);
                }
            }
            FusedStepKind::ChildWorkflowStarted => {
                let (init_id, _, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let st_eid = next_event_id;
                next_event_id += 1;
                child_wf_event_ids.insert(aid, (init_id, st_eid, init_wft_comp_id));
                child_wf_init_steps.remove(&aid);
                if st_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut st_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| ChildWorkflowExecutionStartedEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    st_attrs.namespace_id = event_namespace_id(&st_attrs.namespace, &namespace_id);
                    st_attrs.initiated_event_id = init_id;
                    events.push(make_history_event(
                        st_eid,
                        Some(ts),
                        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                        history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                            st_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowStartFailed => {
                let (init_id, _, init_wft_comp_id) = child_wf_event_ids
                    .get(&aid)
                    .copied()
                    .unwrap_or((1, 0, last_wft_comp_id.max(1)));
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut sf_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            StartChildWorkflowExecutionFailedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    sf_attrs.namespace_id = event_namespace_id(&sf_attrs.namespace, &namespace_id);
                    sf_attrs.initiated_event_id = init_id;
                    sf_attrs.workflow_task_completed_event_id = init_wft_comp_id.max(1);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
                        history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                            sf_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowCompleted => {
                let (init_id, mut st_id, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let synth_start_eid = if st_id == 0 {
                    let eid = next_event_id;
                    next_event_id += 1;
                    st_id = eid;
                    child_wf_event_ids.insert(aid, (init_id, st_id, init_wft_comp_id));
                    Some(eid)
                } else {
                    None
                };
                let close_eid = next_event_id;
                next_event_id += 1;
                if synth_start_eid.is_some_and(|e| e > min_eid) || close_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut c_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| ChildWorkflowExecutionCompletedEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    c_attrs.namespace_id = event_namespace_id(&c_attrs.namespace, &namespace_id);
                    if let Some(synth_eid) = synth_start_eid.filter(|&e| e > min_eid) {
                        let (init_ns, init_wf, init_wt, init_hdr) = resolve_child_init_meta(
                            aid,
                            tail_mode,
                            &mut child_wf_init_meta,
                            &child_wf_init_steps,
                            &mut resolve_cas,
                        );
                        events.push(make_history_event(
                            synth_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                            history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                ChildWorkflowExecutionStartedEventAttributes {
                                    namespace: if !c_attrs.namespace.is_empty() {
                                        c_attrs.namespace.clone()
                                    } else {
                                        init_ns
                                    },
                                    initiated_event_id: init_id,
                                    workflow_execution: c_attrs.workflow_execution.clone().or_else(
                                        || {
                                            (!init_wf.is_empty()).then_some(WorkflowExecution {
                                                workflow_id: init_wf,
                                                run_id: String::new(),
                                            })
                                        },
                                    ),
                                    workflow_type: c_attrs.workflow_type.clone().or(init_wt),
                                    header: init_hdr,
                                    namespace_id: c_attrs.namespace_id.clone(),
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                    if close_eid > min_eid {
                        c_attrs.initiated_event_id = init_id;
                        c_attrs.started_event_id = st_id;
                        events.push(make_history_event(
                            close_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
                            history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(
                                c_attrs,
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowFailed => {
                let (init_id, mut st_id, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let synth_start_eid = if st_id == 0 {
                    let eid = next_event_id;
                    next_event_id += 1;
                    st_id = eid;
                    child_wf_event_ids.insert(aid, (init_id, st_id, init_wft_comp_id));
                    Some(eid)
                } else {
                    None
                };
                let close_eid = next_event_id;
                next_event_id += 1;
                if synth_start_eid.is_some_and(|e| e > min_eid) || close_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut f_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| ChildWorkflowExecutionFailedEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    f_attrs.namespace_id = event_namespace_id(&f_attrs.namespace, &namespace_id);
                    if let Some(synth_eid) = synth_start_eid.filter(|&e| e > min_eid) {
                        let (init_ns, init_wf, init_wt, init_hdr) = resolve_child_init_meta(
                            aid,
                            tail_mode,
                            &mut child_wf_init_meta,
                            &child_wf_init_steps,
                            &mut resolve_cas,
                        );
                        events.push(make_history_event(
                            synth_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                            history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                ChildWorkflowExecutionStartedEventAttributes {
                                    namespace: if !f_attrs.namespace.is_empty() {
                                        f_attrs.namespace.clone()
                                    } else {
                                        init_ns
                                    },
                                    initiated_event_id: init_id,
                                    workflow_execution: f_attrs.workflow_execution.clone().or_else(
                                        || {
                                            (!init_wf.is_empty()).then_some(WorkflowExecution {
                                                workflow_id: init_wf,
                                                run_id: String::new(),
                                            })
                                        },
                                    ),
                                    workflow_type: f_attrs.workflow_type.clone().or(init_wt),
                                    header: init_hdr,
                                    namespace_id: f_attrs.namespace_id.clone(),
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                    if close_eid > min_eid {
                        f_attrs.initiated_event_id = init_id;
                        f_attrs.started_event_id = st_id;
                        events.push(make_history_event(
                            close_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
                            history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(
                                f_attrs,
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowCanceled => {
                let (init_id, mut st_id, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let synth_start_eid = if st_id == 0 {
                    let eid = next_event_id;
                    next_event_id += 1;
                    st_id = eid;
                    child_wf_event_ids.insert(aid, (init_id, st_id, init_wft_comp_id));
                    Some(eid)
                } else {
                    None
                };
                let close_eid = next_event_id;
                next_event_id += 1;
                if synth_start_eid.is_some_and(|e| e > min_eid) || close_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut can_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| ChildWorkflowExecutionCanceledEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    can_attrs.namespace_id =
                        event_namespace_id(&can_attrs.namespace, &namespace_id);
                    if let Some(synth_eid) = synth_start_eid.filter(|&e| e > min_eid) {
                        let (init_ns, init_wf, init_wt, init_hdr) = resolve_child_init_meta(
                            aid,
                            tail_mode,
                            &mut child_wf_init_meta,
                            &child_wf_init_steps,
                            &mut resolve_cas,
                        );
                        events.push(make_history_event(
                            synth_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                            history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                ChildWorkflowExecutionStartedEventAttributes {
                                    namespace: if !can_attrs.namespace.is_empty() {
                                        can_attrs.namespace.clone()
                                    } else {
                                        init_ns
                                    },
                                    initiated_event_id: init_id,
                                    workflow_execution: can_attrs
                                        .workflow_execution
                                        .clone()
                                        .or_else(|| {
                                            (!init_wf.is_empty()).then_some(WorkflowExecution {
                                                workflow_id: init_wf,
                                                run_id: String::new(),
                                            })
                                        }),
                                    workflow_type: can_attrs.workflow_type.clone().or(init_wt),
                                    header: init_hdr,
                                    namespace_id: can_attrs.namespace_id.clone(),
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                    if close_eid > min_eid {
                        can_attrs.initiated_event_id = init_id;
                        can_attrs.started_event_id = st_id;
                        events.push(make_history_event(
                            close_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
                            history_event::Attributes::ChildWorkflowExecutionCanceledEventAttributes(
                                can_attrs,
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowTerminated => {
                let (init_id, mut st_id, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let synth_start_eid = if st_id == 0 {
                    let eid = next_event_id;
                    next_event_id += 1;
                    st_id = eid;
                    child_wf_event_ids.insert(aid, (init_id, st_id, init_wft_comp_id));
                    Some(eid)
                } else {
                    None
                };
                let close_eid = next_event_id;
                next_event_id += 1;
                if synth_start_eid.is_some_and(|e| e > min_eid) || close_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut t_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            ChildWorkflowExecutionTerminatedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    t_attrs.namespace_id = event_namespace_id(&t_attrs.namespace, &namespace_id);
                    if let Some(synth_eid) = synth_start_eid.filter(|&e| e > min_eid) {
                        let (init_ns, init_wf, init_wt, init_hdr) = resolve_child_init_meta(
                            aid,
                            tail_mode,
                            &mut child_wf_init_meta,
                            &child_wf_init_steps,
                            &mut resolve_cas,
                        );
                        events.push(make_history_event(
                            synth_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                            history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                ChildWorkflowExecutionStartedEventAttributes {
                                    namespace: if !t_attrs.namespace.is_empty() {
                                        t_attrs.namespace.clone()
                                    } else {
                                        init_ns
                                    },
                                    initiated_event_id: init_id,
                                    workflow_execution: t_attrs.workflow_execution.clone().or_else(
                                        || {
                                            (!init_wf.is_empty()).then_some(WorkflowExecution {
                                                workflow_id: init_wf,
                                                run_id: String::new(),
                                            })
                                        },
                                    ),
                                    workflow_type: t_attrs.workflow_type.clone().or(init_wt),
                                    header: init_hdr,
                                    namespace_id: t_attrs.namespace_id.clone(),
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                    if close_eid > min_eid {
                        t_attrs.initiated_event_id = init_id;
                        t_attrs.started_event_id = st_id;
                        events.push(make_history_event(
                            close_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
                            history_event::Attributes::ChildWorkflowExecutionTerminatedEventAttributes(
                                t_attrs,
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ChildWorkflowTimedOut => {
                let (init_id, mut st_id, init_wft_comp_id) =
                    child_wf_event_ids.get(&aid).copied().unwrap_or((1, 0, 1));
                let synth_start_eid = if st_id == 0 {
                    let eid = next_event_id;
                    next_event_id += 1;
                    st_id = eid;
                    child_wf_event_ids.insert(aid, (init_id, st_id, init_wft_comp_id));
                    Some(eid)
                } else {
                    None
                };
                let close_eid = next_event_id;
                next_event_id += 1;
                if synth_start_eid.is_some_and(|e| e > min_eid) || close_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut to_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| ChildWorkflowExecutionTimedOutEventAttributes::decode(b).ok())
                        .unwrap_or_default();
                    to_attrs.namespace_id = event_namespace_id(&to_attrs.namespace, &namespace_id);
                    if let Some(synth_eid) = synth_start_eid.filter(|&e| e > min_eid) {
                        let (init_ns, init_wf, init_wt, init_hdr) = resolve_child_init_meta(
                            aid,
                            tail_mode,
                            &mut child_wf_init_meta,
                            &child_wf_init_steps,
                            &mut resolve_cas,
                        );
                        events.push(make_history_event(
                            synth_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
                            history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                                ChildWorkflowExecutionStartedEventAttributes {
                                    namespace: if !to_attrs.namespace.is_empty() {
                                        to_attrs.namespace.clone()
                                    } else {
                                        init_ns
                                    },
                                    initiated_event_id: init_id,
                                    workflow_execution: to_attrs
                                        .workflow_execution
                                        .clone()
                                        .or_else(|| {
                                            (!init_wf.is_empty()).then_some(WorkflowExecution {
                                                workflow_id: init_wf,
                                                run_id: String::new(),
                                            })
                                        }),
                                    workflow_type: to_attrs.workflow_type.clone().or(init_wt),
                                    header: init_hdr,
                                    namespace_id: to_attrs.namespace_id.clone(),
                                    ..Default::default()
                                },
                            ),
                        ));
                    }
                    if close_eid > min_eid {
                        to_attrs.initiated_event_id = init_id;
                        to_attrs.started_event_id = st_id;
                        if to_attrs.retry_state == 0 {
                            to_attrs.retry_state = RETRY_STATE_TIMEOUT;
                        }
                        events.push(make_history_event(
                            close_eid,
                            Some(ts),
                            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
                            history_event::Attributes::ChildWorkflowExecutionTimedOutEventAttributes(
                                to_attrs,
                            ),
                        ));
                    }
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::CancelExternalInitiated => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let init_eid = next_event_id;
                next_event_id += 1;
                cancel_ext_init_ids.insert(aid, (init_eid, wft_comp_id));
                if init_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let cmd_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            RequestCancelExternalWorkflowExecutionCommandAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    let target_execution = WorkflowExecution {
                        workflow_id: cmd_attrs.workflow_id,
                        run_id: cmd_attrs.run_id,
                    };
                    cancel_ext_targets.insert(aid, target_execution.clone());
                    events.push(make_history_event(
                        init_eid,
                        Some(ts),
                        EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
                        history_event::Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
                            RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
                                workflow_task_completed_event_id: wft_comp_id,
                                namespace_id: event_namespace_id(&cmd_attrs.namespace, &namespace_id),
                                namespace: cmd_attrs.namespace,
                                workflow_execution: Some(target_execution),
                                control: cmd_attrs.control,
                                child_workflow_only: cmd_attrs.child_workflow_only,
                                reason: cmd_attrs.reason,
                            },
                        ),
                    ));
                } else {
                    cancel_ext_init_steps.insert(aid, *step);
                }
            }
            FusedStepKind::CancelExternalFailed => {
                let (init_id, _) = cancel_ext_init_ids.get(&aid).copied().unwrap_or((1, 1));
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut fail_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            RequestCancelExternalWorkflowExecutionFailedEventAttributes::decode(b)
                                .ok()
                        })
                        .unwrap_or_default();
                    fail_attrs.initiated_event_id = init_id;
                    // Temporal stopped filling this deprecated field.
                    fail_attrs.workflow_task_completed_event_id = 0;
                    fail_attrs.namespace_id =
                        event_namespace_id(&fail_attrs.namespace, &namespace_id);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
                        history_event::Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(
                            fail_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ExternalWorkflowCancelRequested => {
                let (init_id, _) = cancel_ext_init_ids.get(&aid).copied().unwrap_or((1, 1));
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut ext_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            ExternalWorkflowExecutionCancelRequestedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    ext_attrs.initiated_event_id = init_id;
                    ext_attrs.namespace_id =
                        event_namespace_id(&ext_attrs.namespace, &namespace_id);
                    // The event names the execution as the command did: with no run id when the
                    // workflow asked for whichever run is current.
                    if let Some(target) = resolve_cancel_ext_target(
                        aid,
                        tail_mode,
                        &mut cancel_ext_targets,
                        &cancel_ext_init_steps,
                        &mut resolve_cas,
                    ) {
                        ext_attrs.workflow_execution = Some(target);
                    }
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
                        history_event::Attributes::ExternalWorkflowExecutionCancelRequestedEventAttributes(
                            ext_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::SignalExternalInitiated => {
                let wft_comp_id = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let init_eid = next_event_id;
                next_event_id += 1;
                sig_ext_init_ids.insert(aid, (init_eid, wft_comp_id));
                if init_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let cmd_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            SignalExternalWorkflowExecutionCommandAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    let sig_ext_namespace_id =
                        event_namespace_id(&cmd_attrs.namespace, &namespace_id);
                    events.push(make_history_event(
                        init_eid,
                        Some(ts),
                        EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
                        history_event::Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                            SignalExternalWorkflowExecutionInitiatedEventAttributes {
                                workflow_task_completed_event_id: wft_comp_id,
                                namespace: cmd_attrs.namespace,
                                workflow_execution: cmd_attrs.execution,
                                signal_name: cmd_attrs.signal_name,
                                input: cmd_attrs.input,
                                control: cmd_attrs.control,
                                child_workflow_only: cmd_attrs.child_workflow_only,
                                header: cmd_attrs.header,
                                namespace_id: sig_ext_namespace_id,
                            },
                        ),
                    ));
                }
            }
            FusedStepKind::SignalExternalFailed => {
                let (init_id, _) = sig_ext_init_ids.get(&aid).copied().unwrap_or((1, 1));
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut fail_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            SignalExternalWorkflowExecutionFailedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    fail_attrs.initiated_event_id = init_id;
                    // Temporal stopped filling this deprecated field.
                    fail_attrs.workflow_task_completed_event_id = 0;
                    fail_attrs.namespace_id =
                        event_namespace_id(&fail_attrs.namespace, &namespace_id);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
                        history_event::Attributes::SignalExternalWorkflowExecutionFailedEventAttributes(
                            fail_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::ExternalWorkflowSignaled => {
                let (init_id, _) = sig_ext_init_ids.get(&aid).copied().unwrap_or((1, 1));
                let ev_id = next_event_id;
                next_event_id += 1;
                if ev_id > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut ext_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            ExternalWorkflowExecutionSignaledEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    ext_attrs.initiated_event_id = init_id;
                    ext_attrs.namespace_id =
                        event_namespace_id(&ext_attrs.namespace, &namespace_id);
                    events.push(make_history_event(
                        ev_id,
                        Some(ts),
                        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
                        history_event::Attributes::ExternalWorkflowExecutionSignaledEventAttributes(
                            ext_attrs,
                        ),
                    ));
                }
                if pending_wft_sched_ts.is_none() {
                    pending_wft_sched_ts = Some(ts);
                }
                has_open_wft_trigger = true;
                wft_emitted_for_open_trigger = false;
            }
            FusedStepKind::WorkflowUpdateAccepted => {
                let _ = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let acc_eid = next_event_id;
                next_event_id += 1;
                upd_accepted_ids.insert(aid, acc_eid);
                if acc_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut acc_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            WorkflowExecutionUpdateAcceptedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    // An acceptance that did not echo the request's sequencing id was delivered by
                    // this workflow task, whose scheduling is the event Temporal sequences it after.
                    if acc_attrs.accepted_request_sequencing_event_id <= 0 {
                        acc_attrs.accepted_request_sequencing_event_id = last_wft_sched_id.max(1);
                    }
                    events.push(make_history_event(
                        acc_eid,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
                        history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
                            acc_attrs,
                        ),
                    ));
                }
            }
            FusedStepKind::WorkflowUpdateCompleted => {
                let _ = emit_or_reuse_wft(
                    &mut events,
                    ts,
                    step.wft_started_ms,
                    &mut pending_wft_sched_ts,
                    &mut has_open_wft_trigger,
                    &mut wft_emitted_for_open_trigger,
                    cum_history_bytes,
                );
                let comp_eid = next_event_id;
                next_event_id += 1;
                if comp_eid > min_eid {
                    let raw_bytes = load_step_raw_bytes(
                        step,
                        tail_mode,
                        is_terminal_step,
                        &mut loaded_byte_len,
                        &mut resolve_cas,
                    );
                    let mut comp_attrs = raw_bytes
                        .as_deref()
                        .and_then(|b| {
                            WorkflowExecutionUpdateCompletedEventAttributes::decode(b).ok()
                        })
                        .unwrap_or_default();
                    comp_attrs.accepted_event_id =
                        upd_accepted_ids.get(&aid).copied().unwrap_or(1);
                    events.push(make_history_event(
                        comp_eid,
                        Some(ts),
                        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
                        history_event::Attributes::WorkflowExecutionUpdateCompletedEventAttributes(
                            comp_attrs,
                        ),
                    ));
                }
            }
        }

        if is_command_step && events.len() > events_len_before_step {
            let step_meta_opt = run_links.step_cmd_meta.and_then(|m| {
                m.get(&(chunk.branch_id, step.step_seq))
                    .or_else(|| m.get(&(slot.key.branch_id, step.step_seq)))
                    .or_else(|| m.get(&(0, step.step_seq)))
            });
            if let Some(sm) = step_meta_opt {
                if let Some(cmd_ev) = events[events_len_before_step..].last_mut() {
                    if sm.user_metadata.is_some() {
                        cmd_ev.user_metadata = sm.user_metadata.clone();
                    }
                    if !sm.event_group_markers.is_empty() {
                        cmd_ev.event_group_markers = sm.event_group_markers.clone();
                    }
                }
            }
        }
        let step_payload_bytes =
            loaded_byte_len.unwrap_or_else(|| step_header_byte_len(step, tail_mode, is_terminal_step));
        cum_history_bytes = cum_history_bytes.saturating_add(step_payload_bytes);
        if let Some(sink) = run_links.event_step_seqs {
            sink.borrow_mut().resize(events.len(), step.step_seq);
        }
    };

    // Steps that arrived while a workflow task was started sit in the DAG ahead of that task's
    // own steps. Temporal buffers such events and writes them after the task's events, so the
    // turn that did not see them is emitted first.
    let deferred_spans: HashMap<(u32, u32), (u32, u32)> = turn_notes
        .map(|m| {
            m.iter()
                .filter(|(&(_, first_seq), note)| note.buffered_from < first_seq)
                .map(|(&(bid, first_seq), note)| {
                    ((bid, note.buffered_from), (first_seq, note.end_seq))
                })
                .collect()
        })
        .unwrap_or_default();
    let mut held: Vec<(DagChunkNode, HotStepEntry)> = Vec::new();
    let mut hold_span: Option<(u32, u32)> = None;
    dag.visit_lineage_steps(slot.dag_head_chunk_idx, |chunk, step| {
        if max_visible_lsn.is_some_and(|max_lsn| step.lsn > max_lsn) {
            hid_uncommitted_step = true;
            return;
        }
        // Buffered behind the task that is out right now: not part of history until it ends.
        if slot.workflow_task_leased && step.step_seq >= slot.leased_wft_step_seq {
            return;
        }
        if hold_span.is_some_and(|(_, end_seq)| step.step_seq >= end_seq) {
            for (held_chunk, held_step) in held.drain(..) {
                process(&held_chunk, &held_step, StepPass::FlushedStep);
            }
            hold_span = None;
        }
        process(chunk, step, StepPass::ClosedTasks);
        if hold_span.is_none() && !deferred_spans.is_empty() {
            hold_span = lookup_by_step(
                &deferred_spans,
                chunk.branch_id,
                slot.key.branch_id,
                step.step_seq,
            )
            .copied();
        }
        if hold_span.is_some_and(|(first_seq, _)| step.step_seq < first_seq) {
            held.push((*chunk, *step));
            return;
        }
        process(chunk, step, StepPass::Step);
    });
    for (held_chunk, held_step) in held.drain(..) {
        process(&held_chunk, &held_step, StepPass::FlushedStep);
    }

    // A reset that nothing has followed yet sits at the end of history. While a copied step is
    // still hidden as uncommitted the history is cut short before it, so it is not shown.
    if !hid_uncommitted_step {
        for point in &reset_points[next_reset_point.min(reset_points.len())..] {
            let reset_ts = push_reset_point(
                &mut events,
                &mut next_event_id,
                point,
                wft_scheduled_id.take(),
                min_eid,
            );
            if let Some(reset_ts) = reset_ts {
                last_ts = reset_ts;
                pending_wft_sched_ts = Some(reset_ts);
            }
            has_open_wft_trigger = true;
            sticky_queue = "";
        }
    }

    // A task that failed or timed out with nothing recorded after it is the last thing in
    // history, whatever closed the run or however the read was triggered.
    let tail_seq = if slot.workflow_task_leased {
        slot.leased_wft_step_seq
    } else {
        slot.next_step_seq
    };
    if let Some(queue) = sticky_before_step
        .and_then(|m| lookup_by_step(m, slot.key.branch_id, slot.key.branch_id, tail_seq))
    {
        sticky_queue = queue.as_str();
    }
    if !saw_terminal_step && !hid_uncommitted_step {
        let tail_notes_slice = if !matches!(tail_mode, HistoryTailMode::ReadOnlyQuery) {
            closed_wft_notes
                .filter(|_| emitted_failed_wft_seqs.insert(tail_seq))
                .and_then(|m| lookup_by_step(m, slot.key.branch_id, slot.key.branch_id, tail_seq))
                .map_or(&[][..], Vec::as_slice)
        } else {
            &[]
        };
        while let Some(tr) = pause_transitions
            .get(next_pause_transition)
            .filter(|t| t.step_seq_anchor < tail_seq)
        {
            next_pause_transition += 1;
            push_pause_transition_events(
                &mut events,
                &mut next_event_id,
                tr,
                &mut wft_scheduled_id,
                &mut pending_wft_sched_ts,
                &mut last_ts,
                &mut last_wft_sched_id,
                &tq,
                &mut sticky_queue,
                wft_timeout_ms,
                &mut in_paused_span,
                &mut has_open_wft_trigger,
                &mut wft_emitted_for_open_trigger,
                &mut pending_wft_unrecorded,
                &mut first_wft_not_before_ms,
                min_eid,
            );
        }
        let mut tail_notes_idx = 0usize;
        while let Some(tr) = pause_transitions
            .get(next_pause_transition)
            .filter(|t| t.step_seq_anchor <= tail_seq)
        {
            let emit_up_to = (tr.prior_closed_wfts as usize)
                .min(tail_notes_slice.len())
                .max(tail_notes_idx);
            if tail_notes_idx < emit_up_to {
                for note in &tail_notes_slice[tail_notes_idx..emit_up_to] {
                    let sched_ts = pending_wft_sched_ts.take().unwrap_or(last_ts);
                    let (closed_ts, _) = push_closed_wft_events(
                        &mut events,
                        &mut next_event_id,
                        note,
                        wft_scheduled_id.take(),
                        sched_ts,
                        &scheduled_task_queue(&tq, sticky_queue),
                        wft_timeout_ms,
                        cum_history_bytes,
                        min_eid,
                    );
                    pending_wft_sched_ts = Some(closed_ts);
                    sticky_queue = "";
                }
                has_open_wft_trigger = true;
                tail_notes_idx = emit_up_to;
            }
            next_pause_transition += 1;
            push_pause_transition_events(
                &mut events,
                &mut next_event_id,
                tr,
                &mut wft_scheduled_id,
                &mut pending_wft_sched_ts,
                &mut last_ts,
                &mut last_wft_sched_id,
                &tq,
                &mut sticky_queue,
                wft_timeout_ms,
                &mut in_paused_span,
                &mut has_open_wft_trigger,
                &mut wft_emitted_for_open_trigger,
                &mut pending_wft_unrecorded,
                &mut first_wft_not_before_ms,
                min_eid,
            );
        }
        if tail_notes_idx < tail_notes_slice.len() {
            for note in &tail_notes_slice[tail_notes_idx..] {
                let sched_ts = pending_wft_sched_ts.take().unwrap_or(last_ts);
                let (closed_ts, _) = push_closed_wft_events(
                    &mut events,
                    &mut next_event_id,
                    note,
                    wft_scheduled_id.take(),
                    sched_ts,
                    &scheduled_task_queue(&tq, sticky_queue),
                    wft_timeout_ms,
                    cum_history_bytes,
                    min_eid,
                );
                pending_wft_sched_ts = Some(closed_ts);
                sticky_queue = "";
            }
            has_open_wft_trigger = true;
        }
    }

    let held_back = run_links.first_wft_delayed
        && !slot.workflow_task_leased
        && matches!(tail_mode, HistoryTailMode::ExternalRead);
    let wft_is_pending = !held_back
        && (slot.workflow_task_leased
            || (!in_paused_span && slot.status == ExecutionStatus::WorkflowTurnReady));
    let should_emit_tail_wft = if saw_terminal_step {
        false
    } else if matches!(tail_mode, HistoryTailMode::WorkerPoll) || max_visible_lsn.is_none() {
        wft_is_pending
    } else {
        wft_is_pending && (has_open_wft_trigger || slot.workflow_task_leased)
    };

    if should_emit_tail_wft {
        let sched_ts = pending_wft_sched_ts.unwrap_or(last_ts);
        let start_ts = if slot.leased_wft_started_ms > 0 {
            ProtoTimestamp::from_epoch_millis(slot.leased_wft_started_ms)
        } else {
            last_ts
        };
        let tail_attempt = run_links.pending_wft_attempt.max(1);
        let tail_tq = scheduled_task_queue(&tq, sticky_queue);
        let scheduled_id = |events: &mut Vec<HistoryEvent>, next_event_id: &mut i64| {
            if let Some(id) = wft_scheduled_id {
                return id;
            }
            let id = *next_event_id;
            if id > min_eid {
                let mut sched_ev = wft_scheduled_event(id, sched_ts, &tail_tq, wft_timeout_ms);
                set_wft_scheduled_attempt(&mut sched_ev, tail_attempt);
                events.push(sched_ev);
            }
            *next_event_id += 1;
            id
        };
        match tail_mode {
            HistoryTailMode::WorkerPoll => {
                let wft_sched_id = scheduled_id(&mut events, &mut next_event_id);

                let wft_start_id = next_event_id;
                prev_started_wft_id = current_started_wft_id;
                current_started_wft_id = wft_start_id;
                if wft_start_id > min_eid {
                    let approx_bytes = cum_history_bytes.saturating_add((wft_start_id - 1) * 96);
                    events.push(wft_started_event(
                        wft_start_id,
                        start_ts,
                        wft_sched_id,
                        approx_bytes,
                        run_links.leased_wft_worker,
                    ));
                }
            }
            HistoryTailMode::ExternalRead => {
                let wft_sched_id = scheduled_id(&mut events, &mut next_event_id);
                if slot.workflow_task_leased {
                    let wft_start_id = next_event_id;
                    prev_started_wft_id = current_started_wft_id;
                    current_started_wft_id = wft_start_id;
                    if wft_start_id > min_eid {
                        let approx_bytes =
                            cum_history_bytes.saturating_add((wft_start_id - 1) * 96);
                        events.push(wft_started_event(
                            wft_start_id,
                            start_ts,
                            wft_sched_id,
                            approx_bytes,
                            run_links.leased_wft_worker,
                        ));
                    }
                }
            }
            HistoryTailMode::ReadOnlyQuery | HistoryTailMode::CloseEventOnly => {}
        }
    }
    if let Some(sink) = run_links.event_step_seqs {
        sink.borrow_mut().resize(events.len(), tail_seq);
    }

    (
        History { events },
        prev_started_wft_id,
        current_started_wft_id,
    )
}

/// Append a reset point's events, numbered to follow `events`, and return the time of the reset.
///
/// The events were recorded with the ids they had in the base run. They are renumbered here so
/// the ids stay consecutive whatever the events before them are, and the workflow task ids each
/// one refers to are pointed at the copies just emitted. `pending_scheduled_id` is the
/// `WorkflowTaskScheduled` of the task the reset landed on when the copied history already
/// wrote it (an event recorded before the task started follows it): the marker then starts
/// from that event instead of its own copy.
fn push_reset_point(
    events: &mut Vec<HistoryEvent>,
    next_event_id: &mut i64,
    point: &ResetPoint,
    pending_scheduled_id: Option<i64>,
    min_eid: i64,
) -> Option<ProtoTimestamp> {
    let mut scheduled_id = pending_scheduled_id.unwrap_or(0);
    let mut started_id = 0i64;
    let mut reset_ts = None;
    let already_scheduled = pending_scheduled_id.is_some()
        && point.events.first().is_some_and(|ev| {
            matches!(
                ev.attributes,
                Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(_))
            )
        });
    for recorded in &point.events[usize::from(already_scheduled)..] {
        let ev_id = *next_event_id;
        *next_event_id += 1;
        match recorded.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(_)) => {
                scheduled_id = ev_id;
            }
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(_)) => {
                started_id = ev_id;
            }
            Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(_)) => {
                reset_ts = recorded.event_time;
            }
            _ => {}
        }
        if ev_id > min_eid {
            let mut ev = recorded.clone();
            ev.event_id = ev_id;
            match ev.attributes.as_mut() {
                Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(a)) => {
                    a.scheduled_event_id = scheduled_id;
                }
                Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a)) => {
                    a.scheduled_event_id = scheduled_id;
                    a.started_event_id = started_id;
                }
                Some(history_event::Attributes::WorkflowTaskTimedOutEventAttributes(a)) => {
                    a.scheduled_event_id = scheduled_id;
                    a.started_event_id = started_id;
                }
                _ => {}
            }
            events.push(ev);
        }
    }
    reset_ts
}

/// Fallback terminal `History` synthesizer for legacy pre-CAS-archive `ArchivedTerminalSummary` slots.
/// Closed workflows on current servers archive their complete serialized `History` into `.flux.cas`
/// before hot-slot eviction (`claude 4.5`), so `Replayer` and `GetWorkflowExecutionHistory` receive
/// the full event stream; this helper only serves legacy summaries lacking an archived CAS history blob.
pub fn synthesize_archived_terminal_history<F>(
    arch: &ArchivedTerminalSummary,
    run_id: &str,
    workflow_type_name: &str,
    task_queue_name: &str,
    close_event_only: bool,
    mut resolve_cas: F,
) -> History
where
    F: FnMut(&CasTicket) -> Option<Vec<u8>>,
{
    let start_ts = ProtoTimestamp::from_epoch_millis(arch.started_at_ms);
    let close_ts = ProtoTimestamp::from_epoch_millis(arch.closed_at_ms.max(arch.started_at_ms));
    let wft_start_ts = ProtoTimestamp::from_epoch_millis(if arch.wft_started_ms > 0 {
        arch.wft_started_ms
    } else {
        arch.closed_at_ms.max(arch.started_at_ms)
    });
    let tq = TaskQueue {
        name: task_queue_name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    };
    let raw_bytes: Option<Vec<u8>> = if arch.is_cas_ticket {
        CasTicket::from_bytes(arch.payload_slice()).and_then(|t| resolve_cas(&t))
    } else if arch.inline_len > 0 {
        Some(arch.payload_slice().to_vec())
    } else {
        None
    };

    let status = arch.status();
    let mut events = Vec::with_capacity(if close_event_only { 1 } else { 5 });
    let mut next_id = 1i64;
    let mut wft_comp_id = 0i64;

    if !close_event_only {
        events.push(make_history_event(
            next_id,
            Some(start_ts),
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            history_event::Attributes::WorkflowExecutionStartedEventAttributes(
                WorkflowExecutionStartedEventAttributes {
                    workflow_type: Some(WorkflowType {
                        name: workflow_type_name.to_string(),
                    }),
                    task_queue: Some(tq.clone()),
                    workflow_task_timeout: Some(ProtoDuration::from_millis(10_000)),
                    original_execution_run_id: run_id.to_string(),
                    first_execution_run_id: run_id.to_string(),
                    attempt: 1,
                    ..Default::default()
                },
            ),
        ));
        next_id += 1;

        if !matches!(status, ExecutionStatus::Terminated | ExecutionStatus::TimedOut) {
            let sched_id = next_id;
            events.push(wft_scheduled_event(sched_id, start_ts, &tq, 10_000));
            next_id += 1;
            let st_id = next_id;
            events.push(wft_started_event(st_id, wft_start_ts, sched_id, 128, None));
            next_id += 1;
            wft_comp_id = next_id;
            events.push(wft_completed_event(
                wft_comp_id,
                close_ts,
                sched_id,
                st_id,
                None,
                None,
            ));
            next_id += 1;
        }
    } else if !matches!(status, ExecutionStatus::Terminated | ExecutionStatus::TimedOut) {
        next_id = 5;
        wft_comp_id = 4;
    } else {
        next_id = 2;
    }

    let close_event = match status {
        ExecutionStatus::Failed => {
            let failure_obj = raw_bytes
                .as_deref()
                .and_then(|b| Failure::decode(b).ok())
                .unwrap_or_else(|| {
                    let msg = raw_bytes
                        .as_deref()
                        .map(|b| String::from_utf8_lossy(b).into_owned())
                        .unwrap_or_else(|| "workflow failed".to_string());
                    default_application_failure(msg, "PythonSDK")
                });
            make_history_event(
                next_id,
                Some(close_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
                history_event::Attributes::WorkflowExecutionFailedEventAttributes(
                    WorkflowExecutionFailedEventAttributes {
                        failure: Some(failure_obj),
                        retry_state: RETRY_STATE_NON_RETRYABLE_FAILURE,
                        workflow_task_completed_event_id: wft_comp_id,
                        new_execution_run_id: String::new(),
                    },
                ),
            )
        }
        ExecutionStatus::Canceled => make_history_event(
            next_id,
            Some(close_ts),
            EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
            history_event::Attributes::WorkflowExecutionCanceledEventAttributes(
                WorkflowExecutionCanceledEventAttributes {
                    workflow_task_completed_event_id: wft_comp_id,
                    details: raw_bytes.as_deref().and_then(decode_stored_payloads),
                },
            ),
        ),
        ExecutionStatus::Terminated => {
            let term_attrs = raw_bytes
                .as_deref()
                .and_then(|b| WorkflowExecutionTerminatedEventAttributes::decode(b).ok())
                .unwrap_or_else(|| WorkflowExecutionTerminatedEventAttributes {
                    reason: raw_bytes
                        .as_deref()
                        .map(|b| String::from_utf8_lossy(b).into_owned())
                        .unwrap_or_else(|| "terminated".to_string()),
                    details: None,
                    identity: "flux-server".to_string(),
                });
            make_history_event(
                next_id,
                Some(close_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
                history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(term_attrs),
            )
        }
        ExecutionStatus::TimedOut => {
            let to_attrs = raw_bytes
                .as_deref()
                .and_then(|b| WorkflowExecutionTimedOutEventAttributes::decode(b).ok())
                .unwrap_or(WorkflowExecutionTimedOutEventAttributes {
                    retry_state: RETRY_STATE_TIMEOUT,
                    new_execution_run_id: String::new(),
                });
            make_history_event(
                next_id,
                Some(close_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
                history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(to_attrs),
            )
        }
        ExecutionStatus::ContinuedAsNew => {
            let mut can_attrs = raw_bytes
                .as_deref()
                .and_then(|b| WorkflowExecutionContinuedAsNewEventAttributes::decode(b).ok())
                .unwrap_or_default();
            can_attrs.workflow_task_completed_event_id = wft_comp_id;
            make_history_event(
                next_id,
                Some(close_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
                history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
                    can_attrs,
                ),
            )
        }
        _ => make_history_event(
            next_id,
            Some(close_ts),
            EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
            history_event::Attributes::WorkflowExecutionCompletedEventAttributes(
                WorkflowExecutionCompletedEventAttributes {
                    result: raw_bytes.as_deref().and_then(decode_stored_payloads),
                    workflow_task_completed_event_id: wft_comp_id,
                    ..Default::default()
                },
            ),
        ),
    };
    events.push(close_event);
    History { events }
}

/// Per-step metadata is keyed by the branch that owned the step when it was written; after a
/// fork or a checkpoint that may be the chunk's branch, the run's own, or the trunk.
#[inline]
fn lookup_by_step<V>(
    map: &HashMap<(u32, u32), V>,
    chunk_branch: u32,
    run_branch: u32,
    step_seq: u32,
) -> Option<&V> {
    map.get(&(chunk_branch, step_seq))
        .or_else(|| map.get(&(run_branch, step_seq)))
        .or_else(|| map.get(&(0, step_seq)))
}

#[inline]
fn set_wft_scheduled_attempt(event: &mut HistoryEvent, attempt: i32) {
    if attempt <= 1 {
        return;
    }
    if let Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(attrs)) =
        event.attributes.as_mut()
    {
        attrs.attempt = attempt;
    }
}

/// Which part of a step the synthesizer's per-step pass handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StepPass {
    /// Workflow tasks that ended without completing at the step's position, before it.
    ClosedTasks,
    /// The step itself.
    Step,
    /// A step that was buffered behind a completed task and is flushed after its events:
    /// Temporal writes all of them before it schedules the next task.
    FlushedStep,
}

/// The task queue on a `WorkflowTaskScheduled` (`MutableState.CurrentTaskQueue`).
fn scheduled_task_queue(normal: &TaskQueue, sticky_queue: &str) -> TaskQueue {
    if sticky_queue.is_empty() {
        return normal.clone();
    }
    TaskQueue {
        name: sticky_queue.to_string(),
        kind: TASK_QUEUE_KIND_STICKY,
        normal_name: normal.name.clone(),
    }
}

#[inline]
fn later_timestamp(ts: ProtoTimestamp, not_before_ms: u64) -> ProtoTimestamp {
    let not_before = ProtoTimestamp::from_epoch_millis(not_before_ms);
    if (ts.seconds, ts.nanos) >= (not_before.seconds, not_before.nanos) {
        return ts;
    }
    not_before
}

#[allow(clippy::too_many_arguments)]
fn push_pause_transition_events<'a>(
    events: &mut Vec<HistoryEvent>,
    next_event_id: &mut i64,
    tr: &PauseTransition,
    wft_scheduled_id: &mut Option<i64>,
    pending_wft_sched_ts: &mut Option<ProtoTimestamp>,
    last_ts: &mut ProtoTimestamp,
    last_wft_sched_id: &mut i64,
    tq: &TaskQueue,
    sticky_queue: &mut &'a str,
    wft_timeout_ms: u64,
    in_paused_span: &mut bool,
    has_open_wft_trigger: &mut bool,
    wft_emitted_for_open_trigger: &mut bool,
    pending_wft_unrecorded: &mut bool,
    first_wft_not_before_ms: &mut u64,
    min_eid: i64,
) {
    let sched_ts = pending_wft_sched_ts.take().unwrap_or(*last_ts);
    let tr_ts = if tr.timestamp_ms > 0 {
        let t = later_timestamp(*last_ts, tr.timestamp_ms);
        *last_ts = t;
        t
    } else {
        *last_ts
    };
    if tr.is_pause {
        if tr.failed_unstarted_wft {
            let sched_id = match wft_scheduled_id.take() {
                Some(id) => id,
                None => {
                    let id = *next_event_id;
                    if id > min_eid {
                        events.push(wft_scheduled_event(
                            id,
                            sched_ts,
                            &scheduled_task_queue(tq, sticky_queue),
                            wft_timeout_ms,
                        ));
                    }
                    *next_event_id += 1;
                    id
                }
            };
            *last_wft_sched_id = sched_id;
            let fail_id = *next_event_id;
            *next_event_id += 1;
            if fail_id > min_eid {
                events.push(make_history_event(
                    fail_id,
                    Some(tr_ts),
                    EVENT_TYPE_WORKFLOW_TASK_FAILED,
                    history_event::Attributes::WorkflowTaskFailedEventAttributes(
                        WorkflowTaskFailedEventAttributes {
                            scheduled_event_id: sched_id,
                            started_event_id: 0,
                            cause: WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED,
                            identity: tr.identity.clone(),
                            ..Default::default()
                        },
                    ),
                ));
            }
            *sticky_queue = "";
        }
        let pause_id = *next_event_id;
        *next_event_id += 1;
        if pause_id > min_eid {
            let mut ev = make_history_event(
                pause_id,
                Some(tr_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
                history_event::Attributes::WorkflowExecutionPausedEventAttributes(
                    WorkflowExecutionPausedEventAttributes {
                        identity: tr.identity.clone(),
                        reason: tr.reason.clone(),
                        request_id: tr.request_id.clone(),
                    },
                ),
            );
            ev.worker_may_ignore = true;
            events.push(ev);
        }
        *in_paused_span = true;
        *has_open_wft_trigger = false;
        *pending_wft_unrecorded = false;
    } else {
        let unpause_id = *next_event_id;
        *next_event_id += 1;
        if unpause_id > min_eid {
            let mut ev = make_history_event(
                unpause_id,
                Some(tr_ts),
                EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
                history_event::Attributes::WorkflowExecutionUnpausedEventAttributes(
                    WorkflowExecutionUnpausedEventAttributes {
                        identity: tr.identity.clone(),
                        reason: tr.reason.clone(),
                        request_id: tr.request_id.clone(),
                    },
                ),
            );
            ev.worker_may_ignore = true;
            events.push(ev);
        }
        *in_paused_span = false;
        *has_open_wft_trigger = true;
        *wft_emitted_for_open_trigger = false;
        *pending_wft_unrecorded = false;
        *pending_wft_sched_ts = Some(tr_ts);
        *first_wft_not_before_ms = 0;
    }
}

/// Emit `WorkflowTaskScheduled` (unless it was written when the task was scheduled),
/// `WorkflowTaskStarted` (unless it timed out before starting) and the `WorkflowTaskFailed` /
/// `WorkflowTaskTimedOut` that closed it. Returns the closing time and the id of the task's
/// `WorkflowTaskScheduled`.
#[allow(clippy::too_many_arguments)]
fn push_closed_wft_events(
    events: &mut Vec<HistoryEvent>,
    next_event_id: &mut i64,
    note: &RecordedWftFailure,
    scheduled_id: Option<i64>,
    default_sched_ts: ProtoTimestamp,
    tq: &TaskQueue,
    wft_timeout_ms: u64,
    cum_history_bytes: i64,
    min_eid: i64,
) -> (ProtoTimestamp, i64) {
    let sched_ts = if note.scheduled_at_ms > 0 {
        ProtoTimestamp::from_epoch_millis(note.scheduled_at_ms)
    } else {
        default_sched_ts
    };
    let start_ts = if note.started_at_ms > 0 {
        ProtoTimestamp::from_epoch_millis(note.started_at_ms)
    } else {
        sched_ts
    };
    let closed_ts = if note.failed_at_ms > 0 {
        ProtoTimestamp::from_epoch_millis(note.failed_at_ms)
    } else {
        start_ts
    };
    let sched_id = match scheduled_id {
        Some(id) => id,
        None => {
            let id = *next_event_id;
            if id > min_eid {
                events.push(wft_scheduled_event(id, sched_ts, tq, wft_timeout_ms));
            }
            *next_event_id += 1;
            id
        }
    };

    let never_started = note.timeout_type == TIMEOUT_TYPE_SCHEDULE_TO_START;
    let start_id = if never_started { 0 } else { *next_event_id };
    if !never_started {
        if start_id > min_eid {
            let approx_bytes = cum_history_bytes.saturating_add((start_id - 1) * 96);
            let worker = answering_worker(note);
            events.push(wft_started_event(
                start_id,
                start_ts,
                sched_id,
                approx_bytes,
                worker.as_ref(),
            ));
        }
        *next_event_id += 1;
    }

    let closed_id = *next_event_id;
    *next_event_id += 1;
    if closed_id > min_eid {
        let (event_type, attributes) = if note.timeout_type != 0 {
            (
                EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
                history_event::Attributes::WorkflowTaskTimedOutEventAttributes(
                    WorkflowTaskTimedOutEventAttributes {
                        scheduled_event_id: sched_id,
                        started_event_id: start_id,
                        timeout_type: note.timeout_type,
                    },
                ),
            )
        } else {
            (
                EVENT_TYPE_WORKFLOW_TASK_FAILED,
                history_event::Attributes::WorkflowTaskFailedEventAttributes(
                    WorkflowTaskFailedEventAttributes {
                        scheduled_event_id: sched_id,
                        started_event_id: start_id,
                        cause: note.cause,
                        failure: note.failure.clone(),
                        identity: note.identity.clone(),
                        binary_checksum: note.binary_checksum.clone(),
                        ..Default::default()
                    },
                ),
            )
        };
        events.push(make_history_event(
            closed_id,
            Some(closed_ts),
            event_type,
            attributes,
        ));
    }
    (closed_ts, sched_id)
}

/// The worker that answered or leased a workflow task that ended without completing, shown on
/// its `WorkflowTaskStarted`. A task that timed out (`START_TO_CLOSE`) or that the server closed
/// with the run (`FORCE_CLOSE_COMMAND`) still carries the poller's `worker_version` when known.
fn answering_worker(note: &RecordedWftFailure) -> Option<WftWorkerAttrs> {
    let answered = note.timeout_type == 0
        && note.cause != crate::wft_lifecycle::WFT_FAILED_CAUSE_FORCE_CLOSE_COMMAND;
    if !answered && note.worker_version.is_none() {
        return None;
    }
    Some(WftWorkerAttrs {
        identity: if answered {
            note.identity.clone()
        } else {
            String::new()
        },
        binary_checksum: if answered {
            note.binary_checksum.clone()
        } else {
            String::new()
        },
        worker_version: note.worker_version.clone(),
        ..Default::default()
    })
}

#[inline]
fn wft_scheduled_event(
    event_id: i64,
    ts: ProtoTimestamp,
    tq: &TaskQueue,
    timeout_ms: u64,
) -> HistoryEvent {
    make_history_event(
        event_id,
        Some(ts),
        EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        history_event::Attributes::WorkflowTaskScheduledEventAttributes(
            WorkflowTaskScheduledEventAttributes {
                task_queue: Some(tq.clone()),
                start_to_close_timeout: Some(ProtoDuration::from_millis(timeout_ms.max(100))),
                attempt: 1,
            },
        ),
    )
}

/// The id of the namespace an event names, which is the workflow's own when it names none.
fn event_namespace_id(event_namespace: &str, own_namespace_id: &str) -> String {
    if event_namespace.is_empty() {
        return own_namespace_id.to_string();
    }
    namespace_uuid(event_namespace)
}

/// Details Temporal attaches to `ActivityTaskCanceled` when the activity was cancelled
/// before any worker took it.
fn activity_not_started_details() -> Payloads {
    let mut metadata = HashMap::with_capacity(1);
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    Payloads {
        payloads: vec![Payload {
            metadata,
            data: b"\"ACTIVITY_ID_NOT_STARTED\"".to_vec(),
            ..Default::default()
        }],
    }
}

/// Temporal's `retrypolicy.IsRetryableFailure`.
pub fn is_retryable_failure(failure: &Failure, non_retryable_types: &[String]) -> bool {
    match failure.failure_info {
        Some(failure::FailureInfo::TerminatedFailureInfo(_))
        | Some(failure::FailureInfo::CanceledFailureInfo(_)) => false,
        Some(failure::FailureInfo::TimeoutFailureInfo(ref info)) => {
            info.timeout_type == TIMEOUT_TYPE_START_TO_CLOSE
                || info.timeout_type == TIMEOUT_TYPE_HEARTBEAT
        }
        Some(failure::FailureInfo::ServerFailureInfo(ref info)) => !info.non_retryable,
        Some(failure::FailureInfo::ApplicationFailureInfo(ref info)) => {
            !info.non_retryable && !non_retryable_types.iter().any(|t| t == &info.r#type)
        }
        _ => true,
    }
}

/// The retry state Temporal records when a run closes as failed or timed out
/// (`GetRetryBackoffDuration`): no policy is `RETRY_POLICY_NOT_SET` whatever follows the run,
/// and `retried` says whether the engine started the next attempt.
pub fn workflow_failure_retry_state(
    policy: Option<&RetryPolicy>,
    attempt: i32,
    failure: &Failure,
    retried: bool,
) -> i32 {
    let Some(policy) = policy else {
        return RETRY_STATE_RETRY_POLICY_NOT_SET;
    };
    if !is_retryable_failure(failure, &policy.non_retryable_error_types) {
        return RETRY_STATE_NON_RETRYABLE_FAILURE;
    }
    if policy.maximum_attempts > 0 && attempt.max(1) >= policy.maximum_attempts {
        return RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED;
    }
    if retried {
        return RETRY_STATE_IN_PROGRESS;
    }
    RETRY_STATE_TIMEOUT
}

/// `StartChildWorkflowExecutionInitiated` as Temporal records it: the command with the
/// defaults its validator fills in (`ValidateStartChildExecutionAttributes`).
fn child_initiated_attrs(
    cmd: StartChildWorkflowExecutionCommandAttributes,
    workflow_task_completed_event_id: i64,
    parent_namespace: &str,
    parent_task_queue: &TaskQueue,
) -> StartChildWorkflowExecutionInitiatedEventAttributes {
    let namespace = if cmd.namespace.is_empty() {
        parent_namespace.to_string()
    } else {
        cmd.namespace
    };
    let mut task_queue = cmd.task_queue.unwrap_or_else(|| parent_task_queue.clone());
    if task_queue.name.is_empty() {
        task_queue.name = parent_task_queue.name.clone();
    }
    if task_queue.kind == 0 {
        task_queue.kind = TASK_QUEUE_KIND_NORMAL;
    }
    let run_timeout_ms = effective_run_timeout_ms(
        cmd.workflow_run_timeout.map(|d| d.to_millis()),
        cmd.workflow_execution_timeout.map(|d| d.to_millis()),
    );
    let run_timeout = match cmd.workflow_run_timeout {
        Some(original) if original.to_millis() == run_timeout_ms => original,
        _ => ProtoDuration::from_millis(run_timeout_ms),
    };
    StartChildWorkflowExecutionInitiatedEventAttributes {
        namespace_id: if namespace.is_empty() {
            String::new()
        } else {
            namespace_uuid(&namespace)
        },
        namespace,
        workflow_id: cmd.workflow_id,
        workflow_type: cmd.workflow_type,
        task_queue: Some(task_queue),
        input: cmd.input,
        workflow_execution_timeout: cmd.workflow_execution_timeout,
        workflow_run_timeout: Some(run_timeout),
        workflow_task_timeout: Some(effective_child_task_timeout(
            cmd.workflow_task_timeout,
            run_timeout_ms,
        )),
        parent_close_policy: if cmd.parent_close_policy == 0 {
            PARENT_CLOSE_POLICY_TERMINATE
        } else {
            cmd.parent_close_policy
        },
        control: cmd.control,
        workflow_task_completed_event_id,
        workflow_id_reuse_policy: if cmd.workflow_id_reuse_policy == 0 {
            WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
        } else {
            cmd.workflow_id_reuse_policy
        },
        retry_policy: cmd
            .retry_policy
            .as_ref()
            .map(|p| retry_policy_with_defaults(Some(p))),
        cron_schedule: cmd.cron_schedule,
        header: cmd.header,
        memo: non_empty_memo(cmd.memo),
        search_attributes: non_empty_search_attributes(cmd.search_attributes),
        inherit_build_id: cmd.inherit_build_id,
        priority: cmd.priority,
        ..Default::default()
    }
}

/// The worker recorded for the workflow task that produced step `step_seq`. A record holds
/// from the task it was written for until the next one on the same branch, so a run handled by
/// one worker costs one record however long it is.
pub(crate) fn wft_worker_for(
    workers: &BTreeMap<(u32, u32), WftWorkerAttrs>,
    branch_id: u32,
    step_seq: u32,
) -> Option<&WftWorkerAttrs> {
    workers
        .range((branch_id, 0)..=(branch_id, step_seq))
        .next_back()
        .map(|(_, attrs)| attrs)
}

/// Identity shown for a worker whose task predates the recording of worker identities.
const UNRECORDED_WORKER_IDENTITY: &str = "flux-worker";

fn recorded_identity(identity: Option<&str>) -> String {
    identity
        .filter(|s| !s.is_empty())
        .unwrap_or(UNRECORDED_WORKER_IDENTITY)
        .to_string()
}

#[inline]
fn wft_started_event(
    event_id: i64,
    ts: ProtoTimestamp,
    sched_id: i64,
    history_size_bytes: i64,
    worker: Option<&WftWorkerAttrs>,
) -> HistoryEvent {
    let suggest_can = history_size_bytes >= 16 * 1024 * 1024 || event_id >= 4096;
    make_history_event(
        event_id,
        Some(ts),
        EVENT_TYPE_WORKFLOW_TASK_STARTED,
        history_event::Attributes::WorkflowTaskStartedEventAttributes(
            WorkflowTaskStartedEventAttributes {
                scheduled_event_id: sched_id,
                identity: recorded_identity(worker.map(|w| w.identity.as_str())),
                request_id: format!("wft-req-{event_id}"),
                suggest_continue_as_new: suggest_can,
                history_size_bytes,
                worker_version: worker.and_then(|w| w.worker_version.clone()),
                ..Default::default()
            },
        ),
    )
}

fn activity_started_event(
    event_id: i64,
    ts: ProtoTimestamp,
    sched_id: i64,
    attempt: i32,
    identity: String,
    last_failure: Option<&Failure>,
    worker_version: Option<WorkerVersionStamp>,
) -> HistoryEvent {
    make_history_event(
        event_id,
        Some(ts),
        EVENT_TYPE_ACTIVITY_TASK_STARTED,
        history_event::Attributes::ActivityTaskStartedEventAttributes(
            ActivityTaskStartedEventAttributes {
                scheduled_event_id: sched_id,
                identity,
                request_id: format!("req-{event_id}"),
                attempt,
                last_failure: last_failure.cloned(),
                worker_version,
                ..Default::default()
            },
        ),
    )
}

/// Temporal drops a memo or search-attribute map with no entries from the events it writes
/// (`payload.FilterNilMemo`).
fn non_empty_memo(memo: Option<Memo>) -> Option<Memo> {
    memo.filter(|m| !m.fields.is_empty())
}

fn non_empty_search_attributes(sa: Option<SearchAttributes>) -> Option<SearchAttributes> {
    sa.filter(|s| !s.indexed_fields.is_empty())
}

/// `overrideWorkflowTaskTimeout`: an unset task timeout is the default, and a task may not
/// outlast its run.
fn effective_child_task_timeout(task_timeout: Option<ProtoDuration>, run_timeout_ms: u64) -> ProtoDuration {
    let given_ms = task_timeout.map(|d| d.to_millis()).filter(|&m| m > 0);
    let capped_ms = match (given_ms.unwrap_or(DEFAULT_WORKFLOW_TASK_TIMEOUT_MS), run_timeout_ms) {
        (task_ms, 0) => task_ms,
        (task_ms, run_ms) => task_ms.min(run_ms),
    };
    match (given_ms, task_timeout) {
        (Some(ms), Some(original)) if ms == capped_ms => original,
        _ => ProtoDuration::from_millis(capped_ms),
    }
}

#[inline]
fn wft_completed_event(
    event_id: i64,
    ts: ProtoTimestamp,
    sched_id: i64,
    start_id: i64,
    sdk_metadata: Option<WorkflowTaskCompletedMetadata>,
    worker: Option<&WftWorkerAttrs>,
) -> HistoryEvent {
    make_history_event(
        event_id,
        Some(ts),
        EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        history_event::Attributes::WorkflowTaskCompletedEventAttributes(
            WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: sched_id,
                started_event_id: start_id,
                identity: recorded_identity(worker.map(|w| w.identity.as_str())),
                binary_checksum: worker.map(|w| w.binary_checksum.clone()).unwrap_or_default(),
                worker_version: worker.and_then(|w| w.worker_version.clone()),
                sdk_metadata,
                metering_metadata: worker.and_then(|w| w.metering_metadata),
                worker_deployment_name: worker
                    .map(|w| w.worker_deployment_name.clone())
                    .unwrap_or_default(),
                ..Default::default()
            },
        ),
    )
}

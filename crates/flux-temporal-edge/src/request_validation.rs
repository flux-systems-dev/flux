//! Frontend request admission: the checks Temporal's frontend makes on a client-facing request
//! before it reaches the history service, with Temporal's order, limits and messages
//! (`service/frontend/workflow_handler.go`, `chasm/lib/workflow/validator.go`,
//! `common/rpc/interceptor/namespace_validator.go`).
//!
//! Every RPC passes through [`admit`] before its handler runs, so a rule added here covers
//! every caller. The rule functions are `pub(crate)` so that code validating the same shapes
//! elsewhere (worker commands, schedule actions) applies the same limits.

// Every rule answers with the `Status` the RPC returns; boxing it would only be undone by each
// caller, as in the other handler modules of this crate.
#![allow(clippy::result_large_err)]

use crate::temporal_proto::{
    multi_operation_execution_failure, status_with_temporal_detail, MultiOperationExecutionAborted,
    MultiOperationExecutionFailure, NotFoundFailure, Payload, ProtoAny, ProtoDuration,
    RetryPolicy, WorkflowExecution, WorkflowType,
};
use crate::single_node_auth::AuthScope;
use flux_proto::flux::v1::{ForkWorkflowExecutionRequest, PruneWorkflowBranchesRequest};
use flux_proto::temporal::api::enums::v1::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};
use flux_proto::temporal::api::operatorservice::v1 as op;
use flux_proto::temporal::api::taskqueue::v1::TaskQueue;
use flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo;
use flux_proto::temporal::api::workflowservice::v1 as ws;
use prost::Message as _;
use tonic::Status;

/// Temporal's `limit.maxIDLength` default. Applies to workflow ids, workflow types, task queue
/// names, signal names, request ids, update ids and identities.
pub(crate) const MAX_ID_LENGTH: usize = 1000;

/// Task queue names under this prefix are reserved for the server's own queues.
const RESERVED_TASK_QUEUE_PREFIX: &str = "/_sys/";

// Temporal's default workflow retry settings, applied to unset fields before validation.
const DEFAULT_RETRY_INITIAL_INTERVAL_NANOS: i128 = 1_000_000_000;
const DEFAULT_RETRY_MAXIMUM_INTERVAL_COEFFICIENT: i128 = 100;
const DEFAULT_RETRY_BACKOFF_COEFFICIENT: f64 = 2.0;

const TIMEOUT_FAILURE_TYPE_PREFIX: &str = "TemporalTimeout:";

#[inline]
fn invalid(msg: impl Into<String>) -> Status {
    Status::invalid_argument(msg)
}

// ============================================================================
// Not-found statuses
// ============================================================================

fn not_found(msg: String) -> Status {
    status_with_temporal_detail(
        tonic::Code::NotFound,
        msg,
        "type.googleapis.com/temporal.api.errordetails.v1.NotFoundFailure",
        &NotFoundFailure::default(),
    )
}

/// No run exists for the workflow id.
pub(crate) fn workflow_not_found(workflow_id: &str) -> Status {
    not_found(format!("workflow not found for ID: {workflow_id}"))
}

/// The workflow id exists but the named run does not.
pub(crate) fn workflow_run_not_found(workflow_id: &str, run_id: &str) -> Status {
    not_found(format!(
        "workflow execution not found for workflow ID {workflow_id:?} and run ID {run_id:?}"
    ))
}

/// Either of the two above, by whether the request named a run.
pub(crate) fn workflow_or_run_not_found(workflow_id: &str, run_id: &str) -> Status {
    if run_id.is_empty() {
        return workflow_not_found(workflow_id);
    }
    workflow_run_not_found(workflow_id, run_id)
}

/// A request named the first run of a chain and the workflow's current chain is another one
/// (`consts.ErrWorkflowExecutionNotFound`).
pub(crate) fn workflow_chain_not_found() -> Status {
    not_found("workflow execution not found".to_string())
}

/// The run exists and is closed, and the request needs an open one.
pub(crate) fn workflow_already_completed() -> Status {
    not_found("workflow execution already completed".to_string())
}

/// Why a start was refused because of the run the workflow id already has
/// (`service/history/api/workflow_id_dedup.go`).
pub(crate) enum AlreadyStarted {
    Running,
    RejectDuplicate,
    AllowDuplicateFailedOnly,
}

impl AlreadyStarted {
    pub(crate) fn message(&self, workflow_id: &str, run_id: &str) -> String {
        match self {
            Self::Running => format!(
                "Workflow execution is already running. WorkflowId: {workflow_id}, RunId: {run_id}."
            ),
            Self::RejectDuplicate => format!(
                "Workflow execution already finished. WorkflowId: {workflow_id}, RunId: {run_id}. Workflow Id reuse policy: reject duplicate workflow Id."
            ),
            Self::AllowDuplicateFailedOnly => format!(
                "Workflow execution already finished successfully. WorkflowId: {workflow_id}, RunId: {run_id}. Workflow Id reuse policy: allow duplicate workflow Id if last run failed."
            ),
        }
    }
}

// ============================================================================
// Shared rules
// ============================================================================

/// Why a duration is unusable, in Temporal's words (`timestamp.ValidateAndCapProtoDuration`).
pub(crate) fn duration_defect(d: Option<&ProtoDuration>) -> Option<&'static str> {
    let d = d?;
    if (d.seconds > 0 && d.nanos < 0) || (d.seconds < 0 && d.nanos > 0) {
        return Some("duration has seconds and nanos with different signs");
    }
    if d.seconds < 0 || d.nanos < 0 {
        return Some("negative duration");
    }
    None
}

#[inline]
pub(crate) fn duration_nanos(d: Option<&ProtoDuration>) -> i128 {
    d.map_or(0, |d| d.seconds as i128 * 1_000_000_000 + d.nanos as i128)
}

/// A run id is a UUID on Temporal. Flux also names fork branches `trunk-0` and `branch-<n>`.
pub(crate) fn is_valid_run_id(run_id: &str) -> bool {
    if run_id == "trunk-0" {
        return true;
    }
    if let Some(tail) = run_id.strip_prefix("branch-") {
        return !tail.is_empty() && tail.parse::<u32>().is_ok();
    }
    is_uuid(run_id)
}

/// The forms Go's `uuid.Validate` accepts: canonical, `urn:uuid:` prefixed, braced, and bare hex.
fn is_uuid(s: &str) -> bool {
    let body = match s.len() {
        36 => s,
        45 => match s.get(..9) {
            Some(prefix) if prefix.eq_ignore_ascii_case("urn:uuid:") => &s[9..],
            _ => return false,
        },
        38 => match s.strip_prefix('{').and_then(|rest| rest.strip_suffix('}')) {
            Some(inner) => inner,
            None => return false,
        },
        32 => return s.bytes().all(|b| b.is_ascii_hexdigit()),
        _ => return false,
    };
    body.len() == 36
        && body.bytes().enumerate().all(|(idx, b)| {
            if matches!(idx, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

/// `validateExecution`: the execution is named, has a workflow id, and its run id is well formed.
pub(crate) fn validate_execution(execution: Option<&WorkflowExecution>) -> Result<(), Status> {
    let Some(execution) = execution else {
        return Err(invalid("Execution is not set on request."));
    };
    if execution.workflow_id.is_empty() {
        return Err(invalid("WorkflowId is not set on request."));
    }
    if execution.workflow_id.len() > MAX_ID_LENGTH {
        return Err(invalid(format!(
            "WorkflowId exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
            execution.workflow_id.len()
        )));
    }
    if execution.workflow_id.contains('\0') {
        return Err(invalid("WorkflowId contains invalid control characters."));
    }
    validate_run_id(&execution.run_id)
}

pub(crate) fn validate_run_id(run_id: &str) -> Result<(), Status> {
    if run_id.is_empty() || is_valid_run_id(run_id) {
        return Ok(());
    }
    Err(invalid("Invalid RunId."))
}

/// A workflow id a client asks to start.
pub(crate) fn validate_new_workflow_id(workflow_id: &str) -> Result<(), Status> {
    if workflow_id.is_empty() {
        return Err(invalid("WorkflowId is not set on request."));
    }
    if workflow_id.len() > MAX_ID_LENGTH {
        return Err(invalid(format!(
            "WorkflowId exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
            workflow_id.len()
        )));
    }
    if workflow_id.contains('\0') {
        return Err(invalid("WorkflowId contains invalid control characters."));
    }
    Ok(())
}

fn validate_task_queue_name(name: &str, expect_root_partition: bool) -> Result<(), Status> {
    if name.is_empty() {
        return Err(invalid("taskQueue is not set"));
    }
    if name.len() > MAX_ID_LENGTH {
        return Err(invalid("taskQueue length exceeds limit"));
    }
    if name.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(invalid("taskQueue contains invalid control characters"));
    }
    if expect_root_partition && name.starts_with(RESERVED_TASK_QUEUE_PREFIX) {
        return Err(invalid(format!(
            "task queue name cannot start with reserved prefix {RESERVED_TASK_QUEUE_PREFIX}"
        )));
    }
    Ok(())
}

/// `tqid.NormalizeAndValidate`: a task queue a request names, as a top-level or sticky queue.
/// `expect_root_partition` is false only where Temporal accepts a partition name
/// (`DescribeTaskQueue` in its default mode).
pub(crate) fn validate_task_queue(
    task_queue: Option<&TaskQueue>,
    expect_root_partition: bool,
) -> Result<(), Status> {
    let Some(task_queue) = task_queue else {
        return Err(invalid("taskQueue is not set"));
    };
    if task_queue.name.is_empty() {
        return Err(invalid("missing task queue name"));
    }
    validate_task_queue_name(&task_queue.name, expect_root_partition)?;
    let is_sticky = task_queue.kind
        == flux_proto::temporal::api::enums::v1::TaskQueueKind::Sticky as i32;
    if is_sticky && !task_queue.normal_name.is_empty() {
        validate_task_queue_name(&task_queue.normal_name, false)?;
    }
    Ok(())
}

/// `retrypolicy.EnsureDefaults` followed by `retrypolicy.Validate`.
pub(crate) fn validate_retry_policy(policy: Option<&RetryPolicy>) -> Result<(), Status> {
    let Some(policy) = policy else {
        return Ok(());
    };
    if policy.maximum_attempts == 1 {
        // One attempt disables retries, so the rest of the policy is never used.
        return Ok(());
    }
    if let Some(defect) = duration_defect(policy.initial_interval.as_ref()) {
        return Err(invalid(format!(
            "invalid InitialInterval set on retry policy: {defect}"
        )));
    }
    let backoff = if policy.backoff_coefficient == 0.0 {
        DEFAULT_RETRY_BACKOFF_COEFFICIENT
    } else {
        policy.backoff_coefficient
    };
    if backoff < 1.0 {
        return Err(invalid(
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ));
    }
    if let Some(defect) = duration_defect(policy.maximum_interval.as_ref()) {
        return Err(invalid(format!(
            "invalid MaximumInterval set on retry policy: {defect}"
        )));
    }
    let initial = match duration_nanos(policy.initial_interval.as_ref()) {
        0 => DEFAULT_RETRY_INITIAL_INTERVAL_NANOS,
        given => given,
    };
    let maximum = match duration_nanos(policy.maximum_interval.as_ref()) {
        0 => DEFAULT_RETRY_MAXIMUM_INTERVAL_COEFFICIENT * initial,
        given => given,
    };
    if maximum < initial {
        return Err(invalid(
            "MaximumInterval cannot be less than InitialInterval on retry policy.",
        ));
    }
    if policy.maximum_attempts < 0 {
        return Err(invalid(
            "MaximumAttempts cannot be negative on retry policy.",
        ));
    }
    for error_type in &policy.non_retryable_error_types {
        let Some(timeout_type) = error_type.strip_prefix(TIMEOUT_FAILURE_TYPE_PREFIX) else {
            continue;
        };
        if !is_known_timeout_type(timeout_type) {
            return Err(invalid(format!(
                "Invalid timeout type value: {timeout_type}."
            )));
        }
    }
    Ok(())
}

fn is_known_timeout_type(name: &str) -> bool {
    use flux_proto::temporal::api::enums::v1::TimeoutType;
    // Temporal accepts both spellings: the short one and the proto enum name.
    matches!(
        name,
        "StartToClose" | "ScheduleToStart" | "ScheduleToClose" | "Heartbeat"
    ) || TimeoutType::from_str_name(name).is_some_and(|t| t != TimeoutType::Unspecified)
}

/// `ValidateWorkflowTimeouts`: execution, run and task timeout, in that order.
pub(crate) fn validate_workflow_timeouts(
    execution: Option<&ProtoDuration>,
    run: Option<&ProtoDuration>,
    task: Option<&ProtoDuration>,
) -> Result<(), Status> {
    for (duration, name) in [
        (execution, "WorkflowExecutionTimeoutSeconds"),
        (run, "WorkflowRunTimeoutSeconds"),
        (task, "WorkflowTaskTimeoutSeconds"),
    ] {
        if let Some(defect) = duration_defect(duration) {
            return Err(invalid(format!(
                "An invalid {name} is set on request. cause: {defect}"
            )));
        }
    }
    Ok(())
}

/// `ValidateWorkflowStartDelay`: a cron workflow cannot also be delayed.
pub(crate) fn validate_start_delay(
    cron_schedule: &str,
    start_delay: Option<&ProtoDuration>,
) -> Result<(), Status> {
    if !cron_schedule.is_empty() && start_delay.is_some() {
        return Err(invalid(
            "CronSchedule and WorkflowStartDelay may not be used together.",
        ));
    }
    if let Some(defect) = duration_defect(start_delay) {
        return Err(invalid(format!(
            "An invalid WorkflowStartDelaySeconds is set on request. cause: {defect}"
        )));
    }
    Ok(())
}

/// `backoff.ValidateSchedule`: the workflow's cron string parses.
pub(crate) fn validate_cron_schedule(cron_schedule: &str) -> Result<(), Status> {
    if cron_schedule.is_empty() {
        return Ok(());
    }
    let spec = crate::schedules::CronSpec::parse(cron_schedule)
        .map_err(|_| invalid("invalid CronSchedule."))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    if spec.next_after_ms(now_ms).is_none() {
        return Err(invalid(
            "invalid CronSchedule, no time can be found to satisfy the schedule",
        ));
    }
    Ok(())
}

/// `ValidateWorkflowIDReusePolicy`, on the policies as the client sent them.
pub(crate) fn validate_id_policies(reuse_policy: i32, conflict_policy: i32) -> Result<(), Status> {
    let terminate_if_running = reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning as i32;
    if conflict_policy != WorkflowIdConflictPolicy::Unspecified as i32 && terminate_if_running {
        return Err(invalid(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
        ));
    }
    if conflict_policy == WorkflowIdConflictPolicy::TerminateExisting as i32
        && reuse_policy == WorkflowIdReusePolicy::RejectDuplicate as i32
    {
        return Err(invalid(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING",
        ));
    }
    Ok(())
}

// ============================================================================
// Starting a workflow: one description of the request, validated per entry point
// ============================================================================

/// What every way of starting a workflow has in common. `StartWorkflowExecution`,
/// `SignalWithStartWorkflowExecution`, the start half of `ExecuteMultiOperation` and a schedule's
/// action all reduce to this, so one set of rules decides what may start.
pub(crate) struct NewWorkflow<'a> {
    pub workflow_id: &'a str,
    pub workflow_type: Option<&'a WorkflowType>,
    pub task_queue: Option<&'a TaskQueue>,
    pub request_id: &'a str,
    pub cron_schedule: &'a str,
    pub start_delay: Option<&'a ProtoDuration>,
    pub execution_timeout: Option<&'a ProtoDuration>,
    pub run_timeout: Option<&'a ProtoDuration>,
    pub task_timeout: Option<&'a ProtoDuration>,
    pub retry_policy: Option<&'a RetryPolicy>,
    pub id_reuse_policy: i32,
    pub id_conflict_policy: i32,
}

impl<'a> From<&'a ws::StartWorkflowExecutionRequest> for NewWorkflow<'a> {
    fn from(r: &'a ws::StartWorkflowExecutionRequest) -> Self {
        Self {
            workflow_id: &r.workflow_id,
            workflow_type: r.workflow_type.as_ref(),
            task_queue: r.task_queue.as_ref(),
            request_id: &r.request_id,
            cron_schedule: &r.cron_schedule,
            start_delay: r.workflow_start_delay.as_ref(),
            execution_timeout: r.workflow_execution_timeout.as_ref(),
            run_timeout: r.workflow_run_timeout.as_ref(),
            task_timeout: r.workflow_task_timeout.as_ref(),
            retry_policy: r.retry_policy.as_ref(),
            id_reuse_policy: r.workflow_id_reuse_policy,
            id_conflict_policy: r.workflow_id_conflict_policy,
        }
    }
}

impl<'a> From<&'a ws::SignalWithStartWorkflowExecutionRequest> for NewWorkflow<'a> {
    fn from(r: &'a ws::SignalWithStartWorkflowExecutionRequest) -> Self {
        Self {
            workflow_id: &r.workflow_id,
            workflow_type: r.workflow_type.as_ref(),
            task_queue: r.task_queue.as_ref(),
            request_id: &r.request_id,
            cron_schedule: &r.cron_schedule,
            start_delay: r.workflow_start_delay.as_ref(),
            execution_timeout: r.workflow_execution_timeout.as_ref(),
            run_timeout: r.workflow_run_timeout.as_ref(),
            task_timeout: r.workflow_task_timeout.as_ref(),
            retry_policy: r.retry_policy.as_ref(),
            id_reuse_policy: r.workflow_id_reuse_policy,
            id_conflict_policy: r.workflow_id_conflict_policy,
        }
    }
}

impl<'a> From<&'a NewWorkflowExecutionInfo> for NewWorkflow<'a> {
    fn from(r: &'a NewWorkflowExecutionInfo) -> Self {
        Self {
            workflow_id: &r.workflow_id,
            workflow_type: r.workflow_type.as_ref(),
            task_queue: r.task_queue.as_ref(),
            request_id: "",
            cron_schedule: &r.cron_schedule,
            start_delay: None,
            execution_timeout: r.workflow_execution_timeout.as_ref(),
            run_timeout: r.workflow_run_timeout.as_ref(),
            task_timeout: r.workflow_task_timeout.as_ref(),
            retry_policy: r.retry_policy.as_ref(),
            id_reuse_policy: r.workflow_id_reuse_policy,
            id_conflict_policy: WorkflowIdConflictPolicy::Unspecified as i32,
        }
    }
}

impl NewWorkflow<'_> {
    fn workflow_type_name(&self) -> &str {
        self.workflow_type.map_or("", |t| t.name.as_str())
    }

    /// `prepareStartWorkflowRequest`: `StartWorkflowExecution` and the start half of
    /// `ExecuteMultiOperation`.
    pub(crate) fn validate_for_start(&self) -> Result<(), Status> {
        validate_new_workflow_id(self.workflow_id)?;
        validate_retry_policy(self.retry_policy)?;
        validate_start_delay(self.cron_schedule, self.start_delay)?;
        validate_cron_schedule(self.cron_schedule)?;
        if self.workflow_type_name().is_empty() {
            return Err(invalid("WorkflowType is not set on request."));
        }
        if self.workflow_type_name().len() > MAX_ID_LENGTH {
            return Err(invalid("WorkflowType length exceeds limit."));
        }
        validate_task_queue(self.task_queue, true)?;
        validate_workflow_timeouts(self.execution_timeout, self.run_timeout, self.task_timeout)?;
        if self.request_id.len() > MAX_ID_LENGTH {
            return Err(invalid("RequestId length exceeds limit."));
        }
        // Temporal first rewrites a lone TERMINATE_IF_RUNNING into the conflict policy that
        // replaced it, so only the pair the client actually sent can be contradictory.
        validate_id_policies(self.id_reuse_policy, self.id_conflict_policy)
    }

    /// `ValidateSignalWithStartRequest`.
    pub(crate) fn validate_for_signal_with_start(&self, signal_name: &str) -> Result<(), Status> {
        validate_cron_schedule(self.cron_schedule)?;
        validate_new_workflow_id(self.workflow_id)?;
        if signal_name.is_empty() {
            return Err(invalid("signal not set"));
        }
        if signal_name.len() > MAX_ID_LENGTH {
            return Err(invalid(format!(
                "signal name exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
                signal_name.len()
            )));
        }
        if self.workflow_type_name().is_empty() {
            return Err(invalid("workflow type not set"));
        }
        if self.workflow_type_name().len() > MAX_ID_LENGTH {
            return Err(invalid(format!(
                "workflow type name exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
                self.workflow_type_name().len()
            )));
        }
        validate_task_queue(self.task_queue, true)?;
        if self.request_id.len() > MAX_ID_LENGTH {
            return Err(invalid(format!(
                "Request ID exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
                self.request_id.len()
            )));
        }
        validate_workflow_timeouts(self.execution_timeout, self.run_timeout, self.task_timeout)?;
        validate_retry_policy(self.retry_policy)?;
        validate_start_delay(self.cron_schedule, self.start_delay)?;
        validate_id_policies(self.id_reuse_policy, self.id_conflict_policy)?;
        if self.id_conflict_policy == WorkflowIdConflictPolicy::Fail as i32 {
            return Err(invalid(
                "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
            ));
        }
        Ok(())
    }

    /// `validateStartWorkflowArgsForSchedule`: the workflow a schedule starts.
    pub(crate) fn validate_for_schedule_action(&self) -> Result<(), Status> {
        // The scheduler appends a timestamp to the id of every run it starts.
        const APPENDED_TIMESTAMP_LEN: usize = "-2009-11-10T23:00:00Z".len();
        if self.workflow_id.is_empty() {
            return Err(invalid("WorkflowId is not set on request."));
        }
        let started_id_len = self.workflow_id.len() + APPENDED_TIMESTAMP_LEN;
        if started_id_len > MAX_ID_LENGTH {
            return Err(invalid(format!(
                "WorkflowId exceeds maximum allowed length ({started_id_len}/{MAX_ID_LENGTH})"
            )));
        }
        if self.workflow_type_name().is_empty() {
            return Err(invalid("WorkflowType is not set on request."));
        }
        if self.workflow_type_name().len() > MAX_ID_LENGTH {
            return Err(invalid("WorkflowType length exceeds limit."));
        }
        validate_task_queue(self.task_queue, true)?;
        validate_workflow_timeouts(self.execution_timeout, self.run_timeout, self.task_timeout)?;
        if !self.cron_schedule.is_empty() {
            return Err(invalid("Scheduled workflow must not contain CronSchedule"));
        }
        if self.id_reuse_policy != WorkflowIdReusePolicy::Unspecified as i32
            && self.id_reuse_policy != WorkflowIdReusePolicy::AllowDuplicate as i32
        {
            return Err(invalid(
                "Scheduled workflow must not contain WorkflowIDReusePolicy",
            ));
        }
        Ok(())
    }
}

/// `prepareUpdateWorkflowRequest`.
pub(crate) fn validate_update_request(
    r: &ws::UpdateWorkflowExecutionRequest,
) -> Result<(), Status> {
    validate_execution(r.workflow_execution.as_ref())?;
    let Some(meta) = r.request.as_ref().and_then(|rq| rq.meta.as_ref()) else {
        return Err(invalid("Update meta is not set on request."));
    };
    if meta.update_id.len() > MAX_ID_LENGTH {
        return Err(invalid("UpdateId length exceeds limit."));
    }
    let Some(input) = r.request.as_ref().and_then(|rq| rq.input.as_ref()) else {
        return Err(invalid("Update input is not set on request."));
    };
    if input.name.is_empty() {
        return Err(invalid("Update name is not set on request."));
    }
    Ok(())
}

// ============================================================================
// ExecuteMultiOperation (update-with-start)
// ============================================================================

const MULTI_OP_NOT_START_AND_UPDATE: &str = "Operations have to be exactly [Start, Update].";

fn multi_op_aborted() -> multi_operation_execution_failure::OperationStatus {
    multi_operation_execution_failure::OperationStatus {
        code: tonic::Code::Aborted as i32,
        message: "Operation was aborted.".to_string(),
        details: vec![ProtoAny {
            type_url: "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
                .to_string(),
            value: MultiOperationExecutionAborted {}.encode_to_vec(),
        }],
    }
}

/// The status Temporal returns when an operation of an update-with-start is refused: the first
/// refusal's code, and one status per operation, the others marked aborted.
fn multi_op_failure(per_operation: [Option<Status>; 2]) -> Status {
    let code = per_operation
        .iter()
        .flatten()
        .map(Status::code)
        .next()
        .unwrap_or(tonic::Code::Aborted);
    let statuses = per_operation
        .into_iter()
        .map(|refusal| match refusal {
            Some(st) => multi_operation_execution_failure::OperationStatus {
                code: st.code() as i32,
                message: st.message().to_string(),
                details: Vec::new(),
            },
            None => multi_op_aborted(),
        })
        .collect();
    status_with_temporal_detail(
        code,
        "Update-with-Start could not be executed.",
        "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure",
        &MultiOperationExecutionFailure { statuses },
    )
}

fn validate_multi_op_start(
    namespace: &str,
    start: &ws::StartWorkflowExecutionRequest,
) -> Result<(), Status> {
    if !start.namespace.is_empty() && start.namespace != namespace {
        return Err(invalid(
            "Operation namespace did not match request's namespace.",
        ));
    }
    NewWorkflow::from(start).validate_for_start()?;
    crate::proto_compat_gate::check_start_workflow_request(start)?;
    if !start.cron_schedule.is_empty() {
        return Err(invalid("CronSchedule is not allowed."));
    }
    if start.request_eager_execution {
        return Err(invalid("RequestEagerExecution is not supported."));
    }
    if duration_nanos(start.workflow_start_delay.as_ref()) > 0 {
        return Err(invalid("WorkflowStartDelay is not supported."));
    }
    Ok(())
}

fn validate_multi_op_update(
    namespace: &str,
    update: &ws::UpdateWorkflowExecutionRequest,
) -> Result<(), Status> {
    if !update.namespace.is_empty() && update.namespace != namespace {
        return Err(invalid(
            "Operation namespace did not match request's namespace.",
        ));
    }
    validate_update_request(update)?;
    crate::proto_compat_gate::check_update_request(update)?;
    if !update.first_execution_run_id.is_empty() {
        return Err(invalid("FirstExecutionRunId is not allowed."));
    }
    if update
        .workflow_execution
        .as_ref()
        .is_some_and(|e| !e.run_id.is_empty())
    {
        return Err(invalid("RunId is not allowed."));
    }
    Ok(())
}

/// `ExecuteMultiOperation` and `convertToHistoryMultiOperationRequest`.
pub(crate) fn validate_multi_operation(
    r: &ws::ExecuteMultiOperationRequest,
) -> Result<(), Status> {
    use ws::execute_multi_operation_request::operation::Operation;
    let [first, second] = r.operations.as_slice() else {
        return Err(invalid(MULTI_OP_NOT_START_AND_UPDATE));
    };
    let Some(Operation::StartWorkflow(start)) = first.operation.as_ref() else {
        return Err(invalid(MULTI_OP_NOT_START_AND_UPDATE));
    };
    let Some(Operation::UpdateWorkflow(update)) = second.operation.as_ref() else {
        return Err(invalid(MULTI_OP_NOT_START_AND_UPDATE));
    };
    let start_refusal = validate_multi_op_start(&r.namespace, start).err();
    let mut update_refusal = validate_multi_op_update(&r.namespace, update).err();
    let update_workflow_id = update
        .workflow_execution
        .as_ref()
        .map_or("", |e| e.workflow_id.as_str());
    if start_refusal.is_none() && update_refusal.is_none() && update_workflow_id != start.workflow_id
    {
        update_refusal = Some(invalid(
            "WorkflowId is not consistent with previous operation(s).",
        ));
    }
    if start_refusal.is_none() && update_refusal.is_none() {
        return Ok(());
    }
    Err(multi_op_failure([start_refusal, update_refusal]))
}

// ============================================================================
// Admission
// ============================================================================

/// Where a request names its namespace, which decides what an absent one means.
pub(crate) enum NamespaceRule<'a> {
    /// The request has no namespace, or the RPC is Flux's own and keeps its own rule.
    Unchecked,
    /// The request must name its namespace.
    Required(&'a str),
    /// The namespace travels in the task token; the request's own may be empty.
    FromTaskToken(&'a [u8]),
    /// `DescribeNamespace`: a name or an id.
    NameOrId { name: &'a str, id: &'a str },
    /// `OperatorService` requests that take a namespace.
    OperatorRequired(&'a str),
}

/// A client-facing request and the checks Temporal's frontend makes on it.
pub(crate) trait FrontendRequest {
    fn namespace_rule(&self) -> NamespaceRule<'_>;

    /// The handler's own checks, in Temporal's order. Runs once the namespace is known to be
    /// named and permitted.
    fn validate(&self) -> Result<(), Status> {
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct StrictNamespaceGate {
    pub registered: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

impl StrictNamespaceGate {
    #[inline]
    pub fn check(&self, raw_namespace: &str) -> Result<(), Status> {
        let norm = raw_namespace.trim();
        if norm.is_empty() || norm == "default" {
            return Ok(());
        }
        let exists = self
            .registered
            .lock()
            .map(|g| g.contains(norm))
            .unwrap_or(true);
        if exists {
            Ok(())
        } else {
            Err(status_with_detail(
                tonic::Code::NotFound,
                format!("Namespace {norm} is not found."),
                "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure",
                &flux_proto::temporal::api::errordetails::v1::NamespaceNotFoundFailure {
                    namespace: norm.to_string(),
                },
            ))
        }
    }
}

fn status_with_detail<M: prost::Message>(
    code: tonic::Code,
    msg: String,
    type_url: &str,
    detail_msg: &M,
) -> Status {
    use prost::Message as _;
    #[derive(Clone, PartialEq, prost::Message)]
    struct RawRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    let rpc_st = RawRpcStatus {
        code: code as i32,
        message: msg.clone(),
        details: vec![prost_types::Any {
            type_url: type_url.to_string(),
            value: detail_msg.encode_to_vec(),
        }],
    };
    Status::with_details(code, msg, rpc_st.encode_to_vec().into())
}

/// Decides whether a request may reach its handler. An absent namespace is the caller's mistake
/// and is reported as one; a namespace the caller's key is not scoped to is refused next, before
/// anything else about the request is examined.
pub(crate) fn admit_with_strict_ns<R: FrontendRequest>(
    req: &R,
    scope: Option<&AuthScope>,
    strict_ns: Option<&StrictNamespaceGate>,
) -> Result<(), Status> {
    match req.namespace_rule() {
        NamespaceRule::Unchecked => {}
        NamespaceRule::Required(namespace) => {
            if namespace.is_empty() {
                return Err(invalid("Namespace is empty."));
            }
            check_named_namespace(namespace, scope)?;
            if let Some(gate) = strict_ns {
                gate.check(namespace)?;
            }
        }
        NamespaceRule::OperatorRequired(namespace) => {
            if namespace.is_empty() {
                return Err(invalid("Namespace is not set on request."));
            }
            check_named_namespace(namespace, scope)?;
            if let Some(gate) = strict_ns {
                gate.check(namespace)?;
            }
        }
        NamespaceRule::FromTaskToken(task_token) => {
            if task_token.is_empty() {
                return Err(invalid("Task token not set on request."));
            }
        }
        NamespaceRule::NameOrId { name, id } => {
            if name.is_empty() && id.is_empty() {
                return Err(invalid("Namespace not set on request."));
            }
            if !name.is_empty() && !id.is_empty() {
                return Err(invalid(
                    "GetNamespace operation failed. Both ID and Name specified in request.",
                ));
            }
            if !name.is_empty() {
                check_named_namespace(name, scope)?;
                if let Some(gate) = strict_ns {
                    gate.check(name)?;
                }
            } else if id.len() > MAX_ID_LENGTH {
                return Err(invalid("ID length exceeds limit."));
            }
        }
    }
    req.validate()
}

fn check_named_namespace(namespace: &str, scope: Option<&AuthScope>) -> Result<(), Status> {
    if namespace.len() > MAX_ID_LENGTH {
        return Err(invalid("Namespace length exceeds limit."));
    }
    if namespace.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(invalid("Invalid namespace name."));
    }
    match scope {
        Some(scope) => scope.check_namespace(namespace),
        None => Ok(()),
    }
}

macro_rules! unchecked_namespace {
    ($($t:ty),* $(,)?) => {$(
        impl FrontendRequest for $t {
            fn namespace_rule(&self) -> NamespaceRule<'_> {
                NamespaceRule::Unchecked
            }
        }
    )*};
}

macro_rules! namespace_only {
    ($($t:ty),* $(,)?) => {$(
        impl FrontendRequest for $t {
            fn namespace_rule(&self) -> NamespaceRule<'_> {
                NamespaceRule::Required(&self.namespace)
            }
        }
    )*};
}

macro_rules! task_token_request {
    ($($t:ty => $check:expr),* $(,)?) => {$(
        impl FrontendRequest for $t {
            fn namespace_rule(&self) -> NamespaceRule<'_> {
                NamespaceRule::FromTaskToken(&self.task_token)
            }
            fn validate(&self) -> Result<(), Status> {
                let check: fn(&$t) -> Result<(), Status> = $check;
                check(self)
            }
        }
    )*};
}

/// A request in a namespace whose remaining checks are the given function.
macro_rules! namespaced {
    ($t:ty, $check:expr) => {
        impl FrontendRequest for $t {
            fn namespace_rule(&self) -> NamespaceRule<'_> {
                NamespaceRule::Required(&self.namespace)
            }
            fn validate(&self) -> Result<(), Status> {
                let check: fn(&$t) -> Result<(), Status> = $check;
                check(self)
            }
        }
    };
}

unchecked_namespace!(
    // Internal cluster RPCs, authenticated by the forward secret.
    Payload,
    ws::GetSystemInfoRequest,
    ws::GetClusterInfoRequest,
    ws::GetSearchAttributesRequest,
    ws::ListNamespacesRequest,
    ws::RegisterNamespaceRequest,
    op::ListClustersRequest,
    // Flux's own RPCs, which Temporal has no rule for.
    ForkWorkflowExecutionRequest,
    PruneWorkflowBranchesRequest,
);

task_token_request!(
    ws::RespondWorkflowTaskCompletedRequest => crate::proto_compat_gate::check_respond_wft_completed_request,
    ws::RespondWorkflowTaskFailedRequest => crate::proto_compat_gate::check_respond_wft_failed_request,
    ws::RespondActivityTaskCompletedRequest => crate::proto_compat_gate::check_respond_activity_completed_request,
    ws::RespondActivityTaskFailedRequest => crate::proto_compat_gate::check_respond_activity_failed_request,
    ws::RespondActivityTaskCanceledRequest => crate::proto_compat_gate::check_respond_activity_canceled_request,
    ws::RecordActivityTaskHeartbeatRequest => crate::proto_compat_gate::check_record_activity_heartbeat_request,
    ws::RespondQueryTaskCompletedRequest => |_| Ok(()),
);

namespace_only!(
    ws::CountWorkflowExecutionsRequest,
    ws::ListWorkflowExecutionsRequest,
    ws::ScanWorkflowExecutionsRequest,
    ws::ListArchivedWorkflowExecutionsRequest,
    ws::ListOpenWorkflowExecutionsRequest,
    ws::ListClosedWorkflowExecutionsRequest,
    ws::DescribeWorkerRequest,
    ws::GetWorkerBuildIdCompatibilityRequest,
    ws::GetWorkerVersioningRulesRequest,
    ws::ListWorkerDeploymentsRequest,
    ws::ListBatchOperationsRequest,
    ws::StartBatchOperationRequest,
    ws::StartActivityExecutionRequest,
    ws::DescribeActivityExecutionRequest,
    ws::PollActivityExecutionRequest,
    ws::ListActivityExecutionsRequest,
    ws::CountActivityExecutionsRequest,
    ws::RequestCancelActivityExecutionRequest,
    ws::TerminateActivityExecutionRequest,
    ws::DeleteActivityExecutionRequest,
    ws::PauseActivityExecutionRequest,
    ws::UnpauseActivityExecutionRequest,
    ws::ResetActivityExecutionRequest,
    ws::UpdateActivityExecutionOptionsRequest,
);

impl FrontendRequest for ws::DescribeNamespaceRequest {
    fn namespace_rule(&self) -> NamespaceRule<'_> {
        NamespaceRule::NameOrId {
            name: &self.namespace,
            id: &self.id,
        }
    }
}

impl FrontendRequest for op::ListSearchAttributesRequest {
    fn namespace_rule(&self) -> NamespaceRule<'_> {
        NamespaceRule::OperatorRequired(&self.namespace)
    }
}

namespaced!(ws::StartWorkflowExecutionRequest, |r| {
    NewWorkflow::from(r).validate_for_start()?;
    crate::proto_compat_gate::check_start_workflow_request(r)
});

namespaced!(ws::SignalWithStartWorkflowExecutionRequest, |r| {
    NewWorkflow::from(r).validate_for_signal_with_start(&r.signal_name)?;
    crate::proto_compat_gate::check_signal_with_start_request(r)
});

namespaced!(ws::ExecuteMultiOperationRequest, |r| {
    validate_multi_operation(r)?;
    crate::proto_compat_gate::check_multi_operation_request(r)
});

fn validate_poll(identity: &str, task_queue: Option<&TaskQueue>) -> Result<(), Status> {
    if identity.len() > MAX_ID_LENGTH {
        return Err(invalid("Identity length exceeds limit."));
    }
    validate_task_queue(task_queue, true)
}

namespaced!(ws::PollWorkflowTaskQueueRequest, |r| {
    validate_poll(&r.identity, r.task_queue.as_ref())?;
    crate::proto_compat_gate::check_poll_wft_request(r)
});

namespaced!(ws::PollActivityTaskQueueRequest, |r| {
    validate_poll(&r.identity, r.task_queue.as_ref())?;
    crate::proto_compat_gate::check_poll_activity_request(r)
});

namespaced!(ws::GetWorkflowExecutionHistoryRequest, |r| {
    validate_execution(r.execution.as_ref())
});

namespaced!(ws::GetWorkflowExecutionHistoryReverseRequest, |r| {
    validate_execution(r.execution.as_ref())
});

namespaced!(ws::DescribeWorkflowExecutionRequest, |r| {
    validate_execution(r.execution.as_ref())
});

namespaced!(ws::ResetStickyTaskQueueRequest, |r| {
    validate_execution(r.execution.as_ref())
});

namespaced!(ws::DeleteWorkflowExecutionRequest, |r| {
    validate_execution(r.workflow_execution.as_ref())
});

namespaced!(ws::TerminateWorkflowExecutionRequest, |r| {
    validate_execution(r.workflow_execution.as_ref())?;
    crate::proto_compat_gate::check_terminate_workflow_request(r)
});

namespaced!(ws::RequestCancelWorkflowExecutionRequest, |r| {
    validate_execution(r.workflow_execution.as_ref())?;
    crate::proto_compat_gate::check_request_cancel_workflow_request(r)
});

namespaced!(ws::SignalWorkflowExecutionRequest, |r| {
    validate_execution(r.workflow_execution.as_ref())?;
    if r.signal_name.is_empty() {
        return Err(invalid("SignalName is not set on request."));
    }
    if r.signal_name.len() > MAX_ID_LENGTH {
        return Err(invalid("SignalName length exceeds limit."));
    }
    if r.request_id.len() > MAX_ID_LENGTH {
        return Err(invalid("RequestId length exceeds limit."));
    }
    crate::proto_compat_gate::check_signal_request(r)
});

namespaced!(ws::QueryWorkflowRequest, |r| {
    validate_execution(r.execution.as_ref())?;
    let Some(query) = r.query.as_ref() else {
        return Err(invalid("WorkflowQuery is not set on request."));
    };
    if query.query_type.is_empty() {
        return Err(invalid("QueryType is not set on request."));
    }
    crate::proto_compat_gate::check_query_workflow_request(r)
});

namespaced!(ws::ResetWorkflowExecutionRequest, |r| {
    if r.request_id.is_empty() {
        return Err(invalid("RequestId is not set on request."));
    }
    if r.request_id.len() > MAX_ID_LENGTH {
        return Err(invalid("RequestId length exceeds limit."));
    }
    validate_execution(r.workflow_execution.as_ref())?;
    crate::proto_compat_gate::check_reset_workflow_request(r)
});

namespaced!(ws::UpdateWorkflowExecutionRequest, |r| {
    validate_update_request(r)?;
    crate::proto_compat_gate::check_update_request(r)
});

namespaced!(ws::PollWorkflowExecutionUpdateRequest, |r| {
    if r.update_ref.is_none() {
        return Err(invalid("UpdateRef is not set on request."));
    }
    Ok(())
});

namespaced!(ws::UpdateWorkflowExecutionOptionsRequest, |r| {
    let workflow_id = r
        .workflow_execution
        .as_ref()
        .map_or("", |e| e.workflow_id.as_str());
    if workflow_id.is_empty() {
        return Err(invalid("WorkflowId is not set on request."));
    }
    if r.update_mask.is_none() {
        return Err(invalid("UpdateMask is required"));
    }
    if r.workflow_execution_options.is_none() {
        return Err(invalid("WorkflowExecutionOptions is required"));
    }
    Ok(())
});

// The API marks `api_mode` deprecated, and it still decides which names Temporal accepts.
#[allow(deprecated)]
fn validate_describe_task_queue(r: &ws::DescribeTaskQueueRequest) -> Result<(), Status> {
    use flux_proto::temporal::api::enums::v1::DescribeTaskQueueMode;
    let expect_root_partition = r.api_mode != DescribeTaskQueueMode::Unspecified as i32;
    validate_task_queue(r.task_queue.as_ref(), expect_root_partition)
}

namespaced!(ws::DescribeTaskQueueRequest, validate_describe_task_queue);

namespaced!(ws::ListTaskQueuePartitionsRequest, |r| {
    validate_task_queue(r.task_queue.as_ref(), true)
});

/// The activity RPCs that address an activity of a workflow by id or type.
fn validate_workflow_activity_target(
    execution: Option<&WorkflowExecution>,
    names_activity: bool,
) -> Result<(), Status> {
    if execution.is_none_or(|e| e.workflow_id.is_empty()) {
        return Err(invalid("WorkflowId is not set on request."));
    }
    if !names_activity {
        return Err(invalid(
            "Either Activity.Id or Activity.Type should be set on request.",
        ));
    }
    Ok(())
}

namespaced!(ws::PauseActivityRequest, |r| {
    validate_workflow_activity_target(r.execution.as_ref(), r.activity.is_some())
});

namespaced!(ws::UnpauseActivityRequest, |r| {
    validate_workflow_activity_target(r.execution.as_ref(), r.activity.is_some())
});

namespaced!(ws::ResetActivityRequest, |r| {
    validate_workflow_activity_target(r.execution.as_ref(), r.activity.is_some())
});

namespaced!(ws::UpdateActivityOptionsRequest, |r| {
    validate_workflow_activity_target(r.execution.as_ref(), r.activity.is_some())
});

/// The `...ById` activity RPCs. An empty workflow id names a standalone activity.
fn validate_activity_by_id(activity_id: &str, identity: &str) -> Result<(), Status> {
    if activity_id.is_empty() {
        return Err(invalid("ActivityId is not set on request."));
    }
    if identity.len() > MAX_ID_LENGTH {
        return Err(invalid("Identity length exceeds limit."));
    }
    Ok(())
}

namespaced!(ws::RespondActivityTaskCompletedByIdRequest, |r| {
    validate_activity_by_id(&r.activity_id, &r.identity)
});

namespaced!(ws::RespondActivityTaskFailedByIdRequest, |r| {
    validate_activity_by_id(&r.activity_id, &r.identity)
});

namespaced!(ws::RespondActivityTaskCanceledByIdRequest, |r| {
    validate_activity_by_id(&r.activity_id, &r.identity)
});

namespaced!(ws::RecordActivityTaskHeartbeatByIdRequest, |r| {
    validate_activity_by_id(&r.activity_id, "")
});

namespaced!(ws::DescribeBatchOperationRequest, |r| {
    if r.job_id.is_empty() {
        return Err(invalid("JobId is not set on request."));
    }
    Ok(())
});

namespaced!(ws::StopBatchOperationRequest, |r| {
    if r.job_id.is_empty() {
        return Err(invalid("JobId is not set on request."));
    }
    if r.reason.is_empty() {
        return Err(invalid("Reason is not set on request."));
    }
    Ok(())
});

// Temporal reports a schedule with no id through its scheduler workflow ("Can't load workflow
// execution.  WorkflowId not set."). The code is the same here; the text names the field the
// caller left out.
fn validate_schedule_id(schedule_id: &str) -> Result<(), Status> {
    if schedule_id.is_empty() {
        return Err(invalid("ScheduleId is not set on request."));
    }
    if schedule_id.len() > MAX_ID_LENGTH {
        return Err(invalid("ScheduleId length exceeds limit."));
    }
    if schedule_id.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(invalid("ScheduleId contains invalid control characters."));
    }
    Ok(())
}

namespaced!(ws::DescribeScheduleRequest, |r| {
    validate_schedule_id(&r.schedule_id)
});

namespaced!(ws::DeleteScheduleRequest, |r| {
    validate_schedule_id(&r.schedule_id)
});

namespaced!(ws::ListScheduleMatchingTimesRequest, |r| {
    validate_schedule_id(&r.schedule_id)
});

/// The workflow a schedule's action starts, checked by the rules every start goes through.
fn validate_schedule_action(
    schedule: Option<&flux_proto::temporal::api::schedule::v1::Schedule>,
) -> Result<(), Status> {
    use flux_proto::temporal::api::schedule::v1::schedule_action::Action;
    let action = schedule
        .and_then(|s| s.action.as_ref())
        .and_then(|a| a.action.as_ref());
    match action {
        Some(Action::StartWorkflow(start)) => {
            NewWorkflow::from(start).validate_for_schedule_action()?;
            crate::proto_compat_gate::check_new_workflow_execution_info(start)
        }
        None => Ok(()),
    }
}

namespaced!(ws::CreateScheduleRequest, |r| {
    validate_schedule_action(r.schedule.as_ref())
});

namespaced!(ws::UpdateScheduleRequest, |r| {
    if r.request_id.len() > MAX_ID_LENGTH {
        return Err(invalid("RequestId length exceeds limit."));
    }
    validate_schedule_action(r.schedule.as_ref())?;
    validate_schedule_id(&r.schedule_id)
});

namespaced!(ws::ListSchedulesRequest, |r| {
    crate::edge::visibility_filter::validate_schedule_query(&r.query)
});

namespaced!(ws::CountSchedulesRequest, |r| {
    crate::edge::visibility_filter::validate_schedule_query(&r.query)
});

namespaced!(ws::PatchScheduleRequest, |r| {
    if r.patch.is_none() {
        return Err(invalid("Patch is not set on request."));
    }
    if r.request_id.len() > MAX_ID_LENGTH {
        return Err(invalid("RequestId length exceeds limit."));
    }
    validate_schedule_id(&r.schedule_id)
});

namespaced!(ws::DescribeWorkerDeploymentRequest, |r| {
    if r.deployment_name.is_empty() {
        return Err(invalid("WorkerDeploymentName cannot be empty"));
    }
    Ok(())
});

namespaced!(
    ws::RecordWorkerHeartbeatRequest,
    crate::proto_compat_gate::check_record_worker_heartbeat_request
);

namespaced!(
    ws::ShutdownWorkerRequest,
    crate::proto_compat_gate::check_shutdown_worker_request
);

namespaced!(ws::ListWorkersRequest, |r| {
    crate::worker_registry::validate_worker_query(&r.query)
});

namespaced!(ws::CountWorkersRequest, |r| {
    crate::worker_registry::validate_worker_query(&r.query)
});

const MAX_PAUSE_REASON_LENGTH: usize = 1000;
const MAX_PAUSE_REQUEST_ID_LENGTH: usize = 256;

fn validate_workflow_pause_fields(
    workflow_id: &str,
    run_id: &str,
    identity: &str,
    reason: &str,
    request_id: &str,
) -> Result<(), Status> {
    if workflow_id.is_empty() {
        return Err(invalid(
            "Can't load workflow execution.  WorkflowId not set.",
        ));
    }
    if workflow_id.len() > MAX_ID_LENGTH {
        return Err(invalid("WorkflowId length exceeds limit."));
    }
    validate_run_id(run_id)?;
    if identity.len() > MAX_ID_LENGTH {
        return Err(invalid("Identity length exceeds limit."));
    }
    if reason.len() > MAX_PAUSE_REASON_LENGTH {
        return Err(invalid("Reason length exceeds limit."));
    }
    if request_id.len() > MAX_PAUSE_REQUEST_ID_LENGTH {
        return Err(invalid("RequestId length exceeds limit."));
    }
    Ok(())
}

namespaced!(ws::PauseWorkflowExecutionRequest, |r| {
    validate_workflow_pause_fields(
        &r.workflow_id,
        &r.run_id,
        &r.identity,
        &r.reason,
        &r.request_id,
    )?;
    crate::proto_compat_gate::check_pause_workflow_request(r)
});

namespaced!(ws::UnpauseWorkflowExecutionRequest, |r| {
    validate_workflow_pause_fields(
        &r.workflow_id,
        &r.run_id,
        &r.identity,
        &r.reason,
        &r.request_id,
    )?;
    crate::proto_compat_gate::check_unpause_workflow_request(r)
});

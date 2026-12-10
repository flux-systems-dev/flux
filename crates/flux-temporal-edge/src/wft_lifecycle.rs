//! Workflow task lifecycle rules shared by the poll / respond handlers: how a task that ends
//! without completing is recorded, which attempt the next one is, and what a worker's answer
//! may contain. The rules follow Temporal's history service
//! (`service/history/workflow/workflow_task_state_machine.go`,
//! `service/history/api/respondworkflowtaskcompleted`, `service/history/api/command_attr_validator.go`).

#![allow(deprecated)]
// A refused command is answered with the RPC's own `Status`, once per request.
#![allow(clippy::result_large_err)]

use crate::history_synth::{
    PauseTransition, RecordedWftFailure, StickyChangeAt, WftRetry, WftTurnNote,
};
use crate::request_validation::{self as rules, duration_defect, MAX_ID_LENGTH};
use crate::temporal_proto::*;
use prost::Message;
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub(crate) const META_TAG_WFT_TURN_NOTE: u8 = 35;
pub(crate) const META_TAG_WFT_CLOSED: u8 = 36;
pub(crate) const META_TAG_STICKY_CHANGE: u8 = 37;
pub(crate) const META_TAG_WORKFLOW_PAUSE: u8 = 63;

pub(crate) const WFT_FAILED_CAUSE_UNHANDLED_COMMAND: i32 = 1;
pub(crate) const WFT_FAILED_CAUSE_FORCE_CLOSE_COMMAND: i32 = 17;
const CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES: i32 = 2;
const CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES: i32 = 3;
const CAUSE_BAD_START_TIMER_ATTRIBUTES: i32 = 4;
const CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES: i32 = 5;
const CAUSE_BAD_RECORD_MARKER_ATTRIBUTES: i32 = 6;
const CAUSE_BAD_COMPLETE_WORKFLOW_EXECUTION_ATTRIBUTES: i32 = 7;
const CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES: i32 = 8;
const CAUSE_BAD_CANCEL_WORKFLOW_EXECUTION_ATTRIBUTES: i32 = 9;
const CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_ATTRIBUTES: i32 = 10;
const CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES: i32 = 11;
const CAUSE_START_TIMER_DUPLICATE_ID: i32 = 12;
const CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES: i32 = 15;
const CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES: i32 = 16;
const CAUSE_SCHEDULE_ACTIVITY_DUPLICATE_ID: i32 = 22;
const CAUSE_BAD_SEARCH_ATTRIBUTES: i32 = 23;
const CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES: i32 = 25;
const CAUSE_PENDING_CHILD_WORKFLOWS_LIMIT_EXCEEDED: i32 = 26;
const CAUSE_PENDING_ACTIVITIES_LIMIT_EXCEEDED: i32 = 27;
const CAUSE_PENDING_SIGNALS_LIMIT_EXCEEDED: i32 = 28;
const CAUSE_PENDING_REQUEST_CANCEL_LIMIT_EXCEEDED: i32 = 29;
const CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE: i32 = 30;

/// Temporal's `limit.numPendingChildExecutions.error`, `limit.numPendingSignals.error` and
/// `limit.numPendingCancelRequests.error` defaults.
pub(crate) const MAX_PENDING_CHILDREN_SIGNALS_CANCELS: usize = 2000;
/// A recorded failure is replicated in one metadata frame; a worker's stack trace must not
/// make that frame unbounded.
const MAX_RECORDED_FAILURE_BYTES: usize = 64 * 1024;

/// How Temporal prints a `WorkflowTaskFailedCause` in the error it returns to the worker.
pub(crate) fn wft_failed_cause_name(cause: i32) -> String {
    let name = match cause {
        1 => "UnhandledCommand",
        2 => "BadScheduleActivityAttributes",
        3 => "BadRequestCancelActivityAttributes",
        4 => "BadStartTimerAttributes",
        5 => "BadCancelTimerAttributes",
        6 => "BadRecordMarkerAttributes",
        7 => "BadCompleteWorkflowExecutionAttributes",
        8 => "BadFailWorkflowExecutionAttributes",
        9 => "BadCancelWorkflowExecutionAttributes",
        10 => "BadRequestCancelExternalWorkflowExecutionAttributes",
        11 => "BadContinueAsNewAttributes",
        12 => "StartTimerDuplicateId",
        15 => "BadSignalWorkflowExecutionAttributes",
        16 => "BadStartChildExecutionAttributes",
        22 => "ScheduleActivityDuplicateId",
        23 => "BadSearchAttributes",
        25 => "BadModifyWorkflowPropertiesAttributes",
        26 => "PendingChildWorkflowsLimitExceeded",
        27 => "PendingActivitiesLimitExceeded",
        28 => "PendingSignalsLimitExceeded",
        29 => "PendingRequestCancelLimitExceeded",
        30 => "BadUpdateWorkflowExecutionMessage",
        other => return other.to_string(),
    };
    name.to_string()
}

/// What an update gets when the worker completes the task it was delivered with and does not
/// answer it (`service/history/workflow/update/errors_failures.go`, `unprocessedUpdateFailure`).
pub(crate) fn unprocessed_update_failure() -> Failure {
    Failure {
        message: "Workflow Update is rejected because it wasn't processed by worker. Probably, Workflow Update is not supported by the worker.".to_string(),
        source: "Server".to_string(),
        failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: "UnprocessedUpdate".to_string(),
                non_retryable: true,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// A worker's answer that Temporal refuses by failing the workflow task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WftServerFailure {
    pub cause: i32,
    /// Empty for `UnhandledCommand`, which Temporal reports by its cause alone.
    pub detail: String,
}

impl WftServerFailure {
    fn new(cause: i32, detail: impl Into<String>) -> Self {
        Self {
            cause,
            detail: detail.into(),
        }
    }

    /// The text returned to the worker and stored as the failure message of `WorkflowTaskFailed`.
    pub(crate) fn message(&self) -> String {
        let cause = wft_failed_cause_name(self.cause);
        if self.detail.is_empty() {
            return cause;
        }
        format!("{cause}: {}", self.detail)
    }

    pub(crate) fn recorded_failure(&self) -> Failure {
        Failure {
            message: self.message(),
            failure_info: Some(failure::FailureInfo::ServerFailureInfo(ServerFailureInfo {
                non_retryable: false,
            })),
            ..Default::default()
        }
    }
}

/// Why a batch of commands is not applied.
#[derive(Debug)]
pub(crate) enum CommandRejection {
    /// Returned as is. The task stays started and nothing is recorded, as on Temporal, where
    /// these checks run before the task is touched.
    Raw(Status),
    /// The workflow task is failed with this cause.
    FailTask(WftServerFailure),
}

fn fail(cause: i32, detail: impl Into<String>) -> CommandRejection {
    CommandRejection::FailTask(WftServerFailure::new(cause, detail))
}

fn command_type_name(command_type: i32) -> String {
    let name = match command_type {
        COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK => "ScheduleActivityTask",
        COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK => "RequestCancelActivityTask",
        COMMAND_TYPE_START_TIMER => "StartTimer",
        COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION => "CompleteWorkflowExecution",
        COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION => "FailWorkflowExecution",
        COMMAND_TYPE_CANCEL_TIMER => "CancelTimer",
        COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION => "CancelWorkflowExecution",
        COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION => {
            "RequestCancelExternalWorkflowExecution"
        }
        COMMAND_TYPE_RECORD_MARKER => "RecordMarker",
        COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION => "ContinueAsNewWorkflowExecution",
        COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION => "StartChildWorkflowExecution",
        COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION => "SignalExternalWorkflowExecution",
        COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES => "UpsertWorkflowSearchAttributes",
        COMMAND_TYPE_PROTOCOL_MESSAGE => "ProtocolMessage",
        COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES => "ModifyWorkflowProperties",
        COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION => "ScheduleNexusOperation",
        COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION => "RequestCancelNexusOperation",
        0 => "Unspecified",
        other => return other.to_string(),
    };
    name.to_string()
}

fn is_close_command(command_type: i32) -> bool {
    matches!(
        command_type,
        COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
            | COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION
            | COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION
            | COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION
    )
}

/// Temporal's `ValidateCommandSequence`: nothing may follow the command that closes the run.
pub(crate) fn validate_command_sequence(commands: &[Command]) -> Result<(), Status> {
    let mut close_command: Option<i32> = None;
    for command in commands {
        if let Some(close) = close_command {
            let all: Vec<String> = commands
                .iter()
                .map(|c| command_type_name(c.command_type))
                .collect();
            return Err(Status::invalid_argument(format!(
                "invalid command sequence: [{}], command {} must be the last command.",
                all.join(", "),
                command_type_name(close)
            )));
        }
        match command.command_type {
            COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK
            | COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK
            | COMMAND_TYPE_START_TIMER
            | COMMAND_TYPE_CANCEL_TIMER
            | COMMAND_TYPE_RECORD_MARKER
            | COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION
            | COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION
            | COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION
            | COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES
            | COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES
            | COMMAND_TYPE_PROTOCOL_MESSAGE
            | COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION
            | COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION => {}
            close if is_close_command(close) => close_command = Some(close),
            unknown => {
                return Err(Status::invalid_argument(format!(
                    "unknown command type: {}",
                    command_type_name(unknown)
                )));
            }
        }
    }
    Ok(())
}

/// What the validator needs to know about the run the commands belong to.
pub(crate) struct CommandValidationCtx<'a> {
    /// The run's namespace: commands may not address another one.
    pub namespace: &'a str,
    pub workflow_type: &'a str,
    pub workflow_task_queue: &'a str,
    /// Ids of activities that are scheduled and not yet closed.
    pub pending_activity_ids: HashSet<String>,
    /// Ids of timers that are started and neither fired nor cancelled.
    pub pending_timer_ids: HashSet<String>,
    pub max_pending_activities: usize,
    /// `scheduled_event_id`s a `RequestCancelActivityTask` may name, mapped to `Some(activity_id)`
    /// when the activity has not started (or is not currently leased) so cancelling it closes it
    /// at once and frees `activity_id`, or `None` when a worker currently holds it. `None` outer
    /// `Option` when the batch has no `RequestCancelActivityTask` command.
    pub cancelable_activities: Option<HashMap<i64, Option<String>>>,
    /// Event id the next event-producing command in this batch will receive (`started_event_id + 2`
    /// at the start of the batch, after `WorkflowTaskCompleted`).
    pub next_command_event_id: i64,
    /// Events were recorded after this task started, so its worker has not seen them.
    pub has_unseen_events: bool,
    /// Updates were admitted while this task was leased (`sequencing_event_id == 0`), so its
    /// worker has not seen them; blocks terminal close (`Complete`/`Fail`/`Cancel`), not CAN.
    pub has_unsent_admitted_updates: bool,
    /// Ids of the protocol messages sent with the commands.
    pub message_ids: HashSet<&'a str>,
    /// Subset of `message_ids` whose `ProtocolMessage` writes a history event (`UpdateAcceptance`
    /// or `UpdateResponse`, as opposed to `UpdateRejection`).
    pub event_producing_message_ids: HashSet<&'a str>,
    /// Child workflows initiated and not yet closed, external signals and external cancel
    /// requests not yet resolved.
    pub pending_children: usize,
    pub pending_signals: usize,
    pub pending_cancels: usize,
}

impl CommandValidationCtx<'_> {
    fn alloc_command_event_id(&mut self) -> Option<i64> {
        (self.next_command_event_id > 0).then(|| {
            let id = self.next_command_event_id;
            self.next_command_event_id += 1;
            id
        })
    }
}

/// Check every command the way Temporal's command handler does, in order, stopping at the
/// first one it would refuse. Nothing is applied here.
pub(crate) fn validate_commands(
    commands: &[Command],
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    validate_command_sequence(commands).map_err(CommandRejection::Raw)?;
    for command in commands {
        validate_command(command, ctx)?;
    }
    Ok(())
}

fn validate_command(
    command: &Command,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    match command.command_type {
        COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK => {
            return validate_schedule_activity(command.schedule_activity_task_attrs(), ctx);
        }
        COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK => {
            validate_request_cancel_activity(command.request_cancel_activity_task_attrs(), ctx)?;
        }
        COMMAND_TYPE_START_TIMER => validate_start_timer(command.start_timer_attrs(), ctx)?,
        COMMAND_TYPE_CANCEL_TIMER => validate_cancel_timer(command.cancel_timer_attrs(), ctx)?,
        COMMAND_TYPE_RECORD_MARKER => validate_record_marker(command.record_marker_attrs())?,
        COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION => {
            refuse_close_with_unseen_events_or_updates(ctx)?;
            if command.complete_workflow_execution_attrs().is_none() {
                return Err(fail(
                    CAUSE_BAD_COMPLETE_WORKFLOW_EXECUTION_ATTRIBUTES,
                    "CompleteWorkflowExecutionCommandAttributes is not set on CompleteWorkflowExecutionCommand.",
                ));
            }
        }
        COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION => {
            refuse_close_with_unseen_events_or_updates(ctx)?;
            let Some(attrs) = command.fail_workflow_execution_attrs() else {
                return Err(fail(
                    CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES,
                    "FailWorkflowExecutionCommandAttributes is not set on FailWorkflowExecutionCommand.",
                ));
            };
            if attrs.failure.is_none() {
                return Err(fail(
                    CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES,
                    "Failure is not set on FailWorkflowExecutionCommand.",
                ));
            }
        }
        COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION => {
            refuse_close_with_unseen_events_or_updates(ctx)?;
            if command.cancel_workflow_execution_attrs().is_none() {
                return Err(fail(
                    CAUSE_BAD_CANCEL_WORKFLOW_EXECUTION_ATTRIBUTES,
                    "CancelWorkflowExecutionCommandAttributes is not set on CancelWorkflowExecutionCommand.",
                ));
            }
        }
        COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION => {
            refuse_close_with_unseen_events(ctx)?;
            validate_continue_as_new(command.continue_as_new_workflow_execution_attrs(), ctx)?;
        }
        COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION => {
            validate_start_child(command.start_child_workflow_execution_attrs(), ctx)?;
        }
        COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION => {
            validate_signal_external(command.signal_external_workflow_execution_attrs(), ctx)?;
        }
        COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION => validate_request_cancel_external(
            command.request_cancel_external_workflow_execution_attrs(),
            ctx,
        )?,
        COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES => {
            validate_upsert_search_attributes(command.upsert_workflow_search_attributes_attrs())?;
        }
        COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES => {
            validate_modify_properties(command.modify_workflow_properties_attrs())?;
        }
        COMMAND_TYPE_PROTOCOL_MESSAGE => {
            return validate_protocol_message(command.protocol_message_attrs(), ctx);
        }
        // Nexus commands are refused by the caller: this server does not implement Nexus.
        _ => {}
    }
    let _ = ctx.alloc_command_event_id();
    Ok(())
}

/// A command that closes the run is refused while events the worker has not seen are waiting:
/// it would otherwise discard, for example, a signal that was accepted.
fn refuse_close_with_unseen_events(ctx: &CommandValidationCtx<'_>) -> Result<(), CommandRejection> {
    if !ctx.has_unseen_events {
        return Ok(());
    }
    Err(fail(WFT_FAILED_CAUSE_UNHANDLED_COMMAND, ""))
}

/// Terminal close commands (`Complete`, `Fail`, `Cancel`) are also refused when updates were
/// admitted while this workflow task was leased (`mutableState.HasBufferedEvents() || updateRegistry.HasOutgoing(...)`).
/// `ContinueAsNew` is exempt so admitted updates carry over to the new run.
fn refuse_close_with_unseen_events_or_updates(
    ctx: &CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    if !ctx.has_unseen_events && !ctx.has_unsent_admitted_updates {
        return Ok(());
    }
    Err(fail(WFT_FAILED_CAUSE_UNHANDLED_COMMAND, ""))
}

/// Temporal's `validateCrossNamespaceCall` with `system.enableCrossNamespaceCommands` at its
/// default (off): a command may only address the run's own namespace (an empty one means it).
fn refuse_cross_namespace(
    target: &str,
    ctx: &CommandValidationCtx<'_>,
    cause: i32,
) -> Result<(), CommandRejection> {
    if target.is_empty() || target == ctx.namespace {
        return Ok(());
    }
    Err(fail(cause, "cross namespace commands are not allowed"))
}

/// Temporal's `workflowSizeChecker.checkCountConstraint`, checked after a command's attributes
/// and counting the commands of the same batch before it.
fn take_pending_slot(
    pending: &mut usize,
    cause: i32,
    what: &str,
) -> Result<(), CommandRejection> {
    if *pending >= MAX_PENDING_CHILDREN_SIGNALS_CANCELS {
        return Err(fail(
            cause,
            format!(
                "the number of {what}, {}, has reached the per-workflow limit of {MAX_PENDING_CHILDREN_SIGNALS_CANCELS}",
                *pending
            ),
        ));
    }
    *pending += 1;
    Ok(())
}

/// A command validator words its own error around the message of the rule a client request
/// is checked with, so both follow one rule set.
fn rule_message(status: Status) -> String {
    status.message().to_string()
}

/// `retrypolicy.EnsureDefaults` followed by `retrypolicy.Validate`.
fn validate_retry_policy(policy: Option<&RetryPolicy>) -> Result<(), String> {
    rules::validate_retry_policy(policy).map_err(rule_message)
}

/// Temporal's `tqid.NormalizeAndValidateUserDefined`. `default_name` is what an empty name
/// stands for; with none, an empty name is an error.
fn validate_user_task_queue(
    task_queue: Option<&TaskQueue>,
    default_name: &str,
) -> Result<(), String> {
    let defaulted;
    let task_queue = match task_queue {
        Some(tq) if tq.name.is_empty() && !default_name.is_empty() => {
            defaulted = TaskQueue {
                name: default_name.to_string(),
                ..tq.clone()
            };
            Some(&defaulted)
        }
        other => other,
    };
    rules::validate_task_queue(task_queue, true).map_err(rule_message)
}

fn validate_priority(priority: Option<&Priority>) -> Result<(), &'static str> {
    let Some(priority) = priority else {
        return Ok(());
    };
    if priority.priority_key < 0 {
        return Err("priority key can't be negative");
    }
    if priority.fairness_key.len() > 64 {
        return Err("fairness key length exceeds limit");
    }
    if priority.fairness_weight < 0.0 {
        return Err("must be greater than zero");
    }
    Ok(())
}

fn validate_schedule_activity(
    attrs: Option<&ScheduleActivityTaskCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "ScheduleActivityTaskCommandAttributes is not set on ScheduleActivityTaskCommand.",
        ));
    };
    validate_user_task_queue(attrs.task_queue.as_ref(), "").map_err(|e| fail(CAUSE, e))?;
    let activity_id = attrs.activity_id.as_str();
    let activity_type = attrs.activity_type.as_ref().map_or("", |t| t.name.as_str());
    if activity_id.is_empty() {
        return Err(fail(CAUSE, "activityId is not set"));
    }
    if activity_type.is_empty() {
        return Err(fail(CAUSE, "activityType is not set"));
    }
    validate_retry_policy(attrs.retry_policy.as_ref()).map_err(|e| fail(CAUSE, e))?;
    if activity_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "activityId exceeds length limit. Length={} Limit={MAX_ID_LENGTH}",
                activity_id.len()
            ),
        ));
    }
    if activity_type.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "activityType exceeds length limit. Length={} Limit={MAX_ID_LENGTH}",
                activity_type.len()
            ),
        ));
    }
    validate_priority(attrs.priority.as_ref())
        .map_err(|e| fail(CAUSE, format!("invalid priorities: {e}")))?;
    for (label, value) in [
        ("ScheduleToCloseTimeout", attrs.schedule_to_close_timeout.as_ref()),
        ("ScheduleToStartTimeout", attrs.schedule_to_start_timeout.as_ref()),
        ("StartToCloseTimeout", attrs.start_to_close_timeout.as_ref()),
        ("HeartbeatTimeout", attrs.heartbeat_timeout.as_ref()),
    ] {
        if let Some(e) = duration_defect(value) {
            return Err(fail(CAUSE, format!("invalid {label}: {e}")));
        }
    }
    if rules::duration_nanos(attrs.schedule_to_close_timeout.as_ref()) <= 0
        && rules::duration_nanos(attrs.start_to_close_timeout.as_ref()) <= 0
    {
        return Err(fail(
            CAUSE,
            format!(
                "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={activity_id} ActivityType={activity_type}"
            ),
        ));
    }
    if ctx.pending_activity_ids.len() >= ctx.max_pending_activities {
        return Err(fail(
            CAUSE_PENDING_ACTIVITIES_LIMIT_EXCEEDED,
            format!(
                "the number of pending activities, {}, has reached the per-workflow limit of {}",
                ctx.pending_activity_ids.len(),
                ctx.max_pending_activities
            ),
        ));
    }
    if !ctx.pending_activity_ids.insert(activity_id.to_string()) {
        return Err(fail(
            CAUSE_SCHEDULE_ACTIVITY_DUPLICATE_ID,
            format!(
                "invalid history builder state for action: add-activitytask-scheduled-event, ActivityID: {activity_id}"
            ),
        ));
    }
    if let Some(sched_event_id) = ctx.alloc_command_event_id() {
        if let Some(cancelable) = ctx.cancelable_activities.as_mut() {
            cancelable.insert(sched_event_id, Some(activity_id.to_string()));
        }
    }
    Ok(())
}

fn validate_request_cancel_activity(
    attrs: Option<&RequestCancelActivityTaskCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "RequestCancelActivityTaskCommandAttributes is not set on RequestCancelActivityTaskCommand.",
        ));
    };
    if attrs.scheduled_event_id <= 0 {
        return Err(fail(
            CAUSE,
            "ScheduledEventId is not set on RequestCancelActivityTaskCommand.",
        ));
    }
    let Some(cancelable) = ctx.cancelable_activities.as_mut() else {
        return Ok(());
    };
    // A second request for the same activity finds its cancellation already requested.
    let Some(freed_activity_id) = cancelable.remove(&attrs.scheduled_event_id) else {
        return Err(fail(
            CAUSE,
            format!(
                "invalid history builder state for action: add-activitytask-cancel-requested-event, ScheduledEventID: {}",
                attrs.scheduled_event_id
            ),
        ));
    };
    if let Some(activity_id) = freed_activity_id {
        ctx.pending_activity_ids.remove(&activity_id);
    }
    Ok(())
}

fn validate_start_timer(
    attrs: Option<&StartTimerCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_START_TIMER_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(CAUSE, "StartTimerCommandAttributes is not set on StartTimerCommand."));
    };
    let timer_id = attrs.timer_id.as_str();
    if timer_id.is_empty() {
        return Err(fail(CAUSE, "TimerId is not set on StartTimerCommand."));
    }
    if timer_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "TimerId on StartTimerCommand exceeds length limit. TimerId={timer_id} Length={} Limit={MAX_ID_LENGTH}",
                timer_id.len()
            ),
        ));
    }
    if let Some(e) = duration_defect(attrs.start_to_fire_timeout.as_ref()) {
        return Err(fail(
            CAUSE,
            format!(
                "An invalid StartToFireTimeout is set on StartTimerCommand: {e}. TimerId={timer_id}"
            ),
        ));
    }
    if !ctx.pending_timer_ids.insert(timer_id.to_string()) {
        return Err(fail(
            CAUSE_START_TIMER_DUPLICATE_ID,
            format!(
                "invalid history builder state for action: add-timer-started-event, TimerID: {timer_id}"
            ),
        ));
    }
    Ok(())
}

fn validate_cancel_timer(
    attrs: Option<&CancelTimerCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(CAUSE, "CancelTimerCommandAttributes is not set on CancelTimerCommand."));
    };
    let timer_id = attrs.timer_id.as_str();
    if timer_id.is_empty() {
        return Err(fail(CAUSE, "TimerId is not set on CancelTimerCommand."));
    };
    if timer_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "TimerId on CancelTimerCommand exceeds length limit. TimerId={timer_id} Length={} Limit={MAX_ID_LENGTH}",
                timer_id.len()
            ),
        ));
    }
    if !ctx.pending_timer_ids.remove(timer_id) {
        return Err(fail(
            CAUSE,
            format!(
                "invalid history builder state for action: add-timer-canceled-event, TimerID: {timer_id}"
            ),
        ));
    }
    Ok(())
}

fn validate_record_marker(
    attrs: Option<&RecordMarkerCommandAttributes>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_RECORD_MARKER_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(CAUSE, "RecordMarkerCommandAttributes is not set on RecordMarkerCommand."));
    };
    if attrs.marker_name.is_empty() {
        return Err(fail(CAUSE, "MarkerName is not set on RecordMarkerCommand."));
    }
    if attrs.marker_name.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "MarkerName on RecordMarkerCommand exceeds length limit. MarkerName={} Length={} Limit={MAX_ID_LENGTH}",
                attrs.marker_name,
                attrs.marker_name.len()
            ),
        ));
    }
    Ok(())
}

fn validate_continue_as_new(
    attrs: Option<&ContinueAsNewWorkflowExecutionCommandAttributes>,
    ctx: &CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "ContinueAsNewWorkflowExecutionCommandAttributes is not set on ContinueAsNewWorkflowExecutionCommand.",
        ));
    };
    let workflow_type = attrs
        .workflow_type
        .as_ref()
        .map(|t| t.name.as_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(ctx.workflow_type);
    if workflow_type.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowType on ContinueAsNewWorkflowExecutionCommand exceeds length limit. WorkflowType={workflow_type} Length={} Limit={MAX_ID_LENGTH}",
                workflow_type.len()
            ),
        ));
    }
    let task_queue_name = attrs
        .task_queue
        .as_ref()
        .map(|tq| tq.name.as_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(ctx.workflow_task_queue);
    // A missing task queue means the current one, so only a given name can be wrong.
    let given_queue = attrs.task_queue.clone().unwrap_or_default();
    if let Err(e) = validate_user_task_queue(Some(&given_queue), ctx.workflow_task_queue) {
        return Err(fail(
            CAUSE,
            format!(
                "error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: {e}. WorkflowType={workflow_type} TaskQueue={task_queue_name}"
            ),
        ));
    }
    for (label, value) in [
        ("WorkflowRunTimeout", attrs.workflow_run_timeout.as_ref()),
        ("WorkflowTaskTimeout", attrs.workflow_task_timeout.as_ref()),
        ("BackoffStartInterval", attrs.backoff_start_interval.as_ref()),
    ] {
        if let Some(e) = duration_defect(value) {
            return Err(fail(
                CAUSE,
                format!(
                    "Invalid {label} on ContinueAsNewWorkflowExecutionCommand: {e}. WorkflowType={workflow_type} TaskQueue={task_queue_name}"
                ),
            ));
        }
    }
    if let Err(e) = validate_retry_policy(attrs.retry_policy.as_ref()) {
        return Err(fail(
            CAUSE,
            format!(
                "invalid WorkflowRetryPolicy on ContinueAsNewWorkflowExecutionCommand: {e}. WorkflowType={workflow_type} TaskQueue={task_queue_name}"
            ),
        ));
    }
    Ok(())
}

fn validate_start_child(
    attrs: Option<&StartChildWorkflowExecutionCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "StartChildWorkflowExecutionCommandAttributes is not set on StartChildWorkflowExecutionCommand.",
        ));
    };
    refuse_cross_namespace(&attrs.namespace, ctx, CAUSE)?;
    let workflow_id = attrs.workflow_id.as_str();
    let workflow_type = attrs.workflow_type.as_ref().map_or("", |t| t.name.as_str());
    // `handleCommandStartChildWorkflow` fills in the parent's namespace before validating.
    let namespace = if attrs.namespace.is_empty() {
        ctx.namespace
    } else {
        attrs.namespace.as_str()
    };
    if workflow_id.is_empty() {
        return Err(fail(
            CAUSE,
            format!(
                "Required field WorkflowId is not set on StartChildWorkflowExecutionCommand. WorkflowType={workflow_type} Namespace={namespace}"
            ),
        ));
    }
    if workflow_type.is_empty() {
        return Err(fail(
            CAUSE,
            format!(
                "Required field WorkflowType is not set on StartChildWorkflowExecutionCommand. WorkflowId={workflow_id} Namespace={namespace}"
            ),
        ));
    }
    if namespace.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "Namespace on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} WorkflowType={workflow_type} Namespace={namespace} Length={} Limit={MAX_ID_LENGTH}",
                namespace.len()
            ),
        ));
    }
    if workflow_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowId on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} Length={} Limit={MAX_ID_LENGTH} WorkflowType={workflow_type} Namespace={namespace}",
                workflow_id.len()
            ),
        ));
    }
    if workflow_type.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowType on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} WorkflowType={workflow_type} Length={} Limit={MAX_ID_LENGTH} Namespace={namespace}",
                workflow_type.len()
            ),
        ));
    }
    for (label, value) in [
        ("WorkflowExecutionTimeout", attrs.workflow_execution_timeout.as_ref()),
        ("WorkflowRunTimeout", attrs.workflow_run_timeout.as_ref()),
        ("WorkflowTaskTimeout", attrs.workflow_task_timeout.as_ref()),
    ] {
        if let Some(e) = duration_defect(value) {
            return Err(fail(
                CAUSE,
                format!(
                    "Invalid {label} on StartChildWorkflowExecutionCommand: {e}. WorkflowId={workflow_id} WorkflowType={workflow_type} Namespace={namespace}"
                ),
            ));
        }
    }
    if let Err(e) = validate_retry_policy(attrs.retry_policy.as_ref()) {
        return Err(fail(
            CAUSE,
            format!(
                "invalid WorkflowRetryPolicy on StartChildWorkflowExecutionCommand: {e}. WorkflowId={workflow_id} WorkflowType={workflow_type} Namespace={namespace}"
            ),
        ));
    }
    if let Err(e) = rules::validate_cron_schedule(&attrs.cron_schedule) {
        return Err(fail(
            CAUSE,
            format!(
                "invalid CronSchedule on StartChildWorkflowExecutionCommand: {}. WorkflowId={workflow_id} WorkflowType={workflow_type} Namespace={namespace}",
                e.message()
            ),
        ));
    }
    validate_priority(attrs.priority.as_ref()).map_err(|e| fail(CAUSE, e))?;
    let task_queue_name = attrs
        .task_queue
        .as_ref()
        .map(|tq| tq.name.as_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(ctx.workflow_task_queue);
    // A missing task queue means the parent's, so only a given name can be wrong.
    let given_queue = attrs.task_queue.clone().unwrap_or_default();
    if let Err(e) = validate_user_task_queue(Some(&given_queue), ctx.workflow_task_queue) {
        return Err(fail(
            CAUSE,
            format!(
                "invalid TaskQueue on StartChildWorkflowExecutionCommand: {e}. WorkflowId={workflow_id} WorkflowType={workflow_type} Namespace={namespace} TaskQueue={task_queue_name}"
            ),
        ));
    }
    take_pending_slot(
        &mut ctx.pending_children,
        CAUSE_PENDING_CHILD_WORKFLOWS_LIMIT_EXCEEDED,
        "pending child workflow executions",
    )?;
    Ok(())
}

fn validate_signal_external(
    attrs: Option<&SignalExternalWorkflowExecutionCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "SignalExternalWorkflowExecutionCommandAttributes is not set on SignalExternalWorkflowExecutionCommand.",
        ));
    };
    let Some(execution) = attrs.execution.as_ref() else {
        return Err(fail(
            CAUSE,
            "Execution is not set on SignalExternalWorkflowExecutionCommand.",
        ));
    };
    refuse_cross_namespace(&attrs.namespace, ctx, CAUSE)?;
    let namespace = attrs.namespace.as_str();
    let workflow_id = execution.workflow_id.as_str();
    let run_id = execution.run_id.as_str();
    let signal_name = attrs.signal_name.as_str();
    if workflow_id.is_empty() {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowId is not set on SignalExternalWorkflowExecutionCommand. Namespace={namespace} RunId={run_id} SignalName={signal_name}"
            ),
        ));
    }
    if namespace.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "Namespace on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} Namespace={namespace} Length={} Limit={MAX_ID_LENGTH} RunId={run_id} SignalName={signal_name}",
                namespace.len()
            ),
        ));
    }
    if workflow_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowId on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} Length={} Limit={MAX_ID_LENGTH} Namespace={namespace} RunId={run_id} SignalName={signal_name}",
                workflow_id.len()
            ),
        ));
    }
    if !run_id.is_empty() && !rules::is_valid_run_id(run_id) {
        return Err(fail(
            CAUSE,
            format!(
                "Invalid RunId set on SignalExternalWorkflowExecutionCommand. WorkflowId={workflow_id} Namespace={namespace} RunId={run_id} SignalName={signal_name}"
            ),
        ));
    }
    if signal_name.is_empty() {
        return Err(fail(
            CAUSE,
            format!(
                "SignalName is not set on SignalExternalWorkflowExecutionCommand. WorkflowId={workflow_id} Namespace={namespace} RunId={run_id}"
            ),
        ));
    }
    take_pending_slot(
        &mut ctx.pending_signals,
        CAUSE_PENDING_SIGNALS_LIMIT_EXCEEDED,
        "pending signals to external workflows",
    )?;
    Ok(())
}

fn validate_request_cancel_external(
    attrs: Option<&RequestCancelExternalWorkflowExecutionCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "RequestCancelExternalWorkflowExecutionCommandAttributes is not set on RequestCancelExternalWorkflowExecutionCommand.",
        ));
    };
    refuse_cross_namespace(&attrs.namespace, ctx, CAUSE)?;
    let namespace = attrs.namespace.as_str();
    let workflow_id = attrs.workflow_id.as_str();
    let run_id = attrs.run_id.as_str();
    if workflow_id.is_empty() {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowId is not set on RequestCancelExternalWorkflowExecutionCommand. Namespace={namespace} RunId={run_id}"
            ),
        ));
    }
    if namespace.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "Namespace on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} RunId={run_id} Namespace={namespace} Length={} Limit={MAX_ID_LENGTH}",
                namespace.len()
            ),
        ));
    }
    if workflow_id.len() > MAX_ID_LENGTH {
        return Err(fail(
            CAUSE,
            format!(
                "WorkflowId on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={workflow_id} Length={} Limit={MAX_ID_LENGTH} RunId={run_id} Namespace={namespace}",
                workflow_id.len()
            ),
        ));
    }
    if !run_id.is_empty() && !rules::is_valid_run_id(run_id) {
        return Err(fail(
            CAUSE,
            format!(
                "Invalid RunId set on RequestCancelExternalWorkflowExecutionCommand. WorkflowId={workflow_id} RunId={run_id} Namespace={namespace}"
            ),
        ));
    }
    take_pending_slot(
        &mut ctx.pending_cancels,
        CAUSE_PENDING_REQUEST_CANCEL_LIMIT_EXCEEDED,
        "pending requests to cancel external workflows",
    )?;
    Ok(())
}

fn validate_upsert_search_attributes(
    attrs: Option<&UpsertWorkflowSearchAttributesCommandAttributes>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_SEARCH_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "UpsertWorkflowSearchAttributesCommandAttributes is not set on UpsertWorkflowSearchAttributesCommand.",
        ));
    };
    let Some(search_attributes) = attrs.search_attributes.as_ref() else {
        return Err(fail(
            CAUSE,
            "SearchAttributes is not set on UpsertWorkflowSearchAttributesCommand.",
        ));
    };
    if search_attributes.indexed_fields.is_empty() {
        return Err(fail(
            CAUSE,
            "IndexedFields is not set on UpsertWorkflowSearchAttributesCommand.",
        ));
    }
    Ok(())
}

fn validate_modify_properties(
    attrs: Option<&ModifyWorkflowPropertiesCommandAttributes>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "ModifyWorkflowPropertiesCommandAttributes is not set on ModifyWorkflowPropertiesCommand.",
        ));
    };
    let Some(memo) = attrs.upserted_memo.as_ref() else {
        return Err(fail(
            CAUSE,
            "UpsertedMemo is not set on ModifyWorkflowPropertiesCommand.",
        ));
    };
    if memo.fields.is_empty() {
        return Err(fail(
            CAUSE,
            "UpsertedMemo.Fields is not set on ModifyWorkflowPropertiesCommand.",
        ));
    }
    Ok(())
}

fn validate_protocol_message(
    attrs: Option<&ProtocolMessageCommandAttributes>,
    ctx: &mut CommandValidationCtx<'_>,
) -> Result<(), CommandRejection> {
    const CAUSE: i32 = CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE;
    let Some(attrs) = attrs else {
        return Err(fail(
            CAUSE,
            "ProtocolMessageCommandAttributes is not set on ProtocolMessageCommand.",
        ));
    };
    if attrs.message_id.is_empty() {
        return Err(fail(CAUSE, "MessageID is not set on ProtocolMessageCommand."));
    }
    // Each message is consumed by the one command that names it.
    if !ctx.message_ids.remove(attrs.message_id.as_str()) {
        return Err(fail(
            CAUSE,
            format!(
                "ProtocolMessageCommand referenced absent message ID {}",
                attrs.message_id
            ),
        ));
    }
    if ctx.event_producing_message_ids.contains(attrs.message_id.as_str()) {
        let _ = ctx.alloc_command_event_id();
    }
    Ok(())
}

/// What happens to the retry count when a workflow task ends without completing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WftClosePlan {
    /// Temporal writes `WorkflowTaskScheduled` / `Started` / `Failed|TimedOut` only for a
    /// first attempt; a retried task is transient and leaves nothing.
    pub record_events: bool,
    /// Consecutive failures counted against the next task at the same position.
    pub failures_after: u32,
}

/// Temporal's `failWorkflowTask` and `AddWorkflowTaskScheduledEvent`:
/// * a sticky task's failure is not counted, so it gets one ordinary retry on the normal queue;
/// * events that arrived while the task was out are flushed, and the task scheduled after them
///   is an ordinary first attempt.
pub(crate) fn plan_wft_close(
    failures_before: u32,
    was_sticky: bool,
    has_unseen_events: bool,
) -> WftClosePlan {
    let attempt = failures_before.saturating_add(1);
    let failures_after = if was_sticky || has_unseen_events {
        0
    } else {
        attempt
    };
    WftClosePlan {
        record_events: attempt == 1,
        failures_after,
    }
}

pub(crate) fn encode_turn_note_frame(
    root_id: u128,
    branch_id: u32,
    first_seq: u32,
    note: &WftTurnNote,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(37);
    body.push(META_TAG_WFT_TURN_NOTE);
    body.extend_from_slice(&root_id.to_le_bytes());
    body.extend_from_slice(&branch_id.to_le_bytes());
    body.extend_from_slice(&first_seq.to_le_bytes());
    body.extend_from_slice(&note.buffered_from.to_le_bytes());
    body.extend_from_slice(&note.end_seq.to_le_bytes());
    body.extend_from_slice(&note.attempt.to_le_bytes());
    body
}

pub(crate) fn decode_turn_note_frame(body: &[u8]) -> Option<(u128, u32, u32, WftTurnNote)> {
    if body.len() < 37 || body[0] != META_TAG_WFT_TURN_NOTE {
        return None;
    }
    let u32_at = |at: usize| u32::from_le_bytes(body[at..at + 4].try_into().unwrap());
    let root_id = u128::from_le_bytes(body[1..17].try_into().unwrap());
    Some((
        root_id,
        u32_at(17),
        u32_at(21),
        WftTurnNote {
            buffered_from: u32_at(25),
            end_seq: u32_at(29),
            attempt: u32_at(33),
        },
    ))
}

/// A workflow task that ended without completing, as journaled: the retry count it leaves
/// behind and, for a first attempt, the events to show for it.
#[derive(Clone, Debug)]
pub(crate) struct WftClosedFrame {
    pub root_id: u128,
    pub branch_id: u32,
    /// Step position the task was started at.
    pub lease_seq: u32,
    pub failures_after: u32,
    /// Step position when it ended: steps from `lease_seq` up to here arrived while it was out.
    pub closed_seq: u32,
    /// The server failed it because it closed the run, so no retry follows.
    pub closes_run: bool,
    pub record: Option<RecordedWftFailure>,
}

const CLOSED_FLAG_CLOSES_RUN: u8 = 1;

impl WftClosedFrame {
    /// What follows this task (`failWorkflowTask`, `AddWorkflowTaskScheduledEvent`).
    pub(crate) fn retry(&self) -> WftRetry {
        if self.closes_run {
            return WftRetry::NoRetry;
        }
        if self.failures_after > 0 {
            return WftRetry::Transient;
        }
        WftRetry::Ordinary
    }
}

/// A change of the run's sticky queue, as journaled (frame 37). The synthesizer needs it to
/// write each `WorkflowTaskScheduled` with the queue the task was scheduled on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StickyChangeFrame {
    pub root_id: u128,
    pub branch_id: u32,
    pub seq: u32,
    /// `None`: no change in history, only the queue the history ends on, which compaction
    /// writes last because it replays the changes and the failures that clear them out of order.
    pub at: Option<StickyChangeAt>,
    /// Empty: the normal queue.
    pub queue: String,
}

pub(crate) fn encode_sticky_change_frame(frame: &StickyChangeFrame) -> Vec<u8> {
    let mut body = Vec::with_capacity(28 + frame.queue.len());
    body.push(META_TAG_STICKY_CHANGE);
    body.extend_from_slice(&frame.root_id.to_le_bytes());
    body.extend_from_slice(&frame.branch_id.to_le_bytes());
    body.extend_from_slice(&frame.seq.to_le_bytes());
    body.push(match frame.at {
        Some(StickyChangeAt::AfterTurn) => 0,
        Some(StickyChangeAt::BeforeStep) => 1,
        None => 2,
    });
    put_str16(&mut body, &frame.queue);
    body
}

pub(crate) fn decode_sticky_change_frame(body: &[u8]) -> Option<StickyChangeFrame> {
    if body.first() != Some(&META_TAG_STICKY_CHANGE) {
        return None;
    }
    let mut r = FrameReader { body, at: 1 };
    let root_id = u128::from_le_bytes(r.take(16)?.try_into().ok()?);
    let branch_id = r.u32()?;
    let seq = r.u32()?;
    let at = match r.take(1)?[0] {
        0 => Some(StickyChangeAt::AfterTurn),
        1 => Some(StickyChangeAt::BeforeStep),
        2 => None,
        _ => return None,
    };
    let queue = r.str16()?;
    Some(StickyChangeFrame {
        root_id,
        branch_id,
        seq,
        at,
        queue,
    })
}

const PAUSE_FLAG_IS_PAUSE: u8 = 1 << 0;
const PAUSE_FLAG_FAILED_UNSTARTED_WFT: u8 = 1 << 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkflowPauseFrame {
    pub root_id: u128,
    pub branch_id: u32,
    pub transition: PauseTransition,
}

pub(crate) fn encode_workflow_pause_frame(frame: &WorkflowPauseFrame) -> Vec<u8> {
    let tr = &frame.transition;
    let mut body = Vec::with_capacity(
        44 + tr.identity.len() + tr.reason.len() + tr.request_id.len(),
    );
    body.push(META_TAG_WORKFLOW_PAUSE);
    body.extend_from_slice(&frame.root_id.to_le_bytes());
    body.extend_from_slice(&frame.branch_id.to_le_bytes());
    body.extend_from_slice(&tr.step_seq_anchor.to_le_bytes());
    body.extend_from_slice(&tr.prior_closed_wfts.to_le_bytes());
    let mut flags = 0u8;
    if tr.is_pause {
        flags |= PAUSE_FLAG_IS_PAUSE;
    }
    if tr.failed_unstarted_wft {
        flags |= PAUSE_FLAG_FAILED_UNSTARTED_WFT;
    }
    body.push(flags);
    body.extend_from_slice(&tr.timestamp_ms.to_le_bytes());
    put_str16(&mut body, &tr.identity);
    put_str16(&mut body, &tr.reason);
    put_str16(&mut body, &tr.request_id);
    body
}

pub(crate) fn decode_workflow_pause_frame(body: &[u8]) -> Option<WorkflowPauseFrame> {
    if body.first() != Some(&META_TAG_WORKFLOW_PAUSE) {
        return None;
    }
    let mut r = FrameReader { body, at: 1 };
    let root_id = u128::from_le_bytes(r.take(16)?.try_into().ok()?);
    let branch_id = r.u32()?;
    let step_seq_anchor = r.u32()?;
    let prior_closed_wfts = r.u32()?;
    let flags = r.take(1)?[0];
    let timestamp_ms = r.u64()?;
    let identity = r.str16()?;
    let reason = r.str16()?;
    let request_id = r.str16()?;
    Some(WorkflowPauseFrame {
        root_id,
        branch_id,
        transition: PauseTransition {
            step_seq_anchor,
            prior_closed_wfts,
            is_pause: (flags & PAUSE_FLAG_IS_PAUSE) != 0,
            failed_unstarted_wft: (flags & PAUSE_FLAG_FAILED_UNSTARTED_WFT) != 0,
            identity,
            reason,
            request_id,
            timestamp_ms,
        },
    })
}

/// Keep a recorded failure within one metadata frame: drop the stack trace, then the cause
/// chain, before giving up on the message.
fn bounded_failure(failure: &Failure) -> Failure {
    if failure.encoded_len() <= MAX_RECORDED_FAILURE_BYTES {
        return failure.clone();
    }
    let mut bounded = failure.clone();
    bounded.stack_trace.clear();
    if bounded.encoded_len() <= MAX_RECORDED_FAILURE_BYTES {
        return bounded;
    }
    bounded.cause = None;
    bounded.encoded_attributes = None;
    if bounded.encoded_len() <= MAX_RECORDED_FAILURE_BYTES {
        return bounded;
    }
    let mut cut = MAX_RECORDED_FAILURE_BYTES / 2;
    while cut > 0 && !bounded.message.is_char_boundary(cut) {
        cut -= 1;
    }
    bounded.message.truncate(cut);
    bounded
}

fn put_str16(out: &mut Vec<u8>, s: &str) {
    let mut len = s.len().min(u16::MAX as usize);
    while len > 0 && !s.is_char_boundary(len) {
        len -= 1;
    }
    out.extend_from_slice(&(len as u16).to_le_bytes());
    out.extend_from_slice(&s.as_bytes()[..len]);
}

pub(crate) fn encode_wft_closed_frame(frame: &WftClosedFrame) -> Vec<u8> {
    let mut body = Vec::with_capacity(96);
    body.push(META_TAG_WFT_CLOSED);
    body.extend_from_slice(&frame.root_id.to_le_bytes());
    body.extend_from_slice(&frame.branch_id.to_le_bytes());
    body.extend_from_slice(&frame.lease_seq.to_le_bytes());
    body.extend_from_slice(&frame.failures_after.to_le_bytes());
    body.extend_from_slice(&frame.closed_seq.to_le_bytes());
    body.push(if frame.closes_run {
        CLOSED_FLAG_CLOSES_RUN
    } else {
        0
    });
    let Some(record) = frame.record.as_ref() else {
        body.push(0);
        return body;
    };
    body.push(1);
    body.extend_from_slice(&record.cause.to_le_bytes());
    body.extend_from_slice(&record.timeout_type.to_le_bytes());
    body.extend_from_slice(&record.scheduled_at_ms.to_le_bytes());
    body.extend_from_slice(&record.started_at_ms.to_le_bytes());
    body.extend_from_slice(&record.failed_at_ms.to_le_bytes());
    put_str16(&mut body, &record.identity);
    put_str16(&mut body, &record.binary_checksum);
    let failure_bytes = record
        .failure
        .as_ref()
        .map(|f| bounded_failure(f).encode_to_vec())
        .unwrap_or_default();
    body.extend_from_slice(&(failure_bytes.len() as u32).to_le_bytes());
    body.extend_from_slice(&failure_bytes);
    if let Some(ref wv) = record.worker_version {
        let wv_bytes = wv.encode_to_vec();
        if wv_bytes.len() <= u16::MAX as usize {
            body.extend_from_slice(&(wv_bytes.len() as u16).to_le_bytes());
            body.extend_from_slice(&wv_bytes);
        }
    }
    body
}

struct FrameReader<'a> {
    body: &'a [u8],
    at: usize,
}

impl<'a> FrameReader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(len)?;
        let out = self.body.get(self.at..end)?;
        self.at = end;
        Some(out)
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn i32(&mut self) -> Option<i32> {
        Some(i32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn str16(&mut self) -> Option<String> {
        let len = self.u16()? as usize;
        Some(String::from_utf8_lossy(self.take(len)?).into_owned())
    }
}

pub(crate) fn decode_wft_closed_frame(body: &[u8]) -> Option<WftClosedFrame> {
    if body.first() != Some(&META_TAG_WFT_CLOSED) {
        return None;
    }
    let mut r = FrameReader { body, at: 1 };
    let root_id = u128::from_le_bytes(r.take(16)?.try_into().ok()?);
    let branch_id = r.u32()?;
    let lease_seq = r.u32()?;
    let failures_after = r.u32()?;
    let closed_seq = r.u32()?;
    let closes_run = r.take(1)?[0] & CLOSED_FLAG_CLOSES_RUN != 0;
    let has_record = r.take(1)?[0] != 0;
    let retry = WftClosedFrame {
        root_id,
        branch_id,
        lease_seq,
        failures_after,
        closed_seq,
        closes_run,
        record: None,
    }
    .retry();
    let record = if has_record {
        let cause = r.i32()?;
        let timeout_type = r.i32()?;
        let scheduled_at_ms = r.u64()?;
        let started_at_ms = r.u64()?;
        let failed_at_ms = r.u64()?;
        let identity = r.str16()?;
        let binary_checksum = r.str16()?;
        let failure_len = r.u32()? as usize;
        let failure_bytes = r.take(failure_len)?;
        let failure = if failure_bytes.is_empty() {
            None
        } else {
            Some(Failure::decode(failure_bytes).ok()?)
        };
        let worker_version = if r.at < r.body.len() {
            let wv_len = r.u16()? as usize;
            let wv_bytes = r.take(wv_len)?;
            if wv_bytes.is_empty() {
                Some(WorkerVersionStamp::default())
            } else {
                Some(WorkerVersionStamp::decode(wv_bytes).ok()?)
            }
        } else {
            None
        };
        Some(RecordedWftFailure {
            cause,
            failure,
            identity,
            binary_checksum,
            worker_version,
            scheduled_at_ms,
            started_at_ms,
            failed_at_ms,
            timeout_type,
            retry,
            closed_seq,
        })
    } else {
        None
    };
    Some(WftClosedFrame {
        root_id,
        branch_id,
        lease_seq,
        failures_after,
        closed_seq,
        closes_run,
        record,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx<'a>() -> CommandValidationCtx<'a> {
        CommandValidationCtx {
            namespace: "default",
            workflow_type: "wf",
            workflow_task_queue: "tq",
            pending_activity_ids: HashSet::new(),
            pending_timer_ids: HashSet::new(),
            max_pending_activities: 2000,
            cancelable_activities: None,
            next_command_event_id: 0,
            has_unseen_events: false,
            has_unsent_admitted_updates: false,
            message_ids: HashSet::new(),
            event_producing_message_ids: HashSet::new(),
            pending_children: 0,
            pending_signals: 0,
            pending_cancels: 0,
        }
    }

    fn cmd(command_type: i32, attributes: command::Attributes) -> Command {
        Command {
            command_type,
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn start_timer(id: &str) -> Command {
        cmd(
            COMMAND_TYPE_START_TIMER,
            command::Attributes::StartTimerCommandAttributes(StartTimerCommandAttributes {
                timer_id: id.to_string(),
                start_to_fire_timeout: Some(prost_types::Duration { seconds: 5, nanos: 0 }),
            }),
        )
    }

    fn complete() -> Command {
        cmd(
            COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
            command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        )
    }

    fn activity(id: &str, start_to_close_s: i64) -> Command {
        cmd(
            COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
            command::Attributes::ScheduleActivityTaskCommandAttributes(
                ScheduleActivityTaskCommandAttributes {
                    activity_id: id.to_string(),
                    activity_type: Some(ActivityType { name: "act".to_string() }),
                    task_queue: Some(TaskQueue { name: "tq".to_string(), ..Default::default() }),
                    start_to_close_timeout: (start_to_close_s > 0)
                        .then_some(prost_types::Duration { seconds: start_to_close_s, nanos: 0 }),
                    ..Default::default()
                },
            ),
        )
    }

    fn failed(result: Result<(), CommandRejection>) -> WftServerFailure {
        match result {
            Err(CommandRejection::FailTask(f)) => f,
            other => panic!("expected the workflow task to be failed, got {other:?}"),
        }
    }

    // The messages below are what a Temporal 1.32 dev server answered to the same commands
    // (`oracle/results/captures`, scripted scenarios of the same names).
    #[test]
    fn two_timers_with_one_id_fail_the_task() {
        let f = failed(validate_commands(&[start_timer("dup"), start_timer("dup")], &mut ctx()));
        assert_eq!(f.cause, 12);
        assert_eq!(
            f.message(),
            "StartTimerDuplicateId: invalid history builder state for action: add-timer-started-event, TimerID: dup"
        );
    }

    #[test]
    fn a_timer_id_is_free_again_once_cancelled_in_the_same_batch() {
        let cancel = cmd(
            COMMAND_TYPE_CANCEL_TIMER,
            command::Attributes::CancelTimerCommandAttributes(CancelTimerCommandAttributes {
                timer_id: "t".to_string(),
            }),
        );
        let batch = [start_timer("t"), cancel, start_timer("t")];
        assert!(validate_commands(&batch, &mut ctx()).is_ok());
    }

    #[test]
    fn cancel_of_a_timer_that_was_never_started_fails_the_task() {
        let cancel = cmd(
            COMMAND_TYPE_CANCEL_TIMER,
            command::Attributes::CancelTimerCommandAttributes(CancelTimerCommandAttributes {
                timer_id: "ghost".to_string(),
            }),
        );
        let f = failed(validate_commands(&[cancel], &mut ctx()));
        assert_eq!(
            f.message(),
            "BadCancelTimerAttributes: invalid history builder state for action: add-timer-canceled-event, TimerID: ghost"
        );
    }

    #[test]
    fn an_activity_scheduled_and_cancelled_in_the_same_batch_is_accepted_and_frees_its_id() {
        let cancel = |scheduled_event_id| {
            cmd(
                COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
                command::Attributes::RequestCancelActivityTaskCommandAttributes(
                    RequestCancelActivityTaskCommandAttributes { scheduled_event_id },
                ),
            )
        };
        let mut c = ctx();
        c.cancelable_activities = Some(HashMap::new());
        // WFTStarted = 3 -> WFTCompleted = 4 -> first command event = 5.
        c.next_command_event_id = 5;
        // StartTimer (5), ScheduleActivity "a" (6), RequestCancelActivity(6) (7), ScheduleActivity "a" (8).
        let batch = [
            start_timer("t1"),
            activity("a", 5),
            cancel(6),
            activity("a", 5),
        ];
        assert!(validate_commands(&batch, &mut c).is_ok());

        // A duplicate cancel of the same in-batch activity fails the task.
        let mut c2 = ctx();
        c2.cancelable_activities = Some(HashMap::new());
        c2.next_command_event_id = 5;
        let dup_cancel = [activity("a", 5), cancel(5), cancel(5)];
        let f = failed(validate_commands(&dup_cancel, &mut c2));
        assert_eq!(f.cause, CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES);
        assert_eq!(
            f.message(),
            "BadRequestCancelActivityAttributes: invalid history builder state for action: add-activitytask-cancel-requested-event, ScheduledEventID: 5"
        );
    }

    #[test]
    fn two_activities_with_one_id_fail_the_task() {
        let f = failed(validate_commands(&[activity("a", 5), activity("a", 5)], &mut ctx()));
        assert_eq!(f.cause, 22);
        assert_eq!(
            f.message(),
            "ScheduleActivityDuplicateId: invalid history builder state for action: add-activitytask-scheduled-event, ActivityID: a"
        );
    }

    #[test]
    fn an_activity_with_no_timeout_fails_the_task() {
        let f = failed(validate_commands(&[activity("a", 0)], &mut ctx()));
        assert_eq!(
            f.message(),
            "BadScheduleActivityAttributes: a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=a ActivityType=act"
        );
    }

    #[test]
    fn a_command_after_the_closing_command_is_refused_without_failing_the_task() {
        let result = validate_commands(&[complete(), start_timer("late")], &mut ctx());
        let Err(CommandRejection::Raw(status)) = result else {
            panic!("expected a plain refusal, got {result:?}");
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid command sequence: [CompleteWorkflowExecution, StartTimer], command CompleteWorkflowExecution must be the last command."
        );
    }

    #[test]
    fn closing_with_unseen_events_is_an_unhandled_command() {
        let mut c = ctx();
        c.has_unseen_events = true;
        let f = failed(validate_commands(&[complete()], &mut c));
        assert_eq!(f.cause, WFT_FAILED_CAUSE_UNHANDLED_COMMAND);
        assert_eq!(f.message(), "UnhandledCommand");
        // Anything that does not close the run is still accepted.
        assert!(validate_commands(&[start_timer("t")], &mut c).is_ok());
    }

    #[test]
    fn unsent_admitted_updates_refuse_terminal_close_but_allow_continue_as_new() {
        let mut c = ctx();
        c.has_unsent_admitted_updates = true;
        let f = failed(validate_commands(&[complete()], &mut c));
        assert_eq!(f.cause, WFT_FAILED_CAUSE_UNHANDLED_COMMAND);
        assert_eq!(f.message(), "UnhandledCommand");
        assert!(validate_commands(&[continue_as_new(|_| {})], &mut c).is_ok());
    }

    #[test]
    fn activity_scheduled_and_cancelled_in_same_batch_tracks_protocol_message_event_ids() {
        let mut c = ctx();
        c.cancelable_activities = Some(HashMap::new());
        c.next_command_event_id = 6; // WFTStarted=4 -> WFTCompleted=5 -> first command event=6
        c.message_ids = HashSet::from(["u1/accept", "u1/complete"]);
        c.event_producing_message_ids = HashSet::from(["u1/accept", "u1/complete"]);

        let accept_msg = cmd(
            COMMAND_TYPE_PROTOCOL_MESSAGE,
            command::Attributes::ProtocolMessageCommandAttributes(
                ProtocolMessageCommandAttributes {
                    message_id: "u1/accept".to_string(),
                },
            ),
        );
        let cancel_act_7 = cmd(
            COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
            command::Attributes::RequestCancelActivityTaskCommandAttributes(
                RequestCancelActivityTaskCommandAttributes {
                    scheduled_event_id: 7,
                },
            ),
        );
        let complete_msg = cmd(
            COMMAND_TYPE_PROTOCOL_MESSAGE,
            command::Attributes::ProtocolMessageCommandAttributes(
                ProtocolMessageCommandAttributes {
                    message_id: "u1/complete".to_string(),
                },
            ),
        );
        // Event 6: UpdateAccepted, Event 7: ActivityTaskScheduled("7"), Event 8: ActivityTaskCancelRequested(7),
        // and ActivityID "7" is freed so scheduling "7" again in the same batch is also valid.
        let batch = [
            accept_msg,
            activity("7", 5),
            cancel_act_7.clone(),
            activity("7", 5),
            complete_msg,
        ];
        assert!(validate_commands(&batch, &mut c).is_ok());
        // Canceling event 7 a second time fails with BadRequestCancelActivityAttributes.
        let f = failed(validate_commands(&[cancel_act_7], &mut c));
        assert_eq!(f.cause, CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES);
    }

    #[test]
    fn commands_with_no_attributes_fail_the_task_with_their_own_cause() {
        for (command_type, cause) in [
            (COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, 2),
            (COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, 3),
            (COMMAND_TYPE_START_TIMER, 4),
            (COMMAND_TYPE_CANCEL_TIMER, 5),
            (COMMAND_TYPE_RECORD_MARKER, 6),
            (COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, 7),
            (COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, 8),
            (COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, 9),
            (COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION, 10),
            (COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, 11),
            (COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION, 15),
            (COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, 16),
            (COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, 23),
            (COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES, 25),
            (COMMAND_TYPE_PROTOCOL_MESSAGE, 30),
        ] {
            let bare = Command { command_type, ..Default::default() };
            let f = failed(validate_commands(&[bare], &mut ctx()));
            assert_eq!(f.cause, cause, "command type {command_type}");
            assert!(f.detail.contains("is not set on"), "{}", f.detail);
        }
    }

    #[test]
    fn retry_policy_rules_match_temporal() {
        let secs = |s| Some(prost_types::Duration { seconds: s, nanos: 0 });
        let policy = |initial, maximum, coefficient, attempts| RetryPolicy {
            initial_interval: initial,
            maximum_interval: maximum,
            backoff_coefficient: coefficient,
            maximum_attempts: attempts,
            ..Default::default()
        };
        assert!(validate_retry_policy(Some(&policy(None, None, 0.0, 0))).is_ok());
        assert_eq!(
            validate_retry_policy(Some(&policy(secs(5), secs(1), 2.0, 0))).unwrap_err(),
            "MaximumInterval cannot be less than InitialInterval on retry policy."
        );
        assert_eq!(
            validate_retry_policy(Some(&policy(secs(1), None, 0.5, 0))).unwrap_err(),
            "BackoffCoefficient cannot be less than 1 on retry policy."
        );
        assert_eq!(
            validate_retry_policy(Some(&policy(secs(-1), None, 2.0, 0))).unwrap_err(),
            "invalid InitialInterval set on retry policy: negative duration"
        );
        // One attempt disables retries, so nothing else is looked at.
        assert!(validate_retry_policy(Some(&policy(secs(5), secs(1), 0.5, 1))).is_ok());
    }

    #[test]
    fn only_a_first_attempt_leaves_events_and_a_flush_or_sticky_retry_starts_over() {
        assert_eq!(
            plan_wft_close(0, false, false),
            WftClosePlan { record_events: true, failures_after: 1 }
        );
        assert_eq!(
            plan_wft_close(1, false, false),
            WftClosePlan { record_events: false, failures_after: 2 }
        );
        assert_eq!(
            plan_wft_close(0, true, false),
            WftClosePlan { record_events: true, failures_after: 0 }
        );
        assert_eq!(
            plan_wft_close(2, false, true),
            WftClosePlan { record_events: false, failures_after: 0 }
        );
    }

    fn start_child(workflow_id: &str) -> Command {
        Command {
            command_type: COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
            attributes: Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: workflow_id.to_string(),
                    workflow_type: Some(WorkflowType { name: "child".to_string() }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn signal_external(workflow_id: &str) -> Command {
        Command {
            command_type: COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
            attributes: Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                SignalExternalWorkflowExecutionCommandAttributes {
                    execution: Some(WorkflowExecution {
                        workflow_id: workflow_id.to_string(),
                        run_id: String::new(),
                    }),
                    signal_name: "sig".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn cancel_external(workflow_id: &str) -> Command {
        Command {
            command_type: COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
            attributes: Some(
                command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    RequestCancelExternalWorkflowExecutionCommandAttributes {
                        workflow_id: workflow_id.to_string(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }
    }

    // Temporal's `workflowSizeChecker.checkCountConstraint` with the default limits of 2000,
    // counting the commands earlier in the same batch.
    #[test]
    fn pending_children_signals_and_cancels_are_capped_like_temporal() {
        type Setter = fn(&mut CommandValidationCtx<'static>, usize);
        type Case = (fn(&str) -> Command, Setter, &'static str);
        let cases: [Case; 3] = [
            (
                start_child,
                |c, n| c.pending_children = n,
                "PendingChildWorkflowsLimitExceeded: the number of pending child workflow executions, 2000, has reached the per-workflow limit of 2000",
            ),
            (
                signal_external,
                |c, n| c.pending_signals = n,
                "PendingSignalsLimitExceeded: the number of pending signals to external workflows, 2000, has reached the per-workflow limit of 2000",
            ),
            (
                cancel_external,
                |c, n| c.pending_cancels = n,
                "PendingRequestCancelLimitExceeded: the number of pending requests to cancel external workflows, 2000, has reached the per-workflow limit of 2000",
            ),
        ];
        for (make, set, message) in cases {
            let mut c = ctx();
            set(&mut c, MAX_PENDING_CHILDREN_SIGNALS_CANCELS - 1);
            assert!(validate_commands(&[make("a")], &mut c).is_ok(), "{message}");
            let mut c = ctx();
            set(&mut c, MAX_PENDING_CHILDREN_SIGNALS_CANCELS - 1);
            match validate_commands(&[make("a"), make("b")], &mut c) {
                Err(CommandRejection::FailTask(f)) => assert_eq!(f.message(), message),
                other => panic!("expected {message}, got {other:?}"),
            }
        }
    }

    // `validateCrossNamespaceCall` with cross-namespace commands disabled (Temporal's default).
    #[test]
    fn commands_for_another_namespace_are_refused() {
        let mut other = signal_external("w");
        if let Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a)) =
            other.attributes.as_mut()
        {
            a.namespace = "other".to_string();
        }
        match validate_commands(&[other], &mut ctx()) {
            Err(CommandRejection::FailTask(f)) => assert_eq!(
                f.message(),
                "BadSignalWorkflowExecutionAttributes: cross namespace commands are not allowed"
            ),
            other => panic!("{other:?}"),
        }
        let mut own = signal_external("w");
        if let Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a)) =
            own.attributes.as_mut()
        {
            a.namespace = "default".to_string();
        }
        assert!(validate_commands(&[own], &mut ctx()).is_ok());
    }

    #[test]
    fn journal_frames_round_trip() {
        let note = WftTurnNote { buffered_from: 3, end_seq: 9, attempt: 2 };
        let body = encode_turn_note_frame(7, 1, 5, &note);
        assert_eq!(decode_turn_note_frame(&body), Some((7, 1, 5, note)));

        let frame = WftClosedFrame {
            root_id: 42,
            branch_id: 3,
            lease_seq: 11,
            failures_after: 1,
            closed_seq: 13,
            closes_run: false,
            record: Some(RecordedWftFailure {
                cause: 24,
                failure: Some(Failure { message: "boom".to_string(), ..Default::default() }),
                identity: "worker-1".to_string(),
                binary_checksum: "abc".to_string(),
                worker_version: None,
                scheduled_at_ms: 10,
                started_at_ms: 20,
                failed_at_ms: 30,
                timeout_type: 0,
                retry: WftRetry::Transient,
                closed_seq: 13,
            }),
        };
        let back = decode_wft_closed_frame(&encode_wft_closed_frame(&frame)).unwrap();
        assert_eq!((back.root_id, back.branch_id, back.lease_seq, back.failures_after), (42, 3, 11, 1));
        assert_eq!((back.closed_seq, back.closes_run), (13, false));
        let record = back.record.unwrap();
        assert_eq!(record.cause, 24);
        assert_eq!(record.failure.unwrap().message, "boom");
        assert_eq!((record.identity.as_str(), record.binary_checksum.as_str()), ("worker-1", "abc"));
        assert_eq!(record.worker_version, None);
        assert_eq!((record.scheduled_at_ms, record.started_at_ms, record.failed_at_ms), (10, 20, 30));
        assert_eq!((record.retry, record.closed_seq), (WftRetry::Transient, 13));

        let mut stamped = frame.clone();
        stamped.record.as_mut().unwrap().worker_version = Some(WorkerVersionStamp {
            build_id: "1.0".to_string(),
            use_versioning: false,
        });
        let stamped_bytes = encode_wft_closed_frame(&stamped);
        let stamped_back = decode_wft_closed_frame(&stamped_bytes).unwrap();
        assert_eq!(
            stamped_back.record.unwrap().worker_version,
            Some(WorkerVersionStamp {
                build_id: "1.0".to_string(),
                use_versioning: false,
            })
        );
        assert!(decode_wft_closed_frame(&stamped_bytes[..stamped_bytes.len() - 1]).is_none());

        let transient = WftClosedFrame { record: None, failures_after: 2, ..frame.clone() };
        let back = decode_wft_closed_frame(&encode_wft_closed_frame(&transient)).unwrap();
        assert!(back.record.is_none());
        assert_eq!(back.failures_after, 2);
        // A truncated frame is refused, not half-applied.
        let bytes = encode_wft_closed_frame(&frame);
        assert!(decode_wft_closed_frame(&bytes[..bytes.len() - 1]).is_none());

        // What follows a closed task: the server closing the run wins over the retry count.
        let closing = WftClosedFrame { closes_run: true, failures_after: 0, ..transient.clone() };
        let back = decode_wft_closed_frame(&encode_wft_closed_frame(&closing)).unwrap();
        assert_eq!(back.retry(), WftRetry::NoRetry);
        assert_eq!(transient.retry(), WftRetry::Transient);
        assert_eq!(WftClosedFrame { failures_after: 0, ..transient }.retry(), WftRetry::Ordinary);

        for at in [Some(StickyChangeAt::AfterTurn), Some(StickyChangeAt::BeforeStep), None] {
            let change = StickyChangeFrame {
                root_id: 9,
                branch_id: 2,
                seq: 17,
                at,
                queue: "worker-sticky".to_string(),
            };
            let body = encode_sticky_change_frame(&change);
            assert_eq!(decode_sticky_change_frame(&body), Some(change));
            assert!(decode_sticky_change_frame(&body[..body.len() - 1]).is_none());
        }
    }

    fn edit_child(edit: impl FnOnce(&mut StartChildWorkflowExecutionCommandAttributes)) -> Command {
        let mut command = start_child("child-1");
        if let Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(attrs)) =
            command.attributes.as_mut()
        {
            edit(attrs);
        }
        command
    }

    fn continue_as_new(
        edit: impl FnOnce(&mut ContinueAsNewWorkflowExecutionCommandAttributes),
    ) -> Command {
        let mut attrs = ContinueAsNewWorkflowExecutionCommandAttributes::default();
        edit(&mut attrs);
        cmd(
            COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
            command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs),
        )
    }

    // A child's and a continue-as-new run's start attributes are checked with the rules a start
    // request is checked with (`request_validation`), worded as Temporal's command validator
    // words them (`service/history/api/command_attr_validator.go`,
    // `ValidateStartChildExecutionAttributes`, `ValidateContinueAsNewWorkflowExecutionAttributes`).
    #[test]
    fn child_and_continue_as_new_commands_follow_the_start_rules() {
        // `backoff.ValidateSchedule`, which the start request applies too.
        let bad_cron = edit_child(|a| a.cron_schedule = "every tuesday".to_string());
        let f = failed(validate_commands(&[bad_cron], &mut ctx()));
        assert_eq!(f.cause, CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES);
        assert_eq!(
            f.detail,
            "invalid CronSchedule on StartChildWorkflowExecutionCommand: invalid CronSchedule.. WorkflowId=child-1 WorkflowType=child Namespace=default"
        );
        let good_cron = edit_child(|a| a.cron_schedule = "0 * * * *".to_string());
        assert!(validate_commands(&[good_cron], &mut ctx()).is_ok());

        // The retry policy rule of a start request, timeout types in either spelling.
        let enum_name = edit_child(|a| {
            a.retry_policy = Some(RetryPolicy {
                non_retryable_error_types: vec!["TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT".to_string()],
                ..Default::default()
            })
        });
        assert!(validate_commands(&[enum_name], &mut ctx()).is_ok());
        let unknown = continue_as_new(|a| {
            a.retry_policy = Some(RetryPolicy {
                non_retryable_error_types: vec!["TemporalTimeout:Sometime".to_string()],
                ..Default::default()
            })
        });
        let f = failed(validate_commands(&[unknown], &mut ctx()));
        assert_eq!(f.cause, CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES);
        assert_eq!(
            f.detail,
            "invalid WorkflowRetryPolicy on ContinueAsNewWorkflowExecutionCommand: Invalid timeout type value: Sometime.. WorkflowType=wf TaskQueue=tq"
        );

        // An empty task queue name is the current run's; a given one is checked as given.
        assert!(validate_commands(&[continue_as_new(|_| {})], &mut ctx()).is_ok());
        let reserved = continue_as_new(|a| {
            a.task_queue = Some(TaskQueue {
                name: "/_sys/tq".to_string(),
                ..Default::default()
            })
        });
        let f = failed(validate_commands(&[reserved], &mut ctx()));
        assert_eq!(
            f.detail,
            "error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: task queue name cannot start with reserved prefix /_sys/. WorkflowType=wf TaskQueue=/_sys/tq"
        );
        let sticky_normal_name = edit_child(|a| {
            a.task_queue = Some(TaskQueue {
                name: "sticky".to_string(),
                kind: TASK_QUEUE_KIND_STICKY,
                normal_name: "n".repeat(MAX_ID_LENGTH + 1),
            })
        });
        let f = failed(validate_commands(&[sticky_normal_name], &mut ctx()));
        assert_eq!(
            f.detail,
            "invalid TaskQueue on StartChildWorkflowExecutionCommand: taskQueue length exceeds limit. WorkflowId=child-1 WorkflowType=child Namespace=default TaskQueue=sticky"
        );
    }

    // A run id is valid in the forms a request may use: Go's `uuid.Validate` forms and Flux's
    // own fork run ids, which a workflow learns from its history and may signal or cancel.
    #[test]
    fn external_commands_accept_every_run_id_a_request_accepts() {
        let signal_run = |run_id: &str| {
            let mut command = signal_external("target");
            if let Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a)) =
                command.attributes.as_mut()
            {
                a.execution.as_mut().unwrap().run_id = run_id.to_string();
            }
            command
        };
        for run_id in [
            "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "{6ba7b810-9dad-11d1-80b4-00c04fd430c8}",
            "urn:uuid:6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "6ba7b8109dad11d180b400c04fd430c8",
            "branch-3",
        ] {
            assert!(
                validate_commands(&[signal_run(run_id)], &mut ctx()).is_ok(),
                "{run_id}"
            );
        }
        let f = failed(validate_commands(&[signal_run("not-a-run")], &mut ctx()));
        assert_eq!(f.cause, CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES);
        assert!(f.detail.starts_with("Invalid RunId set on SignalExternalWorkflowExecutionCommand."));
    }
}

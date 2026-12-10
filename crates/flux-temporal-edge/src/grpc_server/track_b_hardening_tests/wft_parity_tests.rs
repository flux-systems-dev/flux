//! Workflow task lifecycle parity with Temporal. Every expected event sequence, status code and
//! message below is what a Temporal 1.32 dev server recorded for the same request sequence
//! (the scripted scenarios of the 4 December 2026 differential run), unless a comment names
//! the Temporal source it is taken from instead.

use super::*;

const NS: &str = "default";

const STARTED: i32 = EVENT_TYPE_WORKFLOW_EXECUTION_STARTED;
const WFT_SCHEDULED: i32 = EVENT_TYPE_WORKFLOW_TASK_SCHEDULED;
const WFT_STARTED: i32 = EVENT_TYPE_WORKFLOW_TASK_STARTED;
const WFT_COMPLETED: i32 = EVENT_TYPE_WORKFLOW_TASK_COMPLETED;
const WFT_TIMED_OUT: i32 = EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT;
const WFT_FAILED: i32 = EVENT_TYPE_WORKFLOW_TASK_FAILED;
const TIMER_STARTED: i32 = EVENT_TYPE_TIMER_STARTED;
const SIGNALED: i32 = EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED;
const CANCEL_REQUESTED: i32 = EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED;
const COMPLETED: i32 = EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED;

/// A call that Temporal answers at once must not wait for a workflow task; a held task in
/// these tests would otherwise keep it for the 10 s task timeout.
const PROMPT: Duration = Duration::from_secs(3);

fn queue(name: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    }
}

async fn edge(tag: &str, seed: u64) -> (ScopedTestDir, ShardEdgeHandle, FluxTemporalClient) {
    let dir = ScopedTestDir::new(tag);
    let (handle, _addr, client) = spawn_test_edge(seed, dir.0.clone(), ShardConfig::default()).await;
    (dir, handle, client)
}

async fn start(
    cli: &mut FluxTemporalClient,
    workflow_id: &str,
    task_queue: &str,
    task_timeout_ms: Option<u64>,
) -> WorkflowExecution {
    let resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: workflow_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: Some(queue(task_queue)),
            workflow_task_timeout: task_timeout_ms.map(ProtoDuration::from_millis),
            request_id: format!("start-{workflow_id}"),
            identity: "starter".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    WorkflowExecution {
        workflow_id: workflow_id.to_string(),
        run_id: resp.run_id,
    }
}

async fn poll(cli: &mut FluxTemporalClient, task_queue: &str) -> PollWorkflowTaskQueueResponse {
    let task = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue(task_queue)),
            identity: "worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!task.task_token.is_empty(), "a workflow task was expected on {task_queue}");
    task
}

async fn respond(
    cli: &mut FluxTemporalClient,
    task: &PollWorkflowTaskQueueResponse,
    commands: Vec<Command>,
) -> Result<RespondWorkflowTaskCompletedResponse, Status> {
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: task.task_token.clone(),
        commands,
        identity: "worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
}

async fn respond_sticky(
    cli: &mut FluxTemporalClient,
    task: &PollWorkflowTaskQueueResponse,
    commands: Vec<Command>,
    sticky_queue: &str,
    normal_queue: &str,
) {
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: task.task_token.clone(),
        commands,
        identity: "worker".to_string(),
        namespace: NS.to_string(),
        sticky_attributes: Some(StickyExecutionAttributes {
            worker_task_queue: Some(TaskQueue {
                name: sticky_queue.to_string(),
                kind: TASK_QUEUE_KIND_STICKY,
                normal_name: normal_queue.to_string(),
            }),
            schedule_to_start_timeout: Some(ProtoDuration::from_millis(5_000)),
        }),
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn fail_task(cli: &mut FluxTemporalClient, task: &PollWorkflowTaskQueueResponse, cause: i32) {
    cli.call_unary::<RespondWorkflowTaskFailedRequest, RespondWorkflowTaskFailedResponse>(
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
        RespondWorkflowTaskFailedRequest {
            task_token: task.task_token.clone(),
            cause,
            failure: Some(Failure {
                message: "worker could not replay".to_string(),
                ..Default::default()
            }),
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn signal(cli: &mut FluxTemporalClient, execution: &WorkflowExecution, name: &str) {
    let call = cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(execution.clone()),
        signal_name: name.to_string(),
        identity: "signaller".to_string(),
        ..Default::default()
    });
    tokio::time::timeout(PROMPT, call)
        .await
        .expect("SignalWorkflowExecution must not wait for a workflow task")
        .unwrap();
}

async fn history(cli: &mut FluxTemporalClient, execution: &WorkflowExecution) -> Vec<HistoryEvent> {
    cli.get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
        namespace: NS.to_string(),
        execution: Some(execution.clone()),
        ..Default::default()
    })
    .await
    .unwrap()
    .history
    .unwrap()
    .events
}

fn types(events: &[HistoryEvent]) -> Vec<i32> {
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event.event_id, i as i64 + 1, "event ids are consecutive from 1");
    }
    events.iter().map(|e| e.event_type).collect()
}

fn scheduled_attempt(event: &HistoryEvent) -> i32 {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => a.attempt,
        other => panic!("not a WorkflowTaskScheduled event: {other:?}"),
    }
}

/// `(name, kind, normal_name)` of a `WorkflowTaskScheduled` event's task queue.
fn scheduled_queue(event: &HistoryEvent) -> (String, i32, String) {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => {
            let tq = a.task_queue.clone().unwrap_or_default();
            (tq.name, tq.kind, tq.normal_name)
        }
        other => panic!("not a WorkflowTaskScheduled event: {other:?}"),
    }
}

fn normal_queue(name: &str) -> (String, i32, String) {
    (name.to_string(), TASK_QUEUE_KIND_NORMAL, String::new())
}

fn failed_attrs(event: &HistoryEvent) -> &WorkflowTaskFailedEventAttributes {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a)) => a,
        other => panic!("not a WorkflowTaskFailed event: {other:?}"),
    }
}

fn timed_out_attrs(event: &HistoryEvent) -> &WorkflowTaskTimedOutEventAttributes {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskTimedOutEventAttributes(a)) => a,
        other => panic!("not a WorkflowTaskTimedOut event: {other:?}"),
    }
}

fn start_timer(id: &str, seconds: u64) -> Command {
    Command {
        command_type: COMMAND_TYPE_START_TIMER,
        attributes: Some(command::Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: id.to_string(),
                start_to_fire_timeout: Some(ProtoDuration::from_millis(seconds * 1_000)),
            },
        )),
        ..Default::default()
    }
}

fn cancel_timer(id: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_CANCEL_TIMER,
        attributes: Some(command::Attributes::CancelTimerCommandAttributes(
            CancelTimerCommandAttributes {
                timer_id: id.to_string(),
            },
        )),
        ..Default::default()
    }
}

fn schedule_activity(id: &str, task_queue: &str, start_to_close_ms: Option<u64>) -> Command {
    Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: id.to_string(),
                activity_type: Some(ActivityType {
                    name: "scripted".to_string(),
                }),
                task_queue: Some(queue(task_queue)),
                start_to_close_timeout: start_to_close_ms.map(ProtoDuration::from_millis),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn complete_workflow() -> Command {
    Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes { result: None },
        )),
        ..Default::default()
    }
}

// Scripted scenario `signal_buffered_while_a_task_is_out`.
#[tokio::test]
async fn signal_during_a_started_task_is_recorded_at_once_and_written_after_the_task() {
    let (_dir, _handle, mut cli) = edge("wft_signal_buffered", 0x5167_0001).await;
    let execution = start(&mut cli, "sig-buffered", "sig-buffered-tq", None).await;
    let task = poll(&mut cli, "sig-buffered-tq").await;

    signal(&mut cli, &execution, "during-task").await;
    // Buffered behind the started task: not in history until the task ends.
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED]
    );

    // The answer to the task that was out stays valid.
    respond(&mut cli, &task, vec![start_timer("t1", 300)]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED, WFT_SCHEDULED]
    );

    let second = poll(&mut cli, "sig-buffered-tq").await;
    assert_eq!(second.attempt, 1);
    assert_eq!((second.previous_started_event_id, second.started_event_id), (3, 8));
    assert_eq!(
        types(&second.history.as_ref().unwrap().events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED,
            WFT_SCHEDULED, WFT_STARTED
        ]
    );
    respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED,
            WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, COMPLETED
        ]
    );
}

// `oracle/repro/calls_that_wait_for_a_workflow_task.py`: Temporal answers in 0.00 s.
#[tokio::test]
async fn cancel_request_during_a_started_task_returns_at_once() {
    let (_dir, _handle, mut cli) = edge("wft_cancel_buffered", 0x5167_0002).await;
    let execution = start(&mut cli, "cancel-buffered", "cancel-buffered-tq", None).await;
    let task = poll(&mut cli, "cancel-buffered-tq").await;

    let call = cli.request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(execution.clone()),
        identity: "canceller".to_string(),
        request_id: "cancel-1".to_string(),
        ..Default::default()
    });
    tokio::time::timeout(PROMPT, call)
        .await
        .expect("RequestCancelWorkflowExecution must not wait for a workflow task")
        .unwrap();

    respond(&mut cli, &task, vec![start_timer("t1", 300)]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, CANCEL_REQUESTED,
            WFT_SCHEDULED
        ]
    );
}

// Scripted scenario `completion_with_an_unread_signal`.
#[tokio::test]
async fn closing_the_run_with_an_unread_signal_is_an_unhandled_command() {
    let (_dir, _handle, mut cli) = edge("wft_unhandled", 0x5167_0003).await;
    let execution = start(&mut cli, "unhandled", "unhandled-tq", None).await;
    let task = poll(&mut cli, "unhandled-tq").await;
    signal(&mut cli, &execution, "arrived-late").await;

    let refused = respond(&mut cli, &task, vec![complete_workflow()]).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(refused.message(), "UnhandledCommand");

    // The task is failed, the signal is flushed after it, and a new first attempt is scheduled.
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, WFT_SCHEDULED]
    );
    let failed = failed_attrs(&events[3]);
    assert_eq!(failed.cause, 1, "WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND");
    assert_eq!((failed.scheduled_event_id, failed.started_event_id), (2, 3));
    assert_eq!(failed.failure.as_ref().unwrap().message, "UnhandledCommand");
    assert_eq!(scheduled_attempt(&events[5]), 1);

    let second = poll(&mut cli, "unhandled-tq").await;
    assert_eq!(second.attempt, 1);
    assert_eq!(second.started_event_id, 7);
    assert_eq!(
        types(&second.history.as_ref().unwrap().events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, WFT_SCHEDULED, WFT_STARTED]
    );
    respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, COMPLETED
        ]
    );
}

// With no task out, a signal is an ordinary event: before the first poll and between a
// completion and the next poll, with and without a sticky queue. The first task is scheduled
// with the run, so a signal before the first poll follows its `WorkflowTaskScheduled` (scripted
// scenario `signal_request_id_is_deduplicated`: `Started, WFTScheduled, Signaled, WFTStarted`).
#[tokio::test]
async fn signal_with_no_task_out_is_written_in_arrival_order() {
    let (_dir, _handle, mut cli) = edge("wft_signal_plain", 0x5167_0004).await;
    for sticky in [false, true] {
        let tq = format!("sig-plain-{sticky}");
        let execution = start(&mut cli, &format!("sig-plain-{sticky}"), &tq, None).await;
        signal(&mut cli, &execution, "before-first-poll").await;
        let first = poll(&mut cli, &tq).await;
        assert_eq!(
            types(&first.history.as_ref().unwrap().events),
            [STARTED, WFT_SCHEDULED, SIGNALED, WFT_STARTED]
        );
        if sticky {
            respond_sticky(&mut cli, &first, vec![start_timer("t1", 300)], "sig-plain-sticky", &tq)
                .await;
        } else {
            respond(&mut cli, &first, vec![start_timer("t1", 300)]).await.unwrap();
        }
        signal(&mut cli, &execution, "between-tasks").await;
        let second = poll(&mut cli, &tq).await;
        assert_eq!((second.previous_started_event_id, second.started_event_id), (4, 9));
        respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();
        assert_eq!(
            types(&history(&mut cli, &execution).await),
            [
                STARTED, WFT_SCHEDULED, SIGNALED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED,
                SIGNALED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, COMPLETED
            ]
        );
    }
}

// Scripted scenarios `two_timers_with_one_id`, `cancel_of_a_timer_that_was_never_started`,
// `two_activities_with_one_id`, `activity_with_no_timeout_at_all`.
#[tokio::test]
async fn invalid_commands_fail_the_workflow_task_with_temporals_cause_and_message() {
    let (_dir, _handle, mut cli) = edge("wft_invalid_commands", 0x5167_0005).await;
    let cases: [(&str, Vec<Command>, i32, &str); 4] = [
        (
            "dup-timer",
            vec![start_timer("dup", 5), start_timer("dup", 5)],
            12,
            "StartTimerDuplicateId: invalid history builder state for action: add-timer-started-event, TimerID: dup",
        ),
        (
            "ghost-timer",
            vec![cancel_timer("ghost")],
            5,
            "BadCancelTimerAttributes: invalid history builder state for action: add-timer-canceled-event, TimerID: ghost",
        ),
        (
            "dup-activity",
            vec![
                schedule_activity("same", "invalid-acts", Some(10_000)),
                schedule_activity("same", "invalid-acts", Some(10_000)),
            ],
            22,
            "ScheduleActivityDuplicateId: invalid history builder state for action: add-activitytask-scheduled-event, ActivityID: same",
        ),
        (
            "no-timeout",
            vec![schedule_activity("a1", "invalid-acts", None)],
            2,
            "BadScheduleActivityAttributes: a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=a1 ActivityType=scripted",
        ),
    ];
    for (name, commands, cause, message) in cases {
        let tq = format!("invalid-{name}");
        let execution = start(&mut cli, &format!("invalid-{name}"), &tq, None).await;
        let task = poll(&mut cli, &tq).await;
        let refused = respond(&mut cli, &task, commands).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{name}");
        assert_eq!(refused.message(), message, "{name}");

        // Nothing of the refused batch is applied; the task is recorded as failed and retried.
        let second = poll(&mut cli, &tq).await;
        assert_eq!(second.attempt, 2, "{name}");
        assert_eq!(second.started_event_id, 6, "{name}");
        respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();
        let events = history(&mut cli, &execution).await;
        assert_eq!(
            types(&events),
            [
                STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, WFT_SCHEDULED, WFT_STARTED,
                WFT_COMPLETED, COMPLETED
            ],
            "{name}"
        );
        let failed = failed_attrs(&events[3]);
        assert_eq!(failed.cause, cause, "{name}");
        assert_eq!(failed.failure.as_ref().unwrap().message, message, "{name}");
        assert_eq!(failed.identity, "worker", "{name}");
        assert_eq!(scheduled_attempt(&events[4]), 2, "{name}");
    }
}

// Scripted scenario `command_after_the_closing_command`: Temporal refuses the answer without
// failing the task, which then times out.
#[tokio::test]
async fn a_command_after_the_closing_command_is_refused_and_the_task_stays_started() {
    let (_dir, handle, mut cli) = edge("wft_bad_sequence", 0x5167_0006).await;
    let execution = start(&mut cli, "bad-sequence", "bad-sequence-tq", None).await;
    let task = poll(&mut cli, "bad-sequence-tq").await;

    let refused = respond(&mut cli, &task, vec![complete_workflow(), start_timer("late", 1)])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused.message(),
        "invalid command sequence: [CompleteWorkflowExecution, StartTimer], command CompleteWorkflowExecution must be the last command."
    );
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED]
    );

    assert_eq!(handle.advance_lease_clock_ms(DEFAULT_WFT_LEASE_MS + 500).await, 1);
    let second = poll(&mut cli, "bad-sequence-tq").await;
    assert_eq!(second.attempt, 2);
    respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, COMPLETED
        ]
    );
}

// Scripted scenario `workflow_task_timeout_then_second_attempt`.
#[tokio::test]
async fn a_task_that_times_out_is_recorded_and_the_next_one_is_attempt_two() {
    let (_dir, handle, mut cli) = edge("wft_timeout", 0x5167_0007).await;
    let execution = start(&mut cli, "wft-timeout", "wft-timeout-tq", Some(1_000)).await;

    // A task that is scheduled and not yet taken is already in history and in Describe.
    assert_eq!(types(&history(&mut cli, &execution).await), [STARTED, WFT_SCHEDULED]);
    let described = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: Some(execution.clone()),
        })
        .await
        .unwrap();
    let pending = described.pending_workflow_task.expect("pending_workflow_task");
    assert_eq!((pending.state, pending.attempt), (1, 1), "SCHEDULED, first attempt");

    let abandoned = poll(&mut cli, "wft-timeout-tq").await;
    assert_eq!(handle.advance_lease_clock_ms(1_500).await, 1);

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, WFT_SCHEDULED]
    );
    let timed_out = timed_out_attrs(&events[3]);
    assert_eq!((timed_out.scheduled_event_id, timed_out.started_event_id), (2, 3));
    assert_eq!(timed_out.timeout_type, TIMEOUT_TYPE_START_TO_CLOSE);
    assert_eq!(scheduled_attempt(&events[4]), 2);
    let described = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: Some(execution.clone()),
        })
        .await
        .unwrap();
    assert_eq!(described.pending_workflow_task.unwrap().attempt, 2);

    let second = poll(&mut cli, "wft-timeout-tq").await;
    assert_eq!(second.attempt, 2);
    assert_eq!((second.previous_started_event_id, second.started_event_id), (0, 6));
    respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();

    let late = respond(&mut cli, &abandoned, vec![complete_workflow()]).await.unwrap_err();
    assert_eq!(late.code(), Code::NotFound);

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, COMPLETED
        ]
    );
    assert_eq!(scheduled_attempt(&events[4]), 2);
}

// Temporal writes events for a first attempt only (`workflow_task_state_machine.go`,
// `AddWorkflowTaskTimedOutEvent` / `failWorkflowTask`): a retried task is transient, and the
// task that finally completes carries the attempt it completed on.
#[tokio::test]
async fn repeated_timeouts_leave_one_event_and_the_completing_attempt_number() {
    let (_dir, handle, mut cli) = edge("wft_transient", 0x5167_0008).await;
    let execution = start(&mut cli, "wft-transient", "wft-transient-tq", Some(1_000)).await;
    for attempt in 1..=2 {
        let task = poll(&mut cli, "wft-transient-tq").await;
        assert_eq!(task.attempt, attempt);
        assert_eq!(handle.advance_lease_clock_ms(1_500).await, 1);
    }
    let third = poll(&mut cli, "wft-transient-tq").await;
    assert_eq!(third.attempt, 3);
    respond(&mut cli, &third, vec![complete_workflow()]).await.unwrap();

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, COMPLETED
        ]
    );
    assert_eq!(scheduled_attempt(&events[1]), 1);
    assert_eq!(scheduled_attempt(&events[4]), 3);
}

// Scripted scenario `workflow_task_failed_by_the_worker`, then the same after a restart: what
// the journal holds must rebuild the same history.
#[tokio::test]
async fn a_task_failed_by_the_worker_is_recorded_with_its_cause_and_survives_recovery() {
    let (dir, _handle, mut cli) = edge("wft_failed", 0x5167_0009).await;
    let execution = start(&mut cli, "wft-failed", "wft-failed-tq", None).await;
    let first = poll(&mut cli, "wft-failed-tq").await;
    fail_task(&mut cli, &first, 24).await;

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, WFT_SCHEDULED]
    );
    let failed = failed_attrs(&events[3]);
    assert_eq!(failed.cause, 24, "WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR");
    assert_eq!((failed.scheduled_event_id, failed.started_event_id), (2, 3));
    assert_eq!(failed.failure.as_ref().unwrap().message, "worker could not replay");
    assert_eq!(failed.identity, "worker");
    assert_eq!(scheduled_attempt(&events[4]), 2);

    let mut replayed = HashMap::new();
    let mut latest = HashMap::new();
    let mut runs = HashMap::new();
    let _journal =
        MetaJournal::open_and_replay(&dir.0, 0, 0, &mut replayed, &mut latest, &mut runs).unwrap();
    let root_id = runs.get(&execution.run_id).unwrap().0;
    let meta = replayed.get(&root_id).unwrap();
    assert_eq!(meta.wft_attempt(0, 1), 2, "the retry count is journaled");
    let recorded = &meta.recorded_wft_failures[&(0, 1)];
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].cause, 24);
    assert_eq!(
        recorded[0].failure.as_ref().unwrap().message,
        "worker could not replay"
    );
}

// Temporal's `failWorkflowTask`: a sticky task's failure clears stickiness and is not counted,
// so the retry on the normal queue is a first attempt again and its failure is recorded too.
#[tokio::test]
async fn a_sticky_tasks_timeout_gets_one_ordinary_retry_before_becoming_transient() {
    let (_dir, handle, mut cli) = edge("wft_sticky_retry", 0x5167_000A).await;
    let execution = start(&mut cli, "sticky-retry", "sticky-retry-tq", Some(1_000)).await;
    let first = poll(&mut cli, "sticky-retry-tq").await;
    respond_sticky(
        &mut cli,
        &first,
        vec![start_timer("t1", 300)],
        "sticky-retry-worker",
        "sticky-retry-tq",
    )
    .await;
    signal(&mut cli, &execution, "wake").await;

    for expected_attempt in [1, 1, 2] {
        let task = poll(&mut cli, "sticky-retry-tq").await;
        assert_eq!(task.attempt, expected_attempt);
        assert_eq!(handle.advance_lease_clock_ms(1_500).await, 1);
    }
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED,
            WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT,
            WFT_SCHEDULED
        ]
    );
    assert_eq!(scheduled_attempt(&events[9]), 1);
    assert_eq!(scheduled_attempt(&events[12]), 3);
    // The task the signal scheduled went to the sticky queue; its failure cleared it.
    assert_eq!(
        scheduled_queue(&events[6]),
        ("sticky-retry-worker".to_string(), TASK_QUEUE_KIND_STICKY, "sticky-retry-tq".to_string())
    );
    assert_eq!(scheduled_queue(&events[9]), normal_queue("sticky-retry-tq"));
    assert_eq!(scheduled_queue(&events[12]), normal_queue("sticky-retry-tq"));
}

// A signal that arrives while a retried (transient) task is out is flushed when that task
// ends, and the task scheduled after it is an ordinary first attempt
// (`AddWorkflowTaskScheduledEvent`: "this workflow task cannot be a transient").
#[tokio::test]
async fn a_signal_behind_a_failing_task_resets_the_attempt() {
    let (_dir, handle, mut cli) = edge("wft_signal_resets", 0x5167_000B).await;
    let execution = start(&mut cli, "sig-resets", "sig-resets-tq", Some(1_000)).await;
    let first = poll(&mut cli, "sig-resets-tq").await;
    assert_eq!(first.attempt, 1);
    assert_eq!(handle.advance_lease_clock_ms(1_500).await, 1);

    let second = poll(&mut cli, "sig-resets-tq").await;
    assert_eq!(second.attempt, 2);
    signal(&mut cli, &execution, "during-retry").await;
    assert_eq!(handle.advance_lease_clock_ms(1_500).await, 1);

    let third = poll(&mut cli, "sig-resets-tq").await;
    assert_eq!(third.attempt, 1);
    respond(&mut cli, &third, vec![complete_workflow()]).await.unwrap();
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_TIMED_OUT, SIGNALED, WFT_SCHEDULED,
            WFT_STARTED, WFT_COMPLETED, COMPLETED
        ]
    );
    assert_eq!(scheduled_attempt(&events[5]), 1);
}

// Temporal's `respondworkflowtaskcompleted/api.go`: `force_create_new_workflow_task` writes
// `WorkflowTaskCompleted` and a new `WorkflowTaskScheduled` / `Started` at once, and with
// `return_new_workflow_task` the new task is the response, carrying only the events after
// `previous_started_event_id`. SDKs keep a task alive this way while local activities run
// (sdk-go `TestLocalActivityRetryBehavior` asserts this event sequence).
#[tokio::test]
async fn a_heartbeat_completion_returns_the_next_task_with_only_the_new_events() {
    let (_dir, _handle, mut cli) = edge("wft_heartbeat", 0x5167_000C).await;
    let execution = start(&mut cli, "heartbeat", "heartbeat-tq", None).await;
    let first = poll(&mut cli, "heartbeat-tq").await;

    let heartbeat = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: first.task_token.clone(),
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            force_create_new_workflow_task: true,
            return_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let second = heartbeat.workflow_task.expect("the next task is returned with the response");
    assert_eq!((second.previous_started_event_id, second.started_event_id), (3, 6));
    assert_eq!(second.attempt, 1);
    assert_eq!(second.workflow_execution.as_ref(), Some(&execution));
    let new_events = &second.history.as_ref().unwrap().events;
    assert_eq!(
        new_events.iter().map(|e| (e.event_id, e.event_type)).collect::<Vec<_>>(),
        [(4, WFT_COMPLETED), (5, WFT_SCHEDULED), (6, WFT_STARTED)]
    );
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, WFT_SCHEDULED, WFT_STARTED]
    );

    // Without `return_new_workflow_task` the forced task goes through the queue instead.
    let third_via_queue = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: second.task_token.clone(),
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            force_create_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(third_via_queue.workflow_task.is_none());
    let third = poll(&mut cli, "heartbeat-tq").await;
    assert_eq!((third.previous_started_event_id, third.started_event_id), (6, 9));

    respond(&mut cli, &third, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, COMPLETED
        ]
    );
}

fn update_request(execution: &WorkflowExecution, update_id: &str) -> UpdateWorkflowExecutionRequest {
    UpdateWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(execution.clone()),
        wait_policy: Some(UpdateWaitPolicy {
            lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
        }),
        request: Some(UpdateRequest {
            meta: Some(UpdateMeta {
                update_id: update_id.to_string(),
                identity: "updater".to_string(),
            }),
            input: Some(UpdateInput {
                header: None,
                name: "bump".to_string(),
                args: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

// sdk-go `TestUpdateRejected` and its siblings start the workflow with a one hour start
// delay and then send an update. Temporal (`api/updateworkflow/api.go`) creates a speculative
// workflow task for it at once; if the worker rejects the update, that task leaves nothing
// behind and the delayed first task is still to come (sdk-rust
// `cached_run_replays_other_workers_first_task_after_discarded_first_task`).
#[tokio::test]
async fn an_update_during_a_start_delay_gets_a_task_at_once_and_a_rejection_leaves_no_history() {
    let (_dir, _handle, mut cli) = edge("wft_update_delay", 0x5167_000D).await;
    let resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: "update-delay".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: Some(queue("update-delay-tq")),
            workflow_start_delay: Some(ProtoDuration::from_millis(3_600_000)),
            request_id: "start-update-delay".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let execution = WorkflowExecution {
        workflow_id: "update-delay".to_string(),
        run_id: resp.run_id,
    };
    // The first task is not scheduled before the delay ends.
    assert_eq!(types(&history(&mut cli, &execution).await), [STARTED]);

    let mut updater = cli.clone();
    let request = update_request(&execution, "upd-rejected");
    let rejected = tokio::spawn(async move { updater.update_workflow_execution(request).await });

    let poll_now = cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
        namespace: NS.to_string(),
        task_queue: Some(queue("update-delay-tq")),
        identity: "worker".to_string(),
        ..Default::default()
    });
    let task = tokio::time::timeout(PROMPT, poll_now)
        .await
        .expect("an update must get a workflow task although the first task is delayed")
        .unwrap();
    assert_eq!(task.messages.len(), 1);
    assert_eq!(task.messages[0].protocol_instance_id, "upd-rejected");
    assert_eq!(
        types(&task.history.as_ref().unwrap().events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED]
    );

    let rejection = UpdateRejection {
        rejected_request_message_id: task.messages[0].id.clone(),
        rejected_request_sequencing_event_id: 0,
        rejected_request: None,
        failure: Some(Failure {
            message: "no such update".to_string(),
            ..Default::default()
        }),
    };
    let answer = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: task.task_token.clone(),
            messages: vec![ProtocolMessage {
                id: "upd-rejected/reject".to_string(),
                protocol_instance_id: "upd-rejected".to_string(),
                sequencing_id: None,
                body: Some(ProtoAny {
                    type_url: TYPE_URL_UPDATE_REJECTION.to_string(),
                    value: rejection.encode_to_vec(),
                }),
            }],
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            return_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(answer.workflow_task.is_none());
    assert_eq!(answer.reset_history_event_id, 0);
    let outcome = rejected.await.unwrap().unwrap().outcome.unwrap();
    assert_eq!(outcome.failure_ref().unwrap().message, "no such update");

    // No trace of the speculative task, and the first task is still held back.
    assert_eq!(types(&history(&mut cli, &execution).await), [STARTED]);
    let described = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: Some(execution.clone()),
        })
        .await
        .unwrap();
    assert!(described.pending_workflow_task.is_none());

    // An update the worker accepts makes the task an ordinary one: the run has started.
    let mut updater = cli.clone();
    let request = update_request(&execution, "upd-accepted");
    let accepted = tokio::spawn(async move { updater.update_workflow_execution(request).await });
    let poll_now = cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
        namespace: NS.to_string(),
        task_queue: Some(queue("update-delay-tq")),
        identity: "worker".to_string(),
        ..Default::default()
    });
    let task = tokio::time::timeout(PROMPT, poll_now)
        .await
        .expect("the second update must get a workflow task too")
        .unwrap();
    assert_eq!(task.messages.len(), 1);
    let request_message = &task.messages[0];
    let acceptance = UpdateAcceptance {
        accepted_request_message_id: request_message.id.clone(),
        accepted_request_sequencing_event_id: 2,
        accepted_request: None,
    };
    let response = UpdateResponse {
        meta: Some(UpdateMeta {
            update_id: "upd-accepted".to_string(),
            identity: "worker".to_string(),
        }),
        outcome: Some(UpdateOutcome::from_success(None)),
    };
    let message = |suffix: &str, type_url: &str, value: Vec<u8>| ProtocolMessage {
        id: format!("upd-accepted/{suffix}"),
        protocol_instance_id: "upd-accepted".to_string(),
        sequencing_id: None,
        body: Some(ProtoAny {
            type_url: type_url.to_string(),
            value,
        }),
    };
    let protocol_command = |suffix: &str| Command {
        command_type: COMMAND_TYPE_PROTOCOL_MESSAGE,
        attributes: Some(command::Attributes::ProtocolMessageCommandAttributes(
            ProtocolMessageCommandAttributes {
                message_id: format!("upd-accepted/{suffix}"),
            },
        )),
        ..Default::default()
    };
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: task.task_token.clone(),
        commands: vec![protocol_command("accept"), protocol_command("complete")],
        messages: vec![
            message("accept", TYPE_URL_UPDATE_ACCEPTANCE, acceptance.encode_to_vec()),
            message("complete", TYPE_URL_UPDATE_RESPONSE, response.encode_to_vec()),
        ],
        identity: "worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(accepted.await.unwrap().unwrap().outcome.is_some());
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED
        ]
    );
}

// An activity result is an event like a signal: Temporal accepts it at once, buffers it while
// a workflow task is started and writes it after that task's events. A cancel request the
// task sends for the activity is still recorded, ahead of the buffered result
// (`mutable_state_impl.go`, `AddActivityTaskCancelRequestedEvent`).
#[tokio::test]
async fn an_activity_result_during_a_started_task_returns_at_once_and_is_written_after_it() {
    let (_dir, _handle, mut cli) = edge("wft_activity_buffered", 0x5167_000E).await;
    let execution = start(&mut cli, "act-buffered", "act-buffered-tq", None).await;
    let first = poll(&mut cli, "act-buffered-tq").await;
    respond(
        &mut cli,
        &first,
        vec![schedule_activity("a1", "act-buffered-tq", Some(60_000))],
    )
    .await
    .unwrap();
    let activity = cli
        .poll_activity_task(PollActivityTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(queue("act-buffered-tq")),
            identity: "activity-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(activity.activity_id, "a1");

    signal(&mut cli, &execution, "wake").await;
    let second = poll(&mut cli, "act-buffered-tq").await;
    let complete = cli.respond_activity_task_completed(RespondActivityTaskCompletedRequest {
        task_token: activity.task_token.clone(),
        result: Some(Payloads::from_single_bytes(b"\"done\"".to_vec())),
        identity: "activity-worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    });
    tokio::time::timeout(PROMPT, complete)
        .await
        .expect("RespondActivityTaskCompleted must not wait for a workflow task")
        .unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            SIGNALED,
            WFT_SCHEDULED,
            WFT_STARTED
        ]
    );

    let cancel_activity = Command {
        command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
        attributes: Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(
            RequestCancelActivityTaskCommandAttributes {
                scheduled_event_id: 5,
            },
        )),
        ..Default::default()
    };
    respond(&mut cli, &second, vec![cancel_activity]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            SIGNALED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
            EVENT_TYPE_ACTIVITY_TASK_STARTED,
            EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
            WFT_SCHEDULED
        ]
    );

    let third = poll(&mut cli, "act-buffered-tq").await;
    assert_eq!((third.previous_started_event_id, third.started_event_id), (8, 14));
    respond(&mut cli, &third, vec![complete_workflow()]).await.unwrap();
}

async fn terminate(cli: &mut FluxTemporalClient, execution: &WorkflowExecution) {
    cli.terminate_workflow_execution(TerminateWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(execution.clone()),
        reason: "scripted".to_string(),
        identity: "operator".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
}

// What a closed history shows of the workflow task that was pending when the server closed
// the run. Scripted scenarios `answer_with_a_task_token_that_is_not_one` (scheduled, never
// started) and `two_activities_with_one_id` (terminated while a failed task's retry was
// pending); a started task is failed with FORCE_CLOSE_COMMAND first
// (`service/history/workflow/util.go`, `TerminateWorkflow`).
#[tokio::test]
async fn terminating_a_run_leaves_its_pending_workflow_task_in_history() {
    let (_dir, _handle, mut cli) = edge("wft_terminate", 0x5167_000F).await;
    let terminated = EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED;

    let scheduled = start(&mut cli, "term-scheduled", "term-scheduled-tq", None).await;
    terminate(&mut cli, &scheduled).await;
    assert_eq!(
        types(&history(&mut cli, &scheduled).await),
        [STARTED, WFT_SCHEDULED, terminated]
    );

    let started = start(&mut cli, "term-started", "term-started-tq", None).await;
    let task = poll(&mut cli, "term-started-tq").await;
    signal(&mut cli, &started, "during-task").await;
    terminate(&mut cli, &started).await;
    let events = history(&mut cli, &started).await;
    assert_eq!(
        types(&events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, terminated]
    );
    let failed = failed_attrs(&events[3]);
    assert_eq!(failed.cause, 17, "WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND");
    assert_eq!(failed.identity, "history-service");
    assert!(failed.failure.is_none());
    let late = respond(&mut cli, &task, vec![complete_workflow()]).await.unwrap_err();
    assert_eq!(late.code(), Code::NotFound);

    let retrying = start(&mut cli, "term-retrying", "term-retrying-tq", None).await;
    let task = poll(&mut cli, "term-retrying-tq").await;
    respond(&mut cli, &task, vec![start_timer("dup", 5), start_timer("dup", 5)])
        .await
        .unwrap_err();
    terminate(&mut cli, &retrying).await;
    assert_eq!(
        types(&history(&mut cli, &retrying).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, terminated]
    );

    // A signal does not schedule a task while the transient retry is pending
    // (`api/signal_workflow_util.go`), and the retry's `WorkflowTaskScheduled` is written only
    // when it starts (`AddWorkflowTaskStartedEvent`), so the terminated run shows neither.
    let signalled = start(&mut cli, "term-signalled", "term-signalled-tq", None).await;
    let task = poll(&mut cli, "term-signalled-tq").await;
    respond(&mut cli, &task, vec![start_timer("dup", 5), start_timer("dup", 5)])
        .await
        .unwrap_err();
    signal(&mut cli, &signalled, "after-failure").await;
    terminate(&mut cli, &signalled).await;
    assert_eq!(
        types(&history(&mut cli, &signalled).await),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, terminated]
    );

    let resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: "term-delayed".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: Some(queue("term-delayed-tq")),
            workflow_start_delay: Some(ProtoDuration::from_millis(3_600_000)),
            request_id: "start-term-delayed".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let delayed = WorkflowExecution {
        workflow_id: "term-delayed".to_string(),
        run_id: resp.run_id,
    };
    terminate(&mut cli, &delayed).await;
    assert_eq!(types(&history(&mut cli, &delayed).await), [STARTED, terminated]);
}

async fn signal_with_request_id(
    cli: &mut FluxTemporalClient,
    execution: &WorkflowExecution,
    name: &str,
    request_id: &str,
) {
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(execution.clone()),
        signal_name: name.to_string(),
        identity: "signaller".to_string(),
        request_id: request_id.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
}

// Temporal writes `WorkflowTaskScheduled` when it schedules the task
// (`workflow_task_state_machine.go`, `AddWorkflowTaskScheduledEvent`), so events recorded before
// the task starts come after it. Scripted scenario `signal_request_id_is_deduplicated`, as
// Temporal recorded it: `Started, WFTScheduled, Signaled, WFTStarted, WFTCompleted, Completed`.
#[tokio::test]
async fn a_workflow_task_is_written_where_it_was_scheduled() {
    let (_dir, _handle, mut cli) = edge("wft_scheduled_position", 0x5167_0010).await;

    let deduplicated = start(&mut cli, "sched-dedup", "sched-dedup-tq", None).await;
    for _ in 0..2 {
        signal_with_request_id(&mut cli, &deduplicated, "once", "fixed-signal-request").await;
    }
    assert_eq!(
        types(&history(&mut cli, &deduplicated).await),
        [STARTED, WFT_SCHEDULED, SIGNALED]
    );
    let task = poll(&mut cli, "sched-dedup-tq").await;
    assert_eq!(task.started_event_id, 4);
    respond(&mut cli, &task, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &deduplicated).await),
        [STARTED, WFT_SCHEDULED, SIGNALED, WFT_STARTED, WFT_COMPLETED, COMPLETED]
    );

    // Between tasks: the first signal schedules the task, the second only waits for it.
    let idle = start(&mut cli, "sched-idle", "sched-idle-tq", None).await;
    let first = poll(&mut cli, "sched-idle-tq").await;
    respond(&mut cli, &first, vec![start_timer("t1", 300)]).await.unwrap();
    signal(&mut cli, &idle, "a").await;
    signal(&mut cli, &idle, "b").await;
    let second = poll(&mut cli, "sched-idle-tq").await;
    assert_eq!((second.previous_started_event_id, second.started_event_id), (3, 9));
    assert_eq!(
        types(&second.history.as_ref().unwrap().events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED,
            WFT_SCHEDULED, SIGNALED, WFT_STARTED
        ]
    );
    respond(&mut cli, &second, vec![complete_workflow()]).await.unwrap();

    // Events buffered behind a started task are flushed together when it completes, and only
    // then is the next task scheduled (`AddWorkflowTaskScheduledEvent` flushes the buffer first).
    let buffered = start(&mut cli, "sched-buffered", "sched-buffered-tq", None).await;
    let first = poll(&mut cli, "sched-buffered-tq").await;
    signal(&mut cli, &buffered, "a").await;
    signal(&mut cli, &buffered, "b").await;
    respond(&mut cli, &first, vec![start_timer("t1", 300)]).await.unwrap();
    signal(&mut cli, &buffered, "c").await;
    assert_eq!(
        types(&history(&mut cli, &buffered).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED, SIGNALED,
            WFT_SCHEDULED, SIGNALED
        ]
    );
}

// A task its worker fails is followed by the events buffered behind it and then by its retry,
// an ordinary first attempt because it has new events to show (`respondworkflowtaskfailed` adds
// `WorkflowTaskFailed`, then `AddWorkflowTaskScheduledEvent` flushes the buffer and resets the
// attempt). A signal after that waits for the retry like any other event.
#[tokio::test]
async fn the_retry_of_a_failed_task_is_scheduled_after_the_events_it_flushes() {
    let (_dir, _handle, mut cli) = edge("wft_retry_position", 0x5167_0011).await;
    let execution = start(&mut cli, "retry-position", "retry-position-tq", None).await;
    let first = poll(&mut cli, "retry-position-tq").await;
    signal(&mut cli, &execution, "during-task").await;
    fail_task(&mut cli, &first, 24).await;
    signal(&mut cli, &execution, "after-failure").await;
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, WFT_SCHEDULED, SIGNALED]
    );
    assert_eq!(scheduled_attempt(&events[5]), 1);

    let retry = poll(&mut cli, "retry-position-tq").await;
    assert_eq!((retry.attempt, retry.started_event_id), (1, 8));
    respond(&mut cli, &retry, vec![complete_workflow()]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, SIGNALED, WFT_SCHEDULED, SIGNALED,
            WFT_STARTED, WFT_COMPLETED, COMPLETED
        ]
    );
}

// Timers that expire together fire in one transaction on Temporal, which schedules one task
// after all of them (`timer_queue_active_task_executor.go`, `executeUserTimerTimeoutTask`).
#[tokio::test]
async fn timers_that_fire_together_schedule_one_task_after_all_of_them() {
    let (_dir, handle, mut cli) = edge("wft_timers_together", 0x5167_0012).await;
    let execution = start(&mut cli, "timers-together", "timers-together-tq", None).await;
    let first = poll(&mut cli, "timers-together-tq").await;
    respond(&mut cli, &first, vec![start_timer("t1", 1), start_timer("t2", 1)])
        .await
        .unwrap();
    assert_eq!(handle.advance_lease_clock_ms(1_500).await, 2);
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            TIMER_STARTED,
            TIMER_STARTED,
            EVENT_TYPE_TIMER_FIRED,
            EVENT_TYPE_TIMER_FIRED,
            WFT_SCHEDULED
        ]
    );
}

async fn reset_sticky(cli: &mut FluxTemporalClient, execution: &WorkflowExecution) {
    cli.call_unary::<ResetStickyTaskQueueRequest, ResetStickyTaskQueueResponse>(
        "/temporal.api.workflowservice.v1.WorkflowService/ResetStickyTaskQueue",
        ResetStickyTaskQueueRequest {
            namespace: NS.to_string(),
            execution: Some(execution.clone()),
        },
    )
    .await
    .unwrap();
}

// `MutableState.CurrentTaskQueue`: a task scheduled while the run is sticky is written with the
// sticky queue, kind STICKY and the run's queue as `normal_name` (scripted scenarios
// `sticky_queue_gets_only_the_new_events` and `sticky_timeout_falls_back_to_the_normal_queue`,
// where the event stays sticky although a normal-queue poller took the task). A completion
// without sticky attributes clears it (`respondworkflowtaskcompleted/api.go`,
// `ClearStickyTaskQueue(StickyClearForCacheDisabled)`), and so does `ResetStickyTaskQueue`.
// The journal must rebuild the same queues.
#[tokio::test]
async fn a_task_scheduled_while_the_run_is_sticky_is_written_with_the_sticky_queue() {
    let (dir, _handle, mut cli) = edge("wft_sticky_kind", 0x5167_0013).await;
    let tq = "sticky-kind-tq";
    let sticky = (
        "sticky-kind-worker".to_string(),
        TASK_QUEUE_KIND_STICKY,
        tq.to_string(),
    );
    let execution = start(&mut cli, "sticky-kind", tq, None).await;

    let first = poll(&mut cli, tq).await;
    respond_sticky(&mut cli, &first, vec![start_timer("t1", 300)], "sticky-kind-worker", tq).await;
    signal(&mut cli, &execution, "while-sticky").await;
    let events = history(&mut cli, &execution).await;
    assert_eq!(types(&events)[6], WFT_SCHEDULED);
    assert_eq!(scheduled_queue(&events[1]), normal_queue(tq));
    assert_eq!(scheduled_queue(&events[6]), sticky);

    // Completed without sticky attributes: the next task goes to the normal queue.
    let second = poll(&mut cli, tq).await;
    respond(&mut cli, &second, vec![start_timer("t2", 300)]).await.unwrap();
    signal(&mut cli, &execution, "cache-off").await;
    let events = history(&mut cli, &execution).await;
    assert_eq!(types(&events)[11], WFT_SCHEDULED);
    assert_eq!(scheduled_queue(&events[11]), normal_queue(tq));

    // Sticky again, then the worker evicts the run while it is idle.
    let third = poll(&mut cli, tq).await;
    respond_sticky(&mut cli, &third, vec![start_timer("t3", 300)], "sticky-kind-worker", tq).await;
    reset_sticky(&mut cli, &execution).await;
    signal(&mut cli, &execution, "after-eviction").await;
    let fourth = poll(&mut cli, tq).await;
    respond_sticky(&mut cli, &fourth, vec![start_timer("t4", 300)], "sticky-kind-worker", tq).await;
    signal(&mut cli, &execution, "sticky-again").await;
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events)[12..],
        [
            WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED, WFT_SCHEDULED, WFT_STARTED,
            WFT_COMPLETED, TIMER_STARTED, SIGNALED, WFT_SCHEDULED
        ]
    );
    assert_eq!(scheduled_queue(&events[16]), normal_queue(tq));
    assert_eq!(scheduled_queue(&events[21]), sticky);

    let mut replayed = HashMap::new();
    let mut latest = HashMap::new();
    let mut runs = HashMap::new();
    let _journal =
        MetaJournal::open_and_replay(&dir.0, 0, 0, &mut replayed, &mut latest, &mut runs).unwrap();
    let root_id = runs.get(&execution.run_id).unwrap().0;
    let meta = replayed.get(&root_id).unwrap();
    let mut after_turn: Vec<_> = meta.sticky_after_turn.iter().collect();
    after_turn.sort();
    assert_eq!(
        after_turn.iter().map(|(_, q)| q.as_str()).collect::<Vec<_>>(),
        ["sticky-kind-worker", "", "sticky-kind-worker", "sticky-kind-worker"]
    );
    assert_eq!(meta.sticky_before_step.values().collect::<Vec<_>>(), [""]);
    assert_eq!(meta.rendered_sticky_queue(0), "sticky-kind-worker");
    assert_eq!(meta.sticky_queue(0), "sticky-kind-worker");
}

fn update_message<'a>(task: &'a PollWorkflowTaskQueueResponse, update_id: &str) -> &'a ProtocolMessage {
    assert_eq!(task.messages.len(), 1, "the task carries the update request");
    let message = &task.messages[0];
    assert_eq!(message.protocol_instance_id, update_id);
    message
}

fn spawn_update(
    cli: &FluxTemporalClient,
    execution: &WorkflowExecution,
    update_id: &str,
) -> tokio::task::JoinHandle<Result<UpdateWorkflowExecutionResponse, Status>> {
    let mut updater = cli.clone();
    let request = update_request(execution, update_id);
    tokio::spawn(async move { updater.update_workflow_execution(request).await })
}

fn rejection_message(request: &ProtocolMessage, update_id: &str) -> ProtocolMessage {
    let rejection = UpdateRejection {
        rejected_request_message_id: request.id.clone(),
        rejected_request_sequencing_event_id: 0,
        rejected_request: None,
        failure: Some(Failure {
            message: "nope".to_string(),
            ..Default::default()
        }),
    };
    ProtocolMessage {
        id: format!("{update_id}/reject"),
        protocol_instance_id: update_id.to_string(),
        sequencing_id: None,
        body: Some(ProtoAny {
            type_url: TYPE_URL_UPDATE_REJECTION.to_string(),
            value: rejection.encode_to_vec(),
        }),
    }
}

// sdk-rust `update_tests::cached_run_replays_other_workers_first_task_after_discarded_first_task`
// (hung on Flux) at the protocol level: an update during a start delay gets a speculative task,
// the caching worker rejects it from its sticky queue, and the first persisted task must still
// reach another worker on the normal queue once the delay ends, with a full history; after a
// signal the caching worker gets the whole history again.
#[tokio::test]
async fn the_first_task_still_arrives_when_the_delay_ends_after_a_discarded_speculative_task() {
    const DELAY_MS: u64 = 1_200;
    let (_dir, _handle, mut cli) = edge("wft_rust_discarded_first", 0x5167_0020).await;
    let tq = "rust-discarded-tq";
    let resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: "rust-discarded".to_string(),
            workflow_type: Some(WorkflowType {
                name: "delayed".to_string(),
            }),
            task_queue: Some(queue(tq)),
            workflow_start_delay: Some(ProtoDuration::from_millis(DELAY_MS)),
            request_id: "start-rust-discarded".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let started_at = tokio::time::Instant::now();
    let execution = WorkflowExecution {
        workflow_id: "rust-discarded".to_string(),
        run_id: resp.run_id,
    };

    let update = spawn_update(&cli, &execution, "upd");
    let speculative = tokio::time::timeout(PROMPT, poll(&mut cli, tq))
        .await
        .expect("the update gets a task during the delay");
    let request = update_message(&speculative, "upd").clone();
    let answer = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: speculative.task_token.clone(),
            messages: vec![rejection_message(&request, "upd")],
            identity: "caching-worker".to_string(),
            namespace: NS.to_string(),
            sticky_attributes: Some(StickyExecutionAttributes {
                worker_task_queue: Some(TaskQueue {
                    name: "rust-caching-worker".to_string(),
                    kind: TASK_QUEUE_KIND_STICKY,
                    normal_name: tq.to_string(),
                }),
                schedule_to_start_timeout: Some(ProtoDuration::from_millis(1_000)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(answer.workflow_task.is_none());
    let outcome = update.await.unwrap().unwrap().outcome.unwrap();
    assert_eq!(outcome.failure_ref().unwrap().message, "nope");
    assert_eq!(types(&history(&mut cli, &execution).await), [STARTED]);

    // The other worker polls the normal queue and gets the first task once the delay is over.
    let first = tokio::time::timeout(
        Duration::from_millis(DELAY_MS) + PROMPT,
        poll(&mut cli, tq),
    )
    .await
    .expect("the first task must be dispatched when the start delay ends");
    assert!(started_at.elapsed() >= Duration::from_millis(DELAY_MS - 100));
    assert_eq!(first.attempt, 1);
    assert!(first.messages.is_empty());
    assert_eq!((first.previous_started_event_id, first.started_event_id), (0, 3));
    assert_eq!(
        types(&first.history.as_ref().unwrap().events),
        [STARTED, WFT_SCHEDULED, WFT_STARTED]
    );
    respond(&mut cli, &first, vec![start_timer("1", 3_600)]).await.unwrap();

    signal(&mut cli, &execution, "sig").await;
    let last = poll(&mut cli, tq).await;
    assert_eq!((last.previous_started_event_id, last.started_event_id), (3, 8));
    assert_eq!(
        types(&last.history.as_ref().unwrap().events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, SIGNALED,
            WFT_SCHEDULED, WFT_STARTED
        ]
    );
    respond(&mut cli, &last, vec![complete_workflow()]).await.unwrap();
}

// sdk-python `test_unfinished_update_handler` waits for a `WorkflowTaskFailed` whose failure the
// worker wrote ("[TMPRL1102] Workflow finished while update handlers are still running"). A task
// the worker fails keeps the update it carried (`update/abort_reason.go`: an explicit
// RespondWorkflowTaskFailed does not abort it), so the retry delivers it again
// (`recordworkflowtaskstarted`: `updateRegistry.Send(ctx, includeAlreadySent = true, ..)`).
#[tokio::test]
async fn a_task_failed_over_an_unfinished_update_handler_is_recorded_and_the_update_is_sent_again() {
    const UNFINISHED: &str = "[TMPRL1102] Workflow finished while update handlers are still running. This may have interrupted work that the update handler was doing.";
    let (_dir, _handle, mut cli) = edge("wft_python_unfinished", 0x5167_0021).await;
    let tq = "python-unfinished-tq";
    let execution = start(&mut cli, "python-unfinished", tq, None).await;
    let first = poll(&mut cli, tq).await;
    respond(&mut cli, &first, vec![start_timer("t1", 300)]).await.unwrap();
    let update = spawn_update(&cli, &execution, "my-update");
    let delivering = poll(&mut cli, tq).await;
    update_message(&delivering, "my-update");
    cli.call_unary::<RespondWorkflowTaskFailedRequest, RespondWorkflowTaskFailedResponse>(
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
        RespondWorkflowTaskFailedRequest {
            task_token: delivering.task_token.clone(),
            cause: 14, // WORKFLOW_WORKER_UNHANDLED_FAILURE
            failure: Some(Failure {
                message: UNFINISHED.to_string(),
                ..Default::default()
            }),
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // A speculative task that fails is written in full (`AddWorkflowTaskFailedEvent`).
    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, WFT_SCHEDULED,
            WFT_STARTED, WFT_FAILED, WFT_SCHEDULED
        ]
    );
    let failed = failed_attrs(&events[7]);
    assert_eq!(failed.cause, 14);
    assert_eq!(failed.failure.as_ref().unwrap().message, UNFINISHED);

    let retry = poll(&mut cli, tq).await;
    assert_eq!(retry.attempt, 2);
    update_message(&retry, "my-update");
    update.abort();
}

// sdk-go `TestNonDeterminismFailureCauseCommandNotFound`: a worker that hits non-determinism on a
// task carrying an update fails the run without answering the update. Temporal completes the task
// (an admitted update does not block a close: `respondworkflowtaskcompleted/api.go`,
// `hasBufferedEventsOrMessages := ms.HasBufferedEvents()`, the update check is commented out) and
// aborts the update with NOT_FOUND (`update/abort_reason.go`, `AbortReasonWorkflowCompleted`).
#[tokio::test]
async fn failing_the_run_with_an_unanswered_update_is_accepted() {
    const NDE: &str = "[TMPRL1100] During replay, a matching Timer command was expected in history event position 8. However, the replayed code did not produce that.";
    let (_dir, _handle, mut cli) = edge("wft_go_nde", 0x5167_0022).await;
    let tq = "go-nde-tq";
    let execution = start(&mut cli, "go-nde", tq, None).await;
    let first = poll(&mut cli, tq).await;
    let marker = Command {
        command_type: COMMAND_TYPE_RECORD_MARKER,
        attributes: Some(command::Attributes::RecordMarkerCommandAttributes(
            RecordMarkerCommandAttributes {
                marker_name: "SideEffect".to_string(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    respond(&mut cli, &first, vec![marker, start_timer("8", 999 * 3_600)])
        .await
        .unwrap();

    let update = spawn_update(&cli, &execution, "wait-for-wft-completion");
    let second = poll(&mut cli, tq).await;
    update_message(&second, "wait-for-wft-completion");
    let fail_run = Command {
        command_type: COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::FailWorkflowExecutionCommandAttributes(
            FailWorkflowExecutionCommandAttributes {
                failure: Some(Failure {
                    message: NDE.to_string(),
                    ..Default::default()
                }),
            },
        )),
        ..Default::default()
    };
    respond(&mut cli, &second, vec![fail_run])
        .await
        .expect("an unanswered update must not block closing the run");

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events)[6..],
        [
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
        ]
    );
    match events[9].attributes.as_ref() {
        Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
            assert_eq!(a.failure.as_ref().unwrap().message, NDE);
        }
        other => panic!("not a WorkflowExecutionFailed event: {other:?}"),
    }
    let aborted = tokio::time::timeout(PROMPT, update)
        .await
        .expect("the update is answered when the run closes")
        .unwrap()
        .unwrap_err();
    assert_eq!(aborted.code(), Code::NotFound);
}

// Temporal rejects an update a worker was sent and did not answer when it completes the task
// without closing the run (`workflow_task_completed_handler.go`, `rejectUnprocessedUpdates`;
// `update/errors_failures.go`, `unprocessedUpdateFailure`), instead of sending it again forever.
#[tokio::test]
async fn an_update_the_worker_did_not_answer_is_rejected_when_the_task_completes() {
    let (_dir, _handle, mut cli) = edge("wft_unprocessed_update", 0x5167_0023).await;
    let tq = "unprocessed-update-tq";
    let execution = start(&mut cli, "unprocessed-update", tq, None).await;
    let first = poll(&mut cli, tq).await;
    respond(&mut cli, &first, vec![start_timer("t1", 300)]).await.unwrap();

    let update = spawn_update(&cli, &execution, "ignored");
    let second = poll(&mut cli, tq).await;
    update_message(&second, "ignored");
    respond(&mut cli, &second, vec![start_timer("t2", 300)]).await.unwrap();

    let outcome = tokio::time::timeout(PROMPT, update)
        .await
        .expect("the ignored update is answered when the task completes")
        .unwrap()
        .unwrap()
        .outcome
        .unwrap();
    let failure = outcome.failure_ref().unwrap();
    assert_eq!(
        failure.message,
        "Workflow Update is rejected because it wasn't processed by worker. Probably, Workflow Update is not supported by the worker."
    );
    assert_eq!(failure.source, "Server");
    match failure.failure_info.as_ref() {
        Some(failure::FailureInfo::ApplicationFailureInfo(info)) => {
            assert_eq!(info.r#type, "UnprocessedUpdate");
            assert!(info.non_retryable);
        }
        other => panic!("not an application failure: {other:?}"),
    }
    // No task is created to deliver it again.
    assert_eq!(
        types(&history(&mut cli, &execution).await),
        [
            STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_COMPLETED, TIMER_STARTED, WFT_SCHEDULED,
            WFT_STARTED, WFT_COMPLETED, TIMER_STARTED
        ]
    );
}

// Temporal hands out the retry of a task its worker failed at once: `respondworkflowtaskfailed`
// returns `CreateWorkflowTask: true` and the transfer task it generates has no delay
// (`task_generator.go`, `GenerateScheduleWorkflowTaskTasks`). Whatever the cause, the worker is
// not made to wait (Flux used to hold the retry back by 1 s doubling to 10 s).
#[tokio::test]
async fn a_task_the_worker_fails_is_handed_out_again_at_once() {
    const AT_ONCE: Duration = Duration::from_millis(500);
    let (_dir, _handle, mut cli) = edge("wft_failed_retry_at_once", 0x5167_0024).await;
    // NON_DETERMINISTIC_ERROR, WORKFLOW_WORKER_UNHANDLED_FAILURE, BAD_SCHEDULE_ACTIVITY_ATTRIBUTES.
    for cause in [24, 14, 2] {
        let tq = format!("retry-at-once-{cause}");
        let execution = start(&mut cli, &format!("retry-at-once-{cause}"), &tq, None).await;
        let first = poll(&mut cli, &tq).await;
        fail_task(&mut cli, &first, cause).await;
        let retry = tokio::time::timeout(AT_ONCE, poll(&mut cli, &tq))
            .await
            .unwrap_or_else(|_| panic!("the retry after cause {cause} must be dispatched at once"));
        assert_eq!(retry.attempt, 2, "cause {cause}");
        assert_eq!(retry.workflow_execution.as_ref(), Some(&execution));
        respond(&mut cli, &retry, vec![complete_workflow()]).await.unwrap();
    }
}


async fn bind_grpc() -> (String, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (url, listener)
}

fn start_serving(handle: &ShardEdgeHandle, url: &str, listener: TcpListener) {
    let svc = TemporalWorkflowServiceServer::from_shards_with_addr(vec![handle.clone()], url.to_string());
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
}

async fn wait_for(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..400 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

// The turn note (frame 35), the closed-task record (frame 36) and the sticky change (frame 37)
// are replicated journal state: a follower that takes over after the leader is cut off must
// render the same history, event for event, and hand out the pending retry as the old leader
// would have.

// Temporal refuses a child, signal or cancel command addressed to another namespace
// (`command_attr_validator.go`, `validateCrossNamespaceCall`; `system.enableCrossNamespaceCommands`
// is off by default) and fails the workflow task with the command's cause. Flux used to carry
// them out in the other namespace.
#[tokio::test]
async fn commands_addressed_to_another_namespace_fail_the_workflow_task() {
    let (_dir, _handle, mut cli) = edge("wft_cross_namespace", 0x5167_0025).await;
    let child = Command {
        command_type: COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::StartChildWorkflowExecutionCommandAttributes(
            StartChildWorkflowExecutionCommandAttributes {
                namespace: "another-namespace".to_string(),
                workflow_id: "child".to_string(),
                workflow_type: Some(WorkflowType {
                    name: "Child".to_string(),
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let signal_other = Command {
        command_type: COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
            SignalExternalWorkflowExecutionCommandAttributes {
                namespace: "another-namespace".to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "target".to_string(),
                    run_id: String::new(),
                }),
                signal_name: "sig".to_string(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    let cancel_other = Command {
        command_type: COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                RequestCancelExternalWorkflowExecutionCommandAttributes {
                    namespace: "another-namespace".to_string(),
                    workflow_id: "target".to_string(),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    let cases = [
        (child, 16, "BadStartChildExecutionAttributes"),
        (signal_other, 15, "BadSignalWorkflowExecutionAttributes"),
        (cancel_other, 10, "BadRequestCancelExternalWorkflowExecutionAttributes"),
    ];
    for (i, (command, cause, cause_name)) in cases.into_iter().enumerate() {
        let tq = format!("cross-ns-{i}");
        let execution = start(&mut cli, &format!("cross-ns-{i}"), &tq, None).await;
        let task = poll(&mut cli, &tq).await;
        let refused = respond(&mut cli, &task, vec![command]).await.unwrap_err();
        let message = format!("{cause_name}: cross namespace commands are not allowed");
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_eq!(refused.message(), message);
        let events = history(&mut cli, &execution).await;
        assert_eq!(
            types(&events),
            [STARTED, WFT_SCHEDULED, WFT_STARTED, WFT_FAILED, WFT_SCHEDULED]
        );
        let failed = failed_attrs(&events[3]);
        assert_eq!(failed.cause, cause);
        assert_eq!(failed.failure.as_ref().unwrap().message, message);
    }

    // The run's own namespace, named explicitly, is not another one.
    let own = start(&mut cli, "cross-ns-own", "cross-ns-own-tq", None).await;
    let task = poll(&mut cli, "cross-ns-own-tq").await;
    let signal_own = Command {
        command_type: COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
            SignalExternalWorkflowExecutionCommandAttributes {
                namespace: NS.to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "cross-ns-0".to_string(),
                    run_id: String::new(),
                }),
                signal_name: "sig".to_string(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    respond(&mut cli, &task, vec![signal_own]).await.unwrap();
    assert_eq!(
        types(&history(&mut cli, &own).await)[3..5],
        [WFT_COMPLETED, EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED]
    );
}

// Same-batch `ScheduleActivityTask` + `RequestCancelActivityTask` (`sdk-go`
// `TestCancelActivityImmediately`, `TestSessionCancelNDE`,
// `TestWaitForCancelWithDisconnectedContext`, `TestEventGroups_CancelInherits`, and
// `sdk-python` `test_workflow_cancel_activity[True]`): Temporal accepts both commands in one
// completion, writes `ActivityTaskScheduled`, `ActivityTaskCancelRequested`, and
// `ActivityTaskCanceled` (`"ACTIVITY_ID_NOT_STARTED"`), never dispatches the cancelled activity
// (eagerly or to pollers), and schedules the follow-up workflow task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_batch_schedule_and_cancel_activity_closes_immediately_and_preserves_event_groups() {
    use flux_proto::temporal::api::sdk::v1::event_group_marker;

    let (_dir, _handle, mut cli) = edge("wft_same_batch_act_cancel", 0x5167_0026).await;
    let tq = "same-batch-act-cancel-tq";
    let execution = start(&mut cli, "same-batch-act-cancel", tq, None).await;

    // Fail the first attempt first (`TestSessionCancelNDE`) so `WorkflowTaskFailed` shifts
    // `started_event_id` by three events (`WFT_SCHEDULED`, `WFT_STARTED`, `WFT_FAILED`).
    let first_attempt = poll(&mut cli, tq).await;
    let _: RespondWorkflowTaskFailedResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
            RespondWorkflowTaskFailedRequest {
                task_token: first_attempt.task_token,
                cause: 24, // WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
                failure: Some(Failure {
                    message: "transient panic".to_string(),
                    ..Default::default()
                }),
                identity: "worker".to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let wft = poll(&mut cli, tq).await;
    assert_eq!(wft.started_event_id, 6);
    // WFTCompleted = 7, Activity 1 Scheduled = 8, CancelRequested = 9, Activity 2 Scheduled = 10.
    let group_markers = vec![
        EventGroupMarker {
            variant: Some(event_group_marker::Variant::Label(event_group_marker::Label {
                id: "direct".to_string(),
                label: None,
            })),
        },
        EventGroupMarker {
            variant: Some(event_group_marker::Variant::Label(event_group_marker::Label {
                id: "scope".to_string(),
                label: None,
            })),
        },
    ];
    let sched_cancelled = Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: "1".to_string(),
                activity_type: Some(ActivityType {
                    name: "Prefix_ToUpperWithDelay".to_string(),
                }),
                task_queue: Some(queue(tq)),
                start_to_close_timeout: Some(ProtoDuration::from_millis(3_000)),
                request_eager_execution: true,
                ..Default::default()
            },
        )),
        event_group_markers: group_markers.clone(),
        ..Default::default()
    };
    let cancel_first = Command {
        command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
        attributes: Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(
            RequestCancelActivityTaskCommandAttributes {
                scheduled_event_id: 8,
            },
        )),
        event_group_markers: group_markers.clone(),
        ..Default::default()
    };
    let sched_kept = Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: "2".to_string(),
                activity_type: Some(ActivityType {
                    name: "Prefix_ToUpper".to_string(),
                }),
                task_queue: Some(queue(tq)),
                start_to_close_timeout: Some(ProtoDuration::from_millis(3_000)),
                request_eager_execution: true,
                ..Default::default()
            },
        )),
        ..Default::default()
    };

    let done = cli
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands: vec![sched_cancelled, cancel_first, sched_kept],
            identity: "worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Only the second activity may be handed out eagerly; the cancelled first one never starts.
    assert_eq!(done.activity_tasks.len(), 1);
    assert_eq!(done.activity_tasks[0].activity_id, "2");

    let events = history(&mut cli, &execution).await;
    assert_eq!(
        types(&events),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_FAILED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            EVENT_TYPE_ACTIVITY_TASK_CANCELED,
            WFT_SCHEDULED,
        ]
    );
    assert_eq!(events[7].event_group_markers, group_markers);
    assert_eq!(events[8].event_group_markers, group_markers);
    let Some(history_event::Attributes::ActivityTaskCanceledEventAttributes(ref canceled)) =
        events[10].attributes
    else {
        panic!("expected ActivityTaskCanceled at index 10");
    };
    assert_eq!(canceled.scheduled_event_id, 8);
    assert_eq!(canceled.latest_cancel_requested_event_id, 9);
    assert_eq!(canceled.started_event_id, 0);
    assert_eq!(canceled.identity, "worker");
    let detail_bytes = canceled
        .details
        .as_ref()
        .and_then(|p| p.payloads.first())
        .map(|p| p.data.as_slice())
        .unwrap_or_default();
    assert_eq!(detail_bytes, b"\"ACTIVITY_ID_NOT_STARTED\"");

    // Completing the kept activity and the follow-up workflow task closes cleanly.
    cli.respond_activity_task_completed(RespondActivityTaskCompletedRequest {
        task_token: done.activity_tasks[0].task_token.clone(),
        result: Some(Payloads::from_single_bytes(b"\"HELLO\"".to_vec())),
        identity: "worker".to_string(),
        namespace: NS.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    let final_wft = poll(&mut cli, tq).await;
    respond(&mut cli, &final_wft, vec![complete_workflow()])
        .await
        .unwrap();

    // Same-batch schedule + cancel + workflow close (`TestWaitForCancelWithDisconnectedContext`)
    // discards the buffered `ActivityTaskCanceled` and leaves zero pending activities on Describe.
    let tq_close = "same-batch-act-cancel-close-tq";
    let exec_close = start(&mut cli, "same-batch-act-cancel-close", tq_close, None).await;
    let close_wft = poll(&mut cli, tq_close).await;
    assert_eq!(close_wft.started_event_id, 3);
    respond(
        &mut cli,
        &close_wft,
        vec![
            Command {
                command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                    ScheduleActivityTaskCommandAttributes {
                        activity_id: "disc-1".to_string(),
                        activity_type: Some(ActivityType {
                            name: "Disconnected".to_string(),
                        }),
                        task_queue: Some(queue(tq_close)),
                        start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
            Command {
                command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
                attributes: Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(
                    RequestCancelActivityTaskCommandAttributes {
                        scheduled_event_id: 5,
                    },
                )),
                ..Default::default()
            },
            complete_workflow(),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        types(&history(&mut cli, &exec_close).await),
        [
            STARTED,
            WFT_SCHEDULED,
            WFT_STARTED,
            WFT_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
            COMPLETED,
        ]
    );
    let desc_close = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: Some(exec_close),
        })
        .await
        .unwrap();
    assert!(desc_close.pending_activities.is_empty());
}

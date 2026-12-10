//! In-process tests for `ResetWorkflowExecution`. Each drives a scripted worker over gRPC against
//! a single shard and asserts what a Temporal server does in the same situation; the expected
//! event sequences and messages are taken from Temporal's resetter and from the differential run.

use super::*;
use flux_proto::temporal::api::enums::v1::{
    ResetReapplyExcludeType, ResetReapplyType, WorkflowTaskFailedCause,
};
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

const NS: &str = "default";
const RESET_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution";

/// One shard, one workflow id and a hand-driven worker on one task queue.
struct Scenario {
    client: FluxTemporalClient,
    addr: std::net::SocketAddr,
    _handle: ShardEdgeHandle,
    _dir: ScopedTestDir,
    workflow_id: String,
    task_queue: String,
}

impl Scenario {
    async fn new(tag: &str, seed: u64) -> Self {
        Self::with_config(tag, seed, ShardConfig::default()).await
    }

    async fn with_config(tag: &str, seed: u64, cfg: ShardConfig) -> Self {
        let dir = ScopedTestDir::new(tag);
        let (handle, addr, client) = spawn_test_edge(seed, dir.0.clone(), cfg).await;
        Self {
            client,
            addr,
            _handle: handle,
            _dir: dir,
            workflow_id: format!("wf-{tag}"),
            task_queue: format!("tq-{tag}"),
        }
    }

    fn queue(&self) -> Option<TaskQueue> {
        named_queue(&self.task_queue)
    }

    /// A second connection, for a call that has to wait while this one drives the worker.
    async fn second_client(&self) -> FluxTemporalClient {
        FluxTemporalClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn poll_workflow_task_on(&mut self, task_queue: &str) -> PollWorkflowTaskQueueResponse {
        let task = self
            .client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: NS.to_string(),
                task_queue: named_queue(task_queue),
                identity: "reset-test-worker".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!task.task_token.is_empty(), "expected a workflow task on {task_queue}");
        task
    }

    async fn status_of(&mut self, workflow_id: &str, run_id: &str) -> i32 {
        self.client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: run_id.to_string(),
                }),
            })
            .await
            .unwrap()
            .workflow_execution_info
            .unwrap()
            .status
    }

    fn execution(&self, run_id: &str) -> Option<WorkflowExecution> {
        Some(WorkflowExecution {
            workflow_id: self.workflow_id.clone(),
            run_id: run_id.to_string(),
        })
    }

    async fn start(&mut self) -> String {
        self.start_with(StartWorkflowExecutionRequest::default()).await
    }

    async fn start_with(&mut self, extra: StartWorkflowExecutionRequest) -> String {
        let request_id = if extra.request_id.is_empty() {
            format!("start-{}", self.workflow_id)
        } else {
            extra.request_id.clone()
        };
        self.client
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_id: self.workflow_id.clone(),
                workflow_type: Some(WorkflowType {
                    name: "ResetWf".to_string(),
                }),
                task_queue: self.queue(),
                request_id,
                ..extra
            })
            .await
            .unwrap()
            .run_id
    }

    async fn poll_workflow_task(&mut self) -> PollWorkflowTaskQueueResponse {
        let task = self
            .client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: NS.to_string(),
                task_queue: self.queue(),
                identity: "reset-test-worker".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!task.task_token.is_empty(), "expected a workflow task");
        task
    }

    /// Poll without waiting for the long-poll to expire when nothing is due.
    async fn try_poll_workflow_task(&mut self) -> Option<PollWorkflowTaskQueueResponse> {
        let poll = self.client.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: self.queue(),
            identity: "reset-test-worker".to_string(),
            ..Default::default()
        });
        match tokio::time::timeout(Duration::from_millis(400), poll).await {
            Ok(Ok(task)) if !task.task_token.is_empty() => Some(task),
            _ => None,
        }
    }

    async fn complete_workflow_task(
        &mut self,
        task: &PollWorkflowTaskQueueResponse,
        commands: Vec<Command>,
    ) {
        self.respond_workflow_task(task, commands, Vec::new())
            .await
            .unwrap();
    }

    async fn respond_workflow_task(
        &mut self,
        task: &PollWorkflowTaskQueueResponse,
        commands: Vec<Command>,
        messages: Vec<ProtocolMessage>,
    ) -> Result<RespondWorkflowTaskCompletedResponse, Status> {
        self.client
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: task.task_token.clone(),
                commands,
                messages,
                identity: "reset-test-worker".to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            })
            .await
    }

    /// Poll the next workflow task and answer it with `commands`.
    async fn step(&mut self, commands: Vec<Command>) -> PollWorkflowTaskQueueResponse {
        let task = self.poll_workflow_task().await;
        self.complete_workflow_task(&task, commands).await;
        task
    }

    async fn poll_activity_task(&mut self) -> PollActivityTaskQueueResponse {
        let task = self
            .client
            .poll_activity_task(PollActivityTaskQueueRequest {
                namespace: NS.to_string(),
                task_queue: self.queue(),
                identity: "reset-test-worker".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!task.task_token.is_empty(), "expected an activity task");
        task
    }

    async fn complete_activity(&mut self, task: &PollActivityTaskQueueResponse, result: &str) {
        self.client
            .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
                task_token: task.task_token.clone(),
                result: Some(Payloads::from_single_bytes(result.as_bytes().to_vec())),
                identity: "reset-test-worker".to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    async fn signal(&mut self, run_id: &str, name: &str) {
        self.client
            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: self.execution(run_id),
                signal_name: name.to_string(),
                input: Some(Payloads::from_single_bytes(name.as_bytes().to_vec())),
                identity: "reset-test-client".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    async fn history(&mut self, run_id: &str) -> Vec<HistoryEvent> {
        self.client
            .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                namespace: NS.to_string(),
                execution: self.execution(run_id),
                ..Default::default()
            })
            .await
            .unwrap()
            .history
            .unwrap()
            .events
    }

    /// Read the history until it holds an event of `event_type`, which the shard records on its
    /// own clock (a timer firing, a child reporting).
    async fn history_once_it_has(&mut self, run_id: &str, event_type: i32) -> Vec<HistoryEvent> {
        for _ in 0..200 {
            let events = self.history(run_id).await;
            if events.iter().any(|e| e.event_type == event_type) {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("history of {run_id} never showed event type {event_type}");
    }

    async fn describe(&mut self, run_id: &str) -> WorkflowExecutionInfo {
        self.client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: self.execution(run_id),
            })
            .await
            .unwrap()
            .workflow_execution_info
            .unwrap()
    }

    fn reset_request(&self, run_id: &str, finish_event_id: i64) -> ws_v1::ResetWorkflowExecutionRequest {
        ws_v1::ResetWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: self.execution(run_id),
            reason: "reset by test".to_string(),
            workflow_task_finish_event_id: finish_event_id,
            request_id: format!("reset-{}-{finish_event_id}-{run_id}", self.workflow_id),
            identity: "reset-test-client".to_string(),
            ..Default::default()
        }
    }

    async fn reset_with(
        &mut self,
        req: ws_v1::ResetWorkflowExecutionRequest,
    ) -> Result<String, Status> {
        self.client
            .call_unary::<_, ws_v1::ResetWorkflowExecutionResponse>(RESET_PATH, req)
            .await
            .map(|resp| resp.run_id)
    }

    async fn reset(&mut self, run_id: &str, finish_event_id: i64) -> String {
        let req = self.reset_request(run_id, finish_event_id);
        self.reset_with(req).await.unwrap()
    }
}

fn named_queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    })
}

fn schedule_activity(activity_id: &str, task_queue: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: activity_id.to_string(),
                activity_type: Some(ActivityType {
                    name: "scripted".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: task_queue.to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                input: Some(Payloads::from_single_bytes(activity_id.as_bytes().to_vec())),
                start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn start_timer(timer_id: &str, fire_after_ms: u64) -> Command {
    Command {
        command_type: COMMAND_TYPE_START_TIMER,
        attributes: Some(command::Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: timer_id.to_string(),
                start_to_fire_timeout: Some(ProtoDuration::from_millis(fire_after_ms)),
            },
        )),
        ..Default::default()
    }
}

fn complete_workflow(result: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes {
                    result: Some(Payloads::from_single_bytes(result.as_bytes().to_vec())),
                },
            ),
        ),
        ..Default::default()
    }
}

fn event_types(events: &[HistoryEvent]) -> Vec<i32> {
    events.iter().map(|e| e.event_type).collect()
}

fn assert_ids_are_consecutive(events: &[HistoryEvent]) {
    for (idx, ev) in events.iter().enumerate() {
        assert_eq!(ev.event_id, idx as i64 + 1, "event ids must be 1..n without gaps");
    }
}

fn started_attrs(events: &[HistoryEvent]) -> &WorkflowExecutionStartedEventAttributes {
    match events[0].attributes.as_ref() {
        Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) => a,
        other => panic!("first event is not WorkflowExecutionStarted: {other:?}"),
    }
}

/// The `WorkflowTaskFailed` events with cause `RESET_WORKFLOW`, in order.
fn reset_markers(events: &[HistoryEvent]) -> Vec<&WorkflowTaskFailedEventAttributes> {
    events
        .iter()
        .filter_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a))
                if a.cause == WorkflowTaskFailedCause::ResetWorkflow as i32 =>
            {
                Some(a)
            }
            _ => None,
        })
        .collect()
}

fn signal_names(events: &[HistoryEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(a)) => {
                Some(a.signal_name.clone())
            }
            _ => None,
        })
        .collect()
}

/// Run the two-task workflow the differential scenario uses: one activity, then complete.
async fn run_activity_workflow(sc: &mut Scenario) -> String {
    let run_id = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("a1", &tq)]).await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "a1-result").await;
    sc.step(vec![complete_workflow("done")]).await;
    run_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_to_the_first_workflow_task_copies_history_and_marks_the_reset() {
    // Differential scenario `test_reset_to_the_first_workflow_task`. Temporal's new run:
    // Started, WFT Scheduled, WFT Started, WFT Failed(RESET_WORKFLOW), WFT Scheduled, ...
    let mut sc = Scenario::new("reset_first_wft", 9701).await;
    let base_run = run_activity_workflow(&mut sc).await;
    let base_events = sc.history(&base_run).await;
    assert_eq!(
        event_types(&base_events),
        vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            EVENT_TYPE_ACTIVITY_TASK_STARTED,
            EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
        ]
    );

    let new_run = sc.reset(&base_run, 4).await;
    assert_ne!(new_run, base_run);

    // Before any worker polls: the copied prefix, the marker and a new task.
    let pending = sc.history(&new_run).await;
    assert_ids_are_consecutive(&pending);
    assert_eq!(
        event_types(&pending),
        vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    // Events 1 to 3 are the base run's own, unchanged.
    assert_eq!(pending[..3], base_events[..3]);
    let markers = reset_markers(&pending);
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].base_run_id, base_run);
    assert_eq!(markers[0].new_run_id, new_run);
    assert_eq!(markers[0].scheduled_event_id, 2);
    assert_eq!(markers[0].started_event_id, 3);
    assert_eq!(markers[0].identity, "history-service");
    let failure = markers[0].failure.as_ref().unwrap();
    assert_eq!(failure.message, "reset by test");
    assert!(matches!(
        failure.failure_info,
        Some(failure::FailureInfo::ResetWorkflowFailureInfo(_))
    ));

    // SDKs seed workflow randomness from `original_execution_run_id` and reseed from the
    // marker's `new_run_id`, so the first must still name the base run.
    let started = started_attrs(&pending);
    assert_eq!(started.original_execution_run_id, base_run);
    assert_eq!(started.first_execution_run_id, base_run);

    // The worker is handed the whole history and no completed task precedes this one.
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, new_run);
    assert_eq!(task.previous_started_event_id, 0);
    assert_eq!(task.started_event_id, 6);
    assert_eq!(task.attempt, 1);
    sc.complete_workflow_task(&task, vec![complete_workflow("after reset")])
        .await;

    let finished = sc.history(&new_run).await;
    assert_ids_are_consecutive(&finished);
    assert_eq!(
        event_types(&finished),
        vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
        ]
    );
    // The activity ran once, in the base run; the reset did not hand it out again.
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    // The base run had already closed, so the reset left it as it was.
    assert_eq!(
        sc.describe(&base_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    assert_eq!(sc.history(&base_run).await, base_events);
    // The workflow id now names the new run.
    assert_eq!(
        sc.describe("").await.execution.unwrap().run_id,
        new_run,
        "an id-only call must reach the run the reset created"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_refuses_an_event_that_is_not_a_workflow_task_boundary() {
    // Differential scenario `test_reset_to_an_event_that_is_not_a_task_boundary`, with the
    // messages Temporal answered, plus the other positions of a two-task history.
    let mut sc = Scenario::new("reset_boundary", 9702).await;
    let base_run = run_activity_workflow(&mut sc).await;
    let out_of_range = "Workflow task finish ID must be > 1 && <= workflow last event ID.";
    let boundary = |id: i64| {
        format!("StateRebuilder unable to Rebuild mutable state to event ID: {id}, version: 0, this event must be at the boundary")
    };
    let no_task = |id: i64| {
        format!("Can only reset workflow to event ID in range [WorkflowTaskScheduled +1, WorkflowTaskStarted + 1]: {id}")
    };
    let refused: Vec<(i64, String)> = vec![
        (0, out_of_range.to_string()),
        (1, out_of_range.to_string()),
        // Event 1 shares a batch with the first WorkflowTaskScheduled.
        (2, boundary(1)),
        // Event 4 (WorkflowTaskCompleted) shares a batch with the command event after it.
        (5, boundary(4)),
        // After event 5 no workflow task is pending.
        (6, no_task(6)),
        (7, boundary(6)),
        (8, boundary(7)),
        (11, boundary(10)),
        (12, out_of_range.to_string()),
        (99, out_of_range.to_string()),
    ];
    for (event_id, message) in refused {
        let req = sc.reset_request(&base_run, event_id);
        let err = sc
            .reset_with(req)
            .await
            .expect_err("reset to a non-boundary event must be refused");
        assert_eq!(err.code(), Code::InvalidArgument, "event {event_id}");
        assert_eq!(err.message(), message, "event {event_id}");
    }
    // A refused reset changes nothing.
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, base_run);
    assert_eq!(sc.history(&base_run).await.len(), 11);
}

fn terminated_attrs(events: &[HistoryEvent]) -> &WorkflowExecutionTerminatedEventAttributes {
    match events.last().and_then(|e| e.attributes.as_ref()) {
        Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(a)) => a,
        other => panic!("last event is not WorkflowExecutionTerminated: {other:?}"),
    }
}

/// A workflow that ran an activity, started a one-minute timer, handled signal `s1` and has
/// signal `s2` waiting. Events: 1 Started, 2-4 task, 5-7 activity, 8-10 task, 11 TimerStarted,
/// 12 Signaled(s1), 13-15 task, 16 Signaled(s2), 17 WorkflowTaskScheduled.
async fn run_until_two_signals(sc: &mut Scenario) -> String {
    let run_id = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("a1", &tq)]).await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "a1-result").await;
    sc.step(vec![start_timer("t1", 60_000)]).await;
    sc.signal(&run_id, "s1").await;
    sc.step(Vec::new()).await;
    sc.signal(&run_id, "s2").await;
    run_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_of_a_running_workflow_terminates_it_and_reapplies_later_signals() {
    let mut sc = Scenario::new("reset_running", 9703).await;
    let base_run = run_until_two_signals(&mut sc).await;
    let base_before = sc.history(&base_run).await;
    assert_eq!(base_before.len(), 17);
    assert_eq!(base_before[9].event_type, EVENT_TYPE_WORKFLOW_TASK_COMPLETED);

    let new_run = sc.reset(&base_run, 10).await;

    // The base run was the current run and still open, so the resetter terminated it.
    let base_after = sc.history(&base_run).await;
    assert_eq!(
        sc.describe(&base_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
    let terminated = terminated_attrs(&base_after);
    assert_eq!(terminated.reason, "reset by test");
    assert_eq!(terminated.identity, "history-resetter");

    // The new run: events 1 to 9 of the base, the reset, both later signals, a new task. The
    // timer was started after the reset point, so the new run does not have it.
    let events = sc.history(&new_run).await;
    assert_ids_are_consecutive(&events);
    assert_eq!(events[..9], base_before[..9]);
    assert_eq!(
        event_types(&events[9..]),
        vec![
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    assert_eq!(signal_names(&events), ["s1", "s2"]);
    let Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(s1)) =
        events[10].attributes.as_ref()
    else {
        panic!("event 11 must be the reapplied signal");
    };
    assert_eq!(s1.identity, "reset-test-client");
    assert_eq!(
        s1.input,
        Some(Payloads::from_single_bytes(b"s1".to_vec())),
        "a reapplied signal keeps its input"
    );

    // One workflow task delivers both signals; completing it closes the new run.
    let task = sc.step(vec![complete_workflow("after reset")]).await;
    assert_eq!(task.workflow_execution.unwrap().run_id, new_run);
    assert_eq!(task.previous_started_event_id, 3);
    assert_eq!(
        sc.describe("").await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    assert!(
        sc.try_poll_workflow_task().await.is_none(),
        "the terminated base run must not produce another workflow task"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_reapplies_only_what_the_request_allows() {
    // (deprecated reapply type, exclude types, signals expected in the new run)
    let cases: [(ResetReapplyType, &[ResetReapplyExcludeType], &[&str]); 4] = [
        (ResetReapplyType::Unspecified, &[], &["s1", "s2"]),
        (ResetReapplyType::Signal, &[], &["s1", "s2"]),
        (ResetReapplyType::None, &[], &[]),
        (
            ResetReapplyType::AllEligible,
            &[ResetReapplyExcludeType::Signal],
            &[],
        ),
    ];
    for (idx, (reapply_type, exclude, expected)) in cases.into_iter().enumerate() {
        let mut sc = Scenario::new(&format!("reset_reapply_{idx}"), 9710 + idx as u64).await;
        let base_run = run_until_two_signals(&mut sc).await;
        let mut req = sc.reset_request(&base_run, 10);
        req.reset_reapply_type = reapply_type as i32;
        req.reset_reapply_exclude_types = exclude.iter().map(|e| *e as i32).collect();
        let new_run = sc.reset_with(req).await.unwrap();
        let events = sc.history(&new_run).await;
        assert_eq!(signal_names(&events), expected, "case {idx}");
        // A new workflow task is scheduled whether or not anything was reapplied.
        assert_eq!(
            events.last().unwrap().event_type,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            "case {idx}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_hands_out_again_an_activity_that_was_open_at_the_reset_point() {
    let mut sc = Scenario::new("reset_open_activity", 9720).await;
    let base_run = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("a1", &tq), schedule_activity("a2", &tq)])
        .await;
    // Finish one activity, let the workflow look at it, then finish the other.
    let first = sc.poll_activity_task().await;
    let second = sc.poll_activity_task().await;
    sc.complete_activity(&first, "first-result").await;
    sc.step(Vec::new()).await;
    sc.complete_activity(&second, "second-result").await;
    sc.step(vec![complete_workflow("done")]).await;
    let base_events = sc.history(&base_run).await;
    // 1 Started, 2-4 task, 5-6 both scheduled, 7-8 first done, 9-11 task, 12-13 second done, ...
    assert_eq!(base_events[10].event_type, EVENT_TYPE_WORKFLOW_TASK_COMPLETED);

    let new_run = sc.reset(&base_run, 11).await;
    let pending = sc.history(&new_run).await;
    assert_eq!(pending[..10], base_events[..10]);
    assert_eq!(
        event_types(&pending[10..]),
        vec![EVENT_TYPE_WORKFLOW_TASK_FAILED, EVENT_TYPE_WORKFLOW_TASK_SCHEDULED]
    );

    // The activity that had not finished before the reset point runs again, from attempt one,
    // for the new run. The one that had finished does not.
    let again = sc.poll_activity_task().await;
    assert_eq!(again.workflow_execution.as_ref().unwrap().run_id, new_run);
    assert_eq!(again.activity_id, second.activity_id);
    assert_eq!(again.attempt, 1);
    assert_eq!(again.input, second.input);
    sc.step(Vec::new()).await;
    sc.complete_activity(&again, "second-result-after-reset").await;
    sc.step(vec![complete_workflow("done after reset")]).await;

    let finished = sc.history(&new_run).await;
    assert_ids_are_consecutive(&finished);
    let completed_activities = finished
        .iter()
        .filter(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
        .count();
    assert_eq!(completed_activities, 2);
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_keeps_a_timer_that_was_open_at_the_reset_point() {
    let mut sc = Scenario::new("reset_open_timer", 9721).await;
    let base_run = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![start_timer("t1", 300), schedule_activity("a1", &tq)])
        .await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "a1-result").await;
    sc.step(Vec::new()).await;
    // The timer fires in the base run and the workflow completes.
    sc.step(vec![complete_workflow("done")]).await;
    let base_events = sc.history(&base_run).await;
    assert!(base_events
        .iter()
        .any(|e| e.event_type == EVENT_TYPE_TIMER_FIRED));
    let reset_to = base_events
        .iter()
        .filter(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .nth(1)
        .unwrap()
        .event_id;

    // The timer was started before the reset point and fired after it. In the new run it is
    // still open, and already past due, so it fires at once; it is not started a second time.
    let new_run = sc.reset(&base_run, reset_to).await;
    sc.history_once_it_has(&new_run, EVENT_TYPE_TIMER_FIRED).await;
    let task = sc.poll_workflow_task().await;
    let seen: Vec<i32> = task
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .map(|e| e.event_type)
        .collect();
    assert_eq!(
        seen.iter().filter(|t| **t == EVENT_TYPE_TIMER_STARTED).count(),
        1
    );
    assert_eq!(
        seen.iter().filter(|t| **t == EVENT_TYPE_TIMER_FIRED).count(),
        1
    );
    sc.complete_workflow_task(&task, vec![complete_workflow("done after reset")])
        .await;
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_reset_returns_the_run_the_first_attempt_created() {
    let mut sc = Scenario::new("reset_idempotent", 9722).await;
    let base_run = run_until_two_signals(&mut sc).await;
    let req = sc.reset_request(&base_run, 10);

    let first = sc.reset_with(req.clone()).await.unwrap();
    // The retry names no run, as `temporal workflow reset -w ID` does.
    let mut retry = req.clone();
    retry.workflow_execution = sc.execution("");
    let second = sc.reset_with(retry).await.unwrap();
    assert_eq!(second, first);
    assert_eq!(
        sc.describe(&first).await.status,
        WORKFLOW_EXECUTION_STATUS_RUNNING,
        "a retried reset must not terminate the run the first attempt created"
    );
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, first);

    // A different request id is a new reset: it replaces the run the first one created.
    let mut another = req;
    another.request_id = "a-different-request".to_string();
    let third = sc.reset_with(another).await.unwrap();
    assert_ne!(third, first);
    assert_eq!(
        sc.describe(&first).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
    let first_events = sc.history(&first).await;
    assert_eq!(terminated_attrs(&first_events).identity, "history-resetter");
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, third);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_from_an_older_run_replaces_the_current_run() {
    let mut sc = Scenario::new("reset_older_run", 9723).await;
    let old_run = run_activity_workflow(&mut sc).await;
    // A second run of the same workflow id, still open.
    let current_run = sc
        .start_with(StartWorkflowExecutionRequest {
            request_id: "second-start".to_string(),
            ..Default::default()
        })
        .await;
    assert_ne!(current_run, old_run);
    sc.step(vec![start_timer("t1", 60_000)]).await;

    let new_run = sc.reset(&old_run, 10).await;
    // The current run is terminated although it is not the base run.
    assert_eq!(
        sc.describe(&current_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
    let current_events = sc.history(&current_run).await;
    assert_eq!(terminated_attrs(&current_events).identity, "history-resetter");
    // The base run was closed and is left alone.
    assert_eq!(
        sc.describe(&old_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    // The new run continues the old run's history, not the current run's.
    let events = sc.history(&new_run).await;
    assert_eq!(started_attrs(&events).original_execution_run_id, old_run);
    assert_eq!(reset_markers(&events)[0].base_run_id, old_run);
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
            .count(),
        1
    );
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, new_run);
    sc.step(vec![complete_workflow("after reset")]).await;
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_of_a_reset_run_keeps_the_first_marker_and_the_original_run_id() {
    // sdk-go `TestResetWorkflowExecutionWithChildren` resets a run, then resets the run that
    // created: ids the workflow derived before the second reset point must come out the same,
    // so the copied history has to carry the first marker and the original run id.
    let mut sc = Scenario::new("reset_chain", 9724).await;
    let run0 = run_activity_workflow(&mut sc).await;

    let run1 = sc.reset(&run0, 4).await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("b1", &tq)]).await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "b1-result").await;
    sc.step(vec![complete_workflow("run1 done")]).await;
    let run1_events = sc.history(&run1).await;
    // 1 Started, 2-3 task, 4 Failed(reset), 5-7 task, 8-10 activity, 11-13 task, 14 Completed.
    assert_eq!(run1_events[12].event_type, EVENT_TYPE_WORKFLOW_TASK_COMPLETED);

    let run2 = sc.reset(&run1, 13).await;
    let run2_events = sc.history(&run2).await;
    assert_ids_are_consecutive(&run2_events);
    assert_eq!(run2_events[..12], run1_events[..12]);
    let started = started_attrs(&run2_events);
    assert_eq!(started.original_execution_run_id, run0);
    assert_eq!(started.first_execution_run_id, run0);
    let markers = reset_markers(&run2_events);
    assert_eq!(markers.len(), 2);
    assert_eq!((markers[0].base_run_id.as_str(), markers[0].new_run_id.as_str()), (run0.as_str(), run1.as_str()));
    assert_eq!((markers[1].base_run_id.as_str(), markers[1].new_run_id.as_str()), (run1.as_str(), run2.as_str()));

    // Resetting the second reset run back to before the first reset point drops both markers
    // from the copy and leaves only the new one.
    let run3 = sc.reset(&run2, 3).await;
    let run3_events = sc.history(&run3).await;
    let markers = reset_markers(&run3_events);
    assert_eq!(markers.len(), 1);
    assert_eq!((markers[0].base_run_id.as_str(), markers[0].new_run_id.as_str()), (run2.as_str(), run3.as_str()));
    assert_eq!(started_attrs(&run3_events).original_execution_run_id, run0);
    // Event 3 was the first WorkflowTaskStarted: the reset lands on the scheduled task and the
    // server starts it before failing it.
    assert_eq!(
        event_types(&run3_events),
        vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    let Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(started_by_server)) =
        run3_events[2].attributes.as_ref()
    else {
        panic!("event 3 must be WorkflowTaskStarted");
    };
    assert_eq!(started_by_server.identity, "history-service");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_answers_not_found_for_a_run_that_does_not_exist() {
    let mut sc = Scenario::new("reset_not_found", 9725).await;
    let base_run = run_activity_workflow(&mut sc).await;
    let mut unknown_id = sc.reset_request(&base_run, 4);
    unknown_id.workflow_execution = Some(WorkflowExecution {
        workflow_id: "no-such-workflow".to_string(),
        run_id: String::new(),
    });
    assert_eq!(
        sc.reset_with(unknown_id).await.unwrap_err().code(),
        Code::NotFound
    );
    let unknown_run = sc.reset_request("0192aaaa-bbbb-7ccc-8ddd-eeeeffff0001", 4);
    assert_eq!(
        sc.reset_with(unknown_run).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, base_run);
}

// ---------------------------------------------------------------------------
// Updates
// ---------------------------------------------------------------------------

fn protocol_message_command(message_id: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_PROTOCOL_MESSAGE,
        attributes: Some(command::Attributes::ProtocolMessageCommandAttributes(
            ProtocolMessageCommandAttributes {
                message_id: message_id.to_string(),
            },
        )),
        ..Default::default()
    }
}

/// The commands and messages with which a worker accepts and completes the update `request`.
fn accept_and_complete_update(request: &ProtocolMessage, result: &str) -> (Vec<Command>, Vec<ProtocolMessage>) {
    let update_id = request.protocol_instance_id.clone();
    let update_request =
        UpdateRequest::decode(request.body.as_ref().unwrap().value.as_slice()).unwrap();
    let accept_id = format!("{update_id}/accept");
    let complete_id = format!("{update_id}/complete");
    let acceptance = UpdateAcceptance {
        accepted_request_message_id: request.id.clone(),
        accepted_request_sequencing_event_id: match request.sequencing_id {
            Some(ProtocolSequencingId::EventId(event_id)) => event_id,
            _ => 0,
        },
        accepted_request: Some(update_request.clone()),
    };
    let response = UpdateResponse {
        meta: update_request.meta,
        outcome: Some(UpdateOutcome {
            value: Some(outcome::Value::Success(Payloads::from_single_bytes(
                result.as_bytes().to_vec(),
            ))),
        }),
    };
    let message = |id: &str, type_url: &str, value: Vec<u8>| ProtocolMessage {
        id: id.to_string(),
        protocol_instance_id: update_id.clone(),
        sequencing_id: None,
        body: Some(ProtoAny {
            type_url: type_url.to_string(),
            value,
        }),
    };
    (
        vec![
            protocol_message_command(&accept_id),
            protocol_message_command(&complete_id),
        ],
        vec![
            message(&accept_id, TYPE_URL_UPDATE_ACCEPTANCE, acceptance.encode_to_vec()),
            message(&complete_id, TYPE_URL_UPDATE_RESPONSE, response.encode_to_vec()),
        ],
    )
}

/// A workflow parked on a timer that then handled one update to completion.
/// Events: 1 Started, 2-4 task, 5 TimerStarted, 6-8 task, 9 UpdateAccepted, 10 UpdateCompleted.
async fn run_until_one_update(sc: &mut Scenario) -> String {
    let run_id = sc.start().await;
    sc.step(vec![start_timer("t1", 60_000)]).await;
    let mut caller = sc.second_client().await;
    let execution = sc.execution(&run_id);
    let call = tokio::spawn(async move {
        caller
            .update_workflow_execution(UpdateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution,
                wait_policy: Some(UpdateWaitPolicy {
                    lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
                }),
                request: Some(UpdateRequest {
                    meta: Some(UpdateMeta {
                        update_id: "upd-before-reset".to_string(),
                        identity: "reset-test-client".to_string(),
                    }),
                    input: Some(UpdateInput {
                        header: None,
                        name: "set_value".to_string(),
                        args: Some(Payloads::from_single_bytes(b"41".to_vec())),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
    });
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.messages.len(), 1);
    let (commands, messages) = accept_and_complete_update(&task.messages[0], "first-run");
    sc.respond_workflow_task(&task, commands, messages)
        .await
        .unwrap();
    let answered = call.await.unwrap().unwrap();
    assert_eq!(answered.stage, UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED);
    run_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_delivers_again_an_update_accepted_after_the_reset_point() {
    // sdk-rust `reapplied_updates_due_to_reset`, sdk-go `TestResetWorkflowExecutionWithUpdate`,
    // sdk-java `UpdateTest.testUpdateResets`: an update the base run accepted after the reset
    // point is handed to the worker again in the new run.
    let mut sc = Scenario::new("reset_update", 9730).await;
    let base_run = run_until_one_update(&mut sc).await;
    let base_events = sc.history(&base_run).await;
    assert_eq!(
        base_events[8].event_type,
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
    );

    let new_run = sc.reset(&base_run, 4).await;
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, new_run);
    assert_eq!(task.messages.len(), 1, "the update must be delivered again");
    let redelivered = &task.messages[0];
    assert_eq!(redelivered.protocol_instance_id, "upd-before-reset");
    let request =
        UpdateRequest::decode(redelivered.body.as_ref().unwrap().value.as_slice()).unwrap();
    let input = request.input.as_ref().unwrap();
    assert_eq!(input.name, "set_value");
    assert_eq!(input.args, Some(Payloads::from_single_bytes(b"41".to_vec())));

    let (mut commands, messages) = accept_and_complete_update(redelivered, "after-reset");
    commands.push(complete_workflow("done after reset"));
    sc.respond_workflow_task(&task, commands, messages)
        .await
        .unwrap();

    let events = sc.history(&new_run).await;
    assert_ids_are_consecutive(&events);
    let accepted: Vec<_> = events
        .iter()
        .filter_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                Some(a)
            }
            _ => None,
        })
        .collect();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].protocol_instance_id, "upd-before-reset");
    assert_eq!(
        accepted[0].accepted_request.as_ref().unwrap().input.as_ref().unwrap().name,
        "set_value"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED)
            .count(),
        1
    );
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_does_not_deliver_an_excluded_or_already_copied_update() {
    // Excluded by the request: not delivered.
    let mut sc = Scenario::new("reset_update_excluded", 9731).await;
    let base_run = run_until_one_update(&mut sc).await;
    let mut req = sc.reset_request(&base_run, 4);
    req.reset_reapply_exclude_types = vec![ResetReapplyExcludeType::Update as i32];
    sc.reset_with(req).await.unwrap();
    let task = sc.poll_workflow_task().await;
    assert!(task.messages.is_empty());
    sc.complete_workflow_task(&task, vec![complete_workflow("done")])
        .await;

    // Accepted before the reset point: it is part of the copied history, so the worker replays
    // it and nothing is delivered a second time.
    let mut sc = Scenario::new("reset_update_in_prefix", 9732).await;
    let base_run = run_until_one_update(&mut sc).await;
    sc.signal(&base_run, "wake").await;
    sc.step(Vec::new()).await;
    let base_events = sc.history(&base_run).await;
    let last_completed = base_events
        .iter()
        .rev()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .unwrap()
        .event_id;
    let new_run = sc.reset(&base_run, last_completed).await;
    let task = sc.poll_workflow_task().await;
    assert!(task.messages.is_empty());
    let replayed = &task.history.as_ref().unwrap().events;
    assert_eq!(
        replayed
            .iter()
            .filter(|e| e.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED)
            .count(),
        1
    );
    assert_eq!(task.workflow_execution.unwrap().run_id, new_run);
}

// ---------------------------------------------------------------------------
// A signal that arrives while a workflow task is out
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_signal_waiting_behind_a_workflow_task_goes_to_the_new_run() {
    // Temporal `TestBufferedSignalIsReappliedOnReset`: a signal the current run had buffered
    // behind an outstanding workflow task is carried to the run the reset creates.
    let mut sc = Scenario::new("reset_buffered_signal", 9733).await;
    let base_run = sc.start().await;
    sc.step(vec![start_timer("t1", 60_000)]).await;
    sc.signal(&base_run, "wake").await;
    let held_task = sc.poll_workflow_task().await;

    let mut sender = sc.second_client().await;
    let execution = sc.execution(&base_run);
    let send = tokio::spawn(async move {
        sender
            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution,
                signal_name: "during-task".to_string(),
                identity: "reset-test-client".to_string(),
                ..Default::default()
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let new_run = sc.reset(&base_run, 4).await;
    send.await.unwrap().expect("the waiting signal must be accepted");
    let events = sc.history(&new_run).await;
    assert_eq!(signal_names(&events), ["wake", "during-task"]);
    // The task the worker still holds belongs to the terminated run and is refused.
    let late = sc
        .respond_workflow_task(&held_task, vec![complete_workflow("too late")], Vec::new())
        .await;
    assert!(late.is_err());
    assert_eq!(
        sc.describe(&base_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
}

// ---------------------------------------------------------------------------
// Child workflows
// ---------------------------------------------------------------------------

fn start_child(workflow_id: &str, task_queue: &str, parent_close_policy: i32) -> Command {
    Command {
        command_type: COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                StartChildWorkflowExecutionCommandAttributes {
                    namespace: NS.to_string(),
                    workflow_id: workflow_id.to_string(),
                    workflow_type: Some(WorkflowType {
                        name: "ResetChildWf".to_string(),
                    }),
                    task_queue: named_queue(task_queue),
                    parent_close_policy,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

/// A parent that started one child and saw it start; the child's first workflow task is out.
/// Parent events: 1 Started, 2-4 task, 5 ChildInitiated, 6 ChildStarted, 7-9 task.
async fn run_parent_with_running_child(
    sc: &mut Scenario,
    parent_close_policy: i32,
) -> (String, String, String, PollWorkflowTaskQueueResponse) {
    let parent_run = sc.start().await;
    let child_id = format!("{}-child", sc.workflow_id);
    let child_queue = format!("{}-child", sc.task_queue);
    sc.step(vec![start_child(&child_id, &child_queue, parent_close_policy)])
        .await;
    let child_task = sc.poll_workflow_task_on(&child_queue).await;
    sc.history_once_it_has(&parent_run, EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED)
        .await;
    sc.step(Vec::new()).await;
    let parent_events = sc.history(&parent_run).await;
    assert_eq!(parent_events[8].event_type, EVENT_TYPE_WORKFLOW_TASK_COMPLETED);
    (parent_run, child_id, child_queue, child_task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_running_at_the_reset_point_reports_to_the_new_run() {
    // Temporal `TestResetWithChild_RunningChild_*`: a child started before the reset point and
    // still running is neither terminated nor started again; it belongs to the new run.
    let mut sc = Scenario::new("reset_running_child", 9734).await;
    let (parent_run, child_id, _child_queue, child_task) =
        run_parent_with_running_child(&mut sc, PARENT_CLOSE_POLICY_TERMINATE).await;

    let new_parent = sc.reset(&parent_run, 9).await;
    assert_eq!(
        sc.describe(&parent_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
    assert_eq!(
        sc.status_of(&child_id, "").await,
        WORKFLOW_EXECUTION_STATUS_RUNNING,
        "the parent close policy must not apply to a child the new run inherits"
    );
    sc.step(Vec::new()).await;

    // The child finishes and reports to the parent run it knows, which was reset.
    sc.complete_workflow_task(&child_task, vec![complete_workflow("child-result")])
        .await;
    let events = sc
        .history_once_it_has(&new_parent, EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED)
        .await;
    assert_ids_are_consecutive(&events);
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
            .count(),
        1,
        "the child is not started a second time"
    );
    let base_events = sc.history(&parent_run).await;
    assert!(base_events
        .iter()
        .all(|e| e.event_type != EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED));
    sc.step(vec![complete_workflow("parent done")]).await;
    assert_eq!(
        sc.describe(&new_parent).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inherited_child_follows_the_close_of_the_new_run() {
    let mut sc = Scenario::new("reset_child_policy", 9735).await;
    let (parent_run, child_id, _child_queue, _child_task) =
        run_parent_with_running_child(&mut sc, PARENT_CLOSE_POLICY_TERMINATE).await;
    let new_parent = sc.reset(&parent_run, 9).await;
    assert_eq!(
        sc.status_of(&child_id, "").await,
        WORKFLOW_EXECUTION_STATUS_RUNNING,
        "terminating the base run for a reset must leave its child running"
    );
    // The new run closes while the child is open: its parent close policy now applies.
    sc.step(vec![complete_workflow("parent done first")]).await;
    assert_eq!(
        sc.describe(&new_parent).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    for _ in 0..200 {
        if sc.status_of(&child_id, "").await == WORKFLOW_EXECUTION_STATUS_TERMINATED {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the inherited child was not terminated when the new run closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_finished_after_the_reset_point_is_not_run_again() {
    // Temporal reapplies child events for children the copied history started: the new run sees
    // the completion at once and the worker does not wait for a child that already finished.
    let mut sc = Scenario::new("reset_finished_child", 9736).await;
    let (parent_run, _child_id, _child_queue, child_task) =
        run_parent_with_running_child(&mut sc, PARENT_CLOSE_POLICY_TERMINATE).await;
    sc.complete_workflow_task(&child_task, vec![complete_workflow("child-result")])
        .await;
    sc.history_once_it_has(&parent_run, EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED)
        .await;
    sc.step(vec![complete_workflow("parent done")]).await;

    let new_parent = sc.reset(&parent_run, 9).await;
    let events = sc.history(&new_parent).await;
    assert_ids_are_consecutive(&events);
    assert_eq!(
        event_types(&events[8..]),
        vec![
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    let Some(history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(done)) =
        events[9].attributes.as_ref()
    else {
        panic!("event 10 must be the reapplied child completion");
    };
    assert_eq!(
        done.result,
        Some(Payloads::from_single_bytes(b"child-result".to_vec()))
    );
    assert_eq!((done.initiated_event_id, done.started_event_id), (5, 6));
    sc.step(vec![complete_workflow("parent done after reset")])
        .await;
    assert_eq!(
        sc.describe(&new_parent).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

// ---------------------------------------------------------------------------
// Fork branches
// ---------------------------------------------------------------------------

async fn fork(sc: &mut Scenario, run_id: &str, branches: u32, request_id: &str) -> Vec<String> {
    sc.client
        .fork_workflow_execution(ForkWorkflowExecutionRequest {
            namespace: NS.to_string(),
            parent_execution: sc.execution(run_id),
            branch_count: branches,
            request_id: request_id.to_string(),
            wake_sleeping_timers: false,
        })
        .await
        .unwrap()
        .child_executions
        .into_iter()
        .map(|c| c.run_id)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_of_a_forked_workflow_closes_every_branch_and_the_new_run_can_fork() {
    let mut sc = Scenario::new("reset_forked", 9737).await;
    let trunk = sc.start().await;
    sc.step(vec![start_timer("barrier", 60_000)]).await;
    let branches = fork(&mut sc, &trunk, 2, "fork-before-reset").await;
    assert_eq!(branches.len(), 2);

    // The workflow id names the trunk and both branches; a reset replaces all of them.
    let new_run = sc.reset(&trunk, 4).await;
    for run_id in std::iter::once(&trunk).chain(branches.iter()) {
        assert_eq!(
            sc.describe(run_id).await.status,
            WORKFLOW_EXECUTION_STATUS_TERMINATED,
            "run {run_id} must be closed by the reset"
        );
        let events = sc.history(run_id).await;
        assert_eq!(terminated_attrs(&events).identity, "history-resetter");
    }
    assert_eq!(sc.describe("").await.execution.unwrap().run_id, new_run);
    let events = sc.history(&new_run).await;
    assert_eq!(reset_markers(&events).len(), 1);
    assert_eq!(started_attrs(&events).original_execution_run_id, trunk);

    // The new run is an ordinary run: it can be forked, its branches share its history
    // including the reset marker, and a branch can be pruned.
    sc.step(vec![start_timer("barrier", 60_000)]).await;
    let new_branches = fork(&mut sc, &new_run, 2, "fork-after-reset").await;
    let trunk_events = sc.history(&new_run).await;
    for run_id in &new_branches {
        assert_eq!(
            sc.describe(run_id).await.status,
            WORKFLOW_EXECUTION_STATUS_RUNNING
        );
        // The branch shares the new run's history, reset marker included, and then has the
        // marker of its own fork.
        let branch_events = sc.history(run_id).await;
        assert_eq!(branch_events[..trunk_events.len()], trunk_events[..]);
        let markers = reset_markers(&branch_events);
        assert_eq!(markers.len(), 2);
        assert_eq!(markers[0].new_run_id, new_run);
        assert_eq!(
            (markers[1].base_run_id.as_str(), markers[1].new_run_id.as_str()),
            (new_run.as_str(), run_id.as_str())
        );
        assert_eq!(started_attrs(&branch_events).original_execution_run_id, trunk);
    }
    sc.client
        .prune_workflow_branches(PruneWorkflowBranchesRequest {
            namespace: NS.to_string(),
            executions_to_prune: vec![WorkflowExecution {
                workflow_id: sc.workflow_id.clone(),
                run_id: new_branches[0].clone(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        sc.describe(&new_branches[1]).await.status,
        WORKFLOW_EXECUTION_STATUS_RUNNING
    );
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_RUNNING
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_branch_can_be_the_base_of_a_reset() {
    let mut sc = Scenario::new("reset_from_branch", 9738).await;
    let trunk = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("a1", &tq)]).await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "a1-result").await;
    sc.step(vec![start_timer("barrier", 60_000)]).await;
    let branch = fork(&mut sc, &trunk, 1, "fork-once").await.remove(0);
    // Only the branch receives this signal and handles it.
    sc.signal(&branch, "branch-only").await;
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, branch);
    sc.complete_workflow_task(&task, Vec::new()).await;
    let branch_events = sc.history(&branch).await;
    let reset_to = branch_events
        .iter()
        .rev()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .unwrap()
        .event_id;

    // Reset the branch to the task that handled its signal: the new run copies the history
    // the branch shares with the trunk and the branch's own events up to that task.
    let new_run = sc.reset(&branch, reset_to).await;
    let events = sc.history(&new_run).await;
    assert_ids_are_consecutive(&events);
    let copied = (reset_to - 1) as usize;
    assert_eq!(events[..copied], branch_events[..copied]);
    assert_eq!(signal_names(&events), ["branch-only"]);
    // The copy carries the branch's fork marker, then the reset's own.
    let markers = reset_markers(&events);
    assert_eq!(markers.len(), 2);
    assert_eq!(
        (markers[0].base_run_id.as_str(), markers[0].new_run_id.as_str()),
        (trunk.as_str(), branch.as_str())
    );
    assert_eq!(
        (markers[1].base_run_id.as_str(), markers[1].new_run_id.as_str()),
        (branch.as_str(), new_run.as_str())
    );
    assert_eq!(started_attrs(&events).original_execution_run_id, trunk);
    for run_id in [&trunk, &branch] {
        assert_eq!(
            sc.describe(run_id).await.status,
            WORKFLOW_EXECUTION_STATUS_TERMINATED
        );
    }
    sc.step(vec![complete_workflow("after reset")]).await;
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

// ---------------------------------------------------------------------------
// Batch reset
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_reset_resets_each_workflow_to_the_task_its_target_names() {
    use flux_proto::temporal::api::batch::v1::BatchOperationReset;
    use flux_proto::temporal::api::common::v1::{reset_options, ResetOptions};
    use flux_proto::temporal::api::enums::v1::ResetType;
    const BATCH_PATH: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartBatchOperation";

    // (reset operation, id of the WorkflowTaskFailed event the new run must have)
    let cases: Vec<(BatchOperationReset, i64)> = vec![
        (
            BatchOperationReset {
                options: Some(ResetOptions {
                    target: Some(reset_options::Target::FirstWorkflowTask(())),
                    ..Default::default()
                }),
                ..Default::default()
            },
            4,
        ),
        (
            BatchOperationReset {
                options: Some(ResetOptions {
                    target: Some(reset_options::Target::LastWorkflowTask(())),
                    ..Default::default()
                }),
                ..Default::default()
            },
            10,
        ),
        (
            BatchOperationReset {
                options: Some(ResetOptions {
                    target: Some(reset_options::Target::WorkflowTaskId(10)),
                    ..Default::default()
                }),
                ..Default::default()
            },
            10,
        ),
        (
            #[allow(deprecated)]
            BatchOperationReset {
                reset_type: ResetType::FirstWorkflowTask as i32,
                ..Default::default()
            },
            4,
        ),
    ];
    for (idx, (operation, marker_event_id)) in cases.into_iter().enumerate() {
        let mut sc = Scenario::new(&format!("reset_batch_{idx}"), 9740 + idx as u64).await;
        let base_run = run_activity_workflow(&mut sc).await;
        #[allow(deprecated)]
        let request = ws_v1::StartBatchOperationRequest {
            namespace: NS.to_string(),
            job_id: format!("batch-job-{idx}"),
            reason: "batch reset by test".to_string(),
            executions: vec![sc.execution(&base_run).unwrap()],
            operation: Some(ws_v1::start_batch_operation_request::Operation::ResetOperation(
                operation,
            )),
            ..Default::default()
        };
        sc.client
            .call_unary::<_, ws_v1::StartBatchOperationResponse>(BATCH_PATH, request)
            .await
            .unwrap();

        let new_run = sc.describe("").await.execution.unwrap().run_id;
        assert_ne!(new_run, base_run, "case {idx}: the batch must have reset the workflow");
        let events = sc.history(&new_run).await;
        let marker = events
            .iter()
            .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_FAILED)
            .unwrap();
        assert_eq!(marker.event_id, marker_event_id, "case {idx}");
        assert_eq!(
            reset_markers(&events)[0].failure.as_ref().unwrap().message,
            "batch reset by test",
            "case {idx}"
        );
    }
}

// ---------------------------------------------------------------------------
// `features` Go case `reset/reset_and_delete`
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_run_can_be_finished_and_deleted_and_the_original_stays_readable() {
    // The workflow loops on a signal until one carries data. The feature sends five empty
    // signals, resets to the second completed workflow task, sends two more (the last one
    // with data), expects the new run to finish, deletes it and reads the original run.
    let mut sc = Scenario::new("reset_and_delete", 9750).await;
    let base_run = sc.start().await;
    sc.step(Vec::new()).await;
    for _ in 0..5 {
        sc.signal(&base_run, "drive").await;
        sc.step(Vec::new()).await;
    }
    let base_events = sc.history(&base_run).await;
    let second_completed = base_events
        .iter()
        .filter(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .nth(1)
        .unwrap()
        .event_id;

    // The feature leaves the request id to the SDK, which fills one in: Temporal's frontend
    // refuses a reset without one ("RequestId is not set on request.").
    let mut req = sc.reset_request(&base_run, second_completed);
    req.reason = "because I feel like it".to_string();
    req.request_id = "sdk-generated-request-id".to_string();
    let new_run = sc.reset_with(req).await.unwrap();

    // Four of the five signals came after the reset point and are in the new run.
    assert_eq!(signal_names(&sc.history(&new_run).await).len(), 5);
    sc.signal("", "drive").await;
    sc.signal("", "finish").await;
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, new_run);
    assert_eq!(
        signal_names(&task.history.as_ref().unwrap().events).len(),
        7,
        "the worker sees every signal exactly once"
    );
    sc.complete_workflow_task(&task, vec![complete_workflow("")]).await;
    assert_eq!(
        sc.describe(&new_run).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );

    sc.client
        .delete_workflow_execution(DeleteWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: sc.execution(&new_run),
        })
        .await
        .unwrap();
    let gone = sc
        .client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: sc.execution(&new_run),
        })
        .await
        .unwrap_err();
    assert_eq!(gone.code(), Code::NotFound);

    // The original run can still be read and ends with its termination by the reset.
    let original = sc.history(&base_run).await;
    assert_eq!(original[..base_events.len()], base_events[..]);
    assert_eq!(terminated_attrs(&original).reason, "because I feel like it");
    assert_eq!(
        sc.describe(&base_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_branch_keeps_the_parents_seed_and_reseeds_at_the_fork() {
    // SDKs seed workflow randomness from `original_execution_run_id` and reseed from the
    // `new_run_id` of a `WorkflowTaskFailed` with cause `RESET_WORKFLOW`. A branch replays the
    // history it shares with its parent, so it must start from the parent's seed, and from the
    // fork on it must have its own.
    let mut sc = Scenario::new("fork_seed", 9760).await;
    let trunk = sc.start().await;
    let tq = sc.task_queue.clone();
    sc.step(vec![schedule_activity("a1", &tq)]).await;
    let activity = sc.poll_activity_task().await;
    sc.complete_activity(&activity, "a1-result").await;
    sc.step(vec![start_timer("barrier", 60_000)]).await;
    let trunk_events = sc.history(&trunk).await;
    let branches = fork(&mut sc, &trunk, 2, "fork-two").await;

    for branch in &branches {
        let events = sc.history(branch).await;
        assert_ids_are_consecutive(&events);
        assert_eq!(events[..trunk_events.len()], trunk_events[..]);
        assert_eq!(started_attrs(&events).original_execution_run_id, trunk);
        assert_eq!(started_attrs(&events).first_execution_run_id, trunk);
        assert_eq!(
            event_types(&events[trunk_events.len()..]),
            vec![
                EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
                EVENT_TYPE_WORKFLOW_TASK_STARTED,
                EVENT_TYPE_WORKFLOW_TASK_FAILED,
            ]
        );
        let markers = reset_markers(&events);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0].base_run_id, trunk);
        assert_eq!(&markers[0].new_run_id, branch);
        assert_eq!(
            (markers[0].scheduled_event_id, markers[0].started_event_id),
            (trunk_events.len() as i64 + 1, trunk_events.len() as i64 + 2)
        );
    }
    // The trunk goes on as the run it always was.
    assert!(reset_markers(&sc.history(&trunk).await).is_empty());

    // A branch works on from the fork: its next task sees the marker once, at the same place.
    sc.signal(&branches[0], "go").await;
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, branches[0]);
    let seen = &task.history.as_ref().unwrap().events;
    assert_ids_are_consecutive(seen);
    assert_eq!(reset_markers(seen).len(), 1);
    assert_eq!(task.attempt, 1);
    sc.complete_workflow_task(&task, vec![complete_workflow("branch done")])
        .await;
    assert_eq!(
        sc.describe(&branches[0]).await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );

    // A branch of a branch carries both fork markers and still the trunk's seed.
    let nested = fork(&mut sc, &branches[1], 1, "fork-nested").await.remove(0);
    let events = sc.history(&nested).await;
    assert_ids_are_consecutive(&events);
    assert_eq!(started_attrs(&events).original_execution_run_id, trunk);
    let markers = reset_markers(&events);
    assert_eq!(markers.len(), 2);
    assert_eq!(
        (markers[0].base_run_id.as_str(), markers[0].new_run_id.as_str()),
        (trunk.as_str(), branches[1].as_str())
    );
    assert_eq!(
        (markers[1].base_run_id.as_str(), markers[1].new_run_id.as_str()),
        (branches[1].as_str(), nested.as_str())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_that_wakes_timers_puts_the_marker_before_the_timer_firing() {
    let mut sc = Scenario::new("fork_seed_wake", 9761).await;
    let trunk = sc.start().await;
    sc.step(vec![start_timer("barrier", 60_000)]).await;
    let trunk_len = sc.history(&trunk).await.len();
    let branch = sc
        .client
        .fork_workflow_execution(ForkWorkflowExecutionRequest {
            namespace: NS.to_string(),
            parent_execution: sc.execution(&trunk),
            branch_count: 1,
            request_id: "fork-wake".to_string(),
            wake_sleeping_timers: true,
        })
        .await
        .unwrap()
        .child_executions
        .remove(0)
        .run_id;
    let task = sc.poll_workflow_task().await;
    assert_eq!(task.workflow_execution.as_ref().unwrap().run_id, branch);
    let seen = &task.history.as_ref().unwrap().events;
    assert_ids_are_consecutive(seen);
    assert_eq!(
        event_types(&seen[trunk_len..]),
        vec![
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_TIMER_FIRED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
        ]
    );
    assert_eq!(reset_markers(seen)[0].new_run_id, branch);
}

// ---------------------------------------------------------------------------
// Continue-as-new chains
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_of_a_run_that_continued_as_new_reapplies_signals_of_its_successors() {
    // Temporal `TestResetWorkflow_ResetAfterContinueAsNew`: a run that continued as new can be
    // reset. Signals its successors received are reapplied along the chain, and the successor
    // that is current is terminated.
    let mut sc = Scenario::new("reset_after_can", 9770).await;
    let first_run = sc.start().await;
    let continue_as_new = Command {
        command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                ContinueAsNewWorkflowExecutionCommandAttributes {
                    workflow_type: Some(WorkflowType {
                        name: "ResetWf".to_string(),
                    }),
                    task_queue: sc.queue(),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    sc.step(vec![continue_as_new]).await;
    let second_run = sc.describe("").await.execution.unwrap().run_id;
    assert_ne!(second_run, first_run);
    sc.step(vec![start_timer("t1", 60_000)]).await;
    sc.signal(&second_run, "to-successor").await;

    let new_run = sc.reset(&first_run, 4).await;
    assert_eq!(
        sc.describe(&second_run).await.status,
        WORKFLOW_EXECUTION_STATUS_TERMINATED
    );
    assert_eq!(
        sc.describe(&first_run).await.status,
        WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
    );
    let events = sc.history(&new_run).await;
    assert_ids_are_consecutive(&events);
    assert_eq!(
        event_types(&events),
        vec![
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    assert_eq!(signal_names(&events), ["to-successor"]);
    assert_eq!(started_attrs(&events).original_execution_run_id, first_run);
    assert_eq!(started_attrs(&events).first_execution_run_id, first_run);
    // The first run still names the run it continued as, not the run reset from it.
    let first_events = sc.history(&first_run).await;
    let Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(can)) =
        first_events.last().unwrap().attributes.as_ref()
    else {
        panic!("the first run must end with WorkflowExecutionContinuedAsNew");
    };
    assert_eq!(can.new_execution_run_id, second_run);
    sc.step(vec![complete_workflow("after reset")]).await;
    assert_eq!(
        sc.describe("").await.status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
}

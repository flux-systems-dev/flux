//! Behaviour that only holds once the parity branches are combined: what history, activities,
//! reset and validation each record about the same execution has to agree. Expected values come
//! from Temporal 1.32 (`service/history`, `chasm/lib/activity`) as cited on each test.

use super::*;
use flux_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use flux_proto::temporal::api::workflowservice::v1 as ws;

const NS: &str = "default";

struct Fixture {
    dir: ScopedTestDir,
    handle: ShardEdgeHandle,
    client: FluxTemporalClient,
}

async fn fixture(tag: &str, seed: u64) -> Fixture {
    let dir = ScopedTestDir::new(tag);
    let (handle, _addr, client) = spawn_test_edge(seed, dir.0.clone(), ShardConfig::default()).await;
    Fixture {
        dir,
        handle,
        client,
    }
}

fn task_queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    })
}

fn execution(wf_id: &str, run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: run_id.to_string(),
    })
}

fn app_failure(message: &str) -> Failure {
    Failure {
        message: message.to_string(),
        source: "integration".to_string(),
        failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: "Scripted".to_string(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn schedule_activity(attrs: ScheduleActivityTaskCommandAttributes) -> Command {
    Command {
        command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(attrs)),
        ..Default::default()
    }
}

fn retried_activity(id: &str, tq: &str, initial_interval_ms: u64) -> ScheduleActivityTaskCommandAttributes {
    ScheduleActivityTaskCommandAttributes {
        activity_id: id.to_string(),
        activity_type: Some(ActivityType {
            name: "scripted".to_string(),
        }),
        task_queue: task_queue(tq),
        start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(ProtoDuration::from_millis(initial_interval_ms)),
            backoff_coefficient: 1.0,
            maximum_attempts: 5,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn start(client: &mut FluxTemporalClient, wf_id: &str, tq: &str) -> String {
    client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: format!("start-{wf_id}"),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id
}

async fn poll_wft(client: &mut FluxTemporalClient, tq: &str) -> PollWorkflowTaskQueueResponse {
    let task = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!task.task_token.is_empty(), "no workflow task on {tq}");
    task
}

async fn complete_wft(client: &mut FluxTemporalClient, task_token: Vec<u8>, commands: Vec<Command>) {
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token,
            commands,
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn poll_activity(client: &mut FluxTemporalClient, tq: &str, identity: &str) -> PollActivityTaskQueueResponse {
    let task = client
        .poll_activity_task(PollActivityTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: identity.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!task.task_token.is_empty(), "no activity task on {tq}");
    task
}

async fn fail_activity(client: &mut FluxTemporalClient, task_token: Vec<u8>, failure: Failure, identity: &str) {
    let _: RespondActivityTaskFailedResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
            RespondActivityTaskFailedRequest {
                task_token,
                failure: Some(failure),
                identity: identity.to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn complete_activity(client: &mut FluxTemporalClient, task_token: Vec<u8>, identity: &str) {
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token,
            identity: identity.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn history_of(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str) -> Vec<HistoryEvent> {
    client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: execution(wf_id, run_id),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap()
        .events
}

fn activity_started(events: &[HistoryEvent]) -> Vec<&ActivityTaskStartedEventAttributes> {
    events
        .iter()
        .filter_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskStartedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .collect()
}

async fn unpause_activity(client: &mut FluxTemporalClient, wf_id: &str, activity_id: &str) {
    let _: ws::UnpauseActivityResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity",
            ws::UnpauseActivityRequest {
                namespace: NS.to_string(),
                execution: execution(wf_id, ""),
                identity: "operator".to_string(),
                activity: Some(ws::unpause_activity_request::Activity::Id(activity_id.to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn pause_activity(client: &mut FluxTemporalClient, wf_id: &str, activity_id: &str) {
    let _: ws::PauseActivityResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity",
            ws::PauseActivityRequest {
                namespace: NS.to_string(),
                execution: execution(wf_id, ""),
                identity: "operator".to_string(),
                activity: Some(ws::pause_activity_request::Activity::Id(activity_id.to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

// History and activities each recorded the previous attempt's failure. The one kept is the
// activity's attempt state, which follows Temporal's single `RetryLastFailure`
// (`service/history/workflow/activity.go`): an operator who reschedules a waiting activity
// clears it (`RegenerateActivityRetryTask` passes a nil failure), so the attempt that then runs
// starts with no `last_failure`, while Describe, the started event and the journal agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn previous_failure_is_one_record_that_a_reschedule_clears() {
    let mut fx = fixture("integ_prev_failure", 0x1A7E_0001).await;
    let (wf, tq) = ("wf-prev-failure", "tq-prev-failure");
    let run_id = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    complete_wft(
        &mut fx.client,
        t1.task_token,
        vec![
            schedule_activity(retried_activity("kept", tq, 1)),
            schedule_activity(retried_activity("cleared", tq, 60_000)),
        ],
    )
    .await;

    // "kept": a worker failure, then a retry that completes. "cleared": a worker failure whose
    // retry an operator reschedules by pausing and unpausing it.
    let first = poll_activity(&mut fx.client, tq, "worker-1").await;
    let second = poll_activity(&mut fx.client, tq, "worker-1").await;
    let (kept_task, cleared_task) = if first.activity_id == "kept" {
        (first, second)
    } else {
        (second, first)
    };
    fail_activity(&mut fx.client, kept_task.task_token, app_failure("kept failure"), "worker-1").await;
    fail_activity(&mut fx.client, cleared_task.task_token, app_failure("cleared failure"), "worker-1").await;
    fx.handle.advance_lease_clock_ms(50).await;
    let kept_retry = poll_activity(&mut fx.client, tq, "worker-2").await;
    assert_eq!((kept_retry.activity_id.as_str(), kept_retry.attempt), ("kept", 2));

    pause_activity(&mut fx.client, wf, "cleared").await;
    unpause_activity(&mut fx.client, wf, "cleared").await;
    let cleared_retry = poll_activity(&mut fx.client, tq, "worker-3").await;
    assert_eq!((cleared_retry.activity_id.as_str(), cleared_retry.attempt), ("cleared", 2));

    complete_activity(&mut fx.client, kept_retry.task_token, "worker-2").await;
    complete_activity(&mut fx.client, cleared_retry.task_token, "worker-3").await;

    let events = history_of(&mut fx.client, wf, &run_id).await;
    let started = activity_started(&events);
    assert_eq!(started.len(), 2);
    let by_identity = |identity: &str| {
        *started
            .iter()
            .find(|a| a.identity == identity)
            .unwrap_or_else(|| panic!("no ActivityTaskStarted by {identity}: {started:?}"))
    };
    let kept = by_identity("worker-2");
    assert_eq!(kept.attempt, 2);
    assert_eq!(kept.last_failure, Some(app_failure("kept failure")));
    let cleared = by_identity("worker-3");
    assert_eq!(cleared.attempt, 2);
    assert_eq!(cleared.last_failure, None, "a rescheduled retry starts without the old failure");

    // The record that fed both events is the activity's journaled attempt state.
    let mut replay_meta = HashMap::new();
    let mut replay_latest = HashMap::new();
    let mut replay_runs = HashMap::new();
    let _journal = MetaJournal::open_and_replay(
        &fx.dir.0,
        0,
        0,
        &mut replay_meta,
        &mut replay_latest,
        &mut replay_runs,
    )
    .unwrap();
    let root = replay_runs.get(&run_id).unwrap().0;
    let failures: Vec<Option<String>> = {
        let attempts = &replay_meta.get(&root).unwrap().activity_attempts;
        let mut v: Vec<_> = attempts
            .values()
            .map(|a| a.retry_last_failure.as_ref().map(|f| f.message.clone()))
            .collect();
        v.sort();
        v
    };
    assert_eq!(failures, vec![None, Some("kept failure".to_string())]);
}

// Finding 2.2 / 2.4, activity identities. Temporal records on `ActivityTaskStarted` the
// identity the worker polled with and on the closing event the identity that answered; an
// activity cancelled before any worker took it is closed by the workflow task that asked,
// so `ActivityTaskCanceled` carries that worker's identity
// (`handleCommandRequestCancelActivity` passes `handler.identity`; scripted capture
// `test_activity_cancelled_before_anyone_took_it` shows the workflow worker's identity).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_events_name_the_workers_that_polled_answered_and_cancelled() {
    let mut fx = fixture("integ_activity_identity", 0x1A7E_0002).await;
    let (wf, tq) = ("wf-activity-identity", "tq-activity-identity");
    let run_id = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    let mut never_taken = retried_activity("never-taken", "tq-nobody-polls", 1_000);
    never_taken.retry_policy = None;
    complete_wft(
        &mut fx.client,
        t1.task_token,
        vec![
            schedule_activity(retried_activity("ran", tq, 1_000)),
            schedule_activity(never_taken),
        ],
    )
    .await;
    let task = poll_activity(&mut fx.client, tq, "activity-poller").await;
    complete_activity(&mut fx.client, task.task_token, "activity-answerer").await;

    let t2 = poll_wft(&mut fx.client, tq).await;
    let never_taken_scheduled = t2
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(a))
                if a.activity_id == "never-taken" =>
            {
                Some(e.event_id)
            }
            _ => None,
        })
        .unwrap();
    complete_wft(
        &mut fx.client,
        t2.task_token,
        vec![Command {
            command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
            attributes: Some(command::Attributes::RequestCancelActivityTaskCommandAttributes(
                RequestCancelActivityTaskCommandAttributes {
                    scheduled_event_id: never_taken_scheduled,
                },
            )),
            ..Default::default()
        }],
    )
    .await;

    let events = history_of(&mut fx.client, wf, &run_id).await;
    let started = activity_started(&events);
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].identity, "activity-poller");
    let completed = events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskCompletedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("ActivityTaskCompleted");
    assert_eq!(completed.identity, "activity-answerer");
    let canceled = events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskCanceledEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("ActivityTaskCanceled");
    assert_eq!(canceled.started_event_id, 0);
    assert_eq!(canceled.identity, "wf-worker");
    assert!(
        events.iter().all(|e| !format!("{e:?}").contains("flux-worker")),
        "no placeholder identity once the real one is recorded"
    );
}

const START_ACTIVITY: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartActivityExecution";
const DESCRIBE_ACTIVITY: &str = "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution";
const ACTIVITY_EXECUTION_STATUS_CANCELED: i32 = 4;
const ACTIVITY_EXECUTION_STATUS_TERMINATED: i32 = 5;

async fn start_standalone(client: &mut FluxTemporalClient, activity_id: &str, tq: &str) -> String {
    let started: ws::StartActivityExecutionResponse = client
        .call_unary(
            START_ACTIVITY,
            ws::StartActivityExecutionRequest {
                namespace: NS.to_string(),
                identity: "starter".to_string(),
                request_id: format!("start-{activity_id}"),
                activity_id: activity_id.to_string(),
                activity_type: Some(ActivityType {
                    name: "Standalone".to_string(),
                }),
                task_queue: task_queue(tq),
                start_to_close_timeout: Some(ProtoDuration::from_millis(60_000)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    started.run_id
}

fn outcome_failure(
    outcome: &flux_proto::temporal::api::activity::v1::ActivityExecutionOutcome,
) -> Option<&Failure> {
    use flux_proto::temporal::api::activity::v1::activity_execution_outcome::Value;
    match outcome.value.as_ref() {
        Some(Value::Failure(f)) => Some(f),
        _ => None,
    }
}

/// Describes a standalone activity with its outcome once the shard has closed it.
async fn closed_outcome(
    client: &mut FluxTemporalClient,
    activity_id: &str,
    run_id: &str,
    status: i32,
) -> flux_proto::temporal::api::activity::v1::ActivityExecutionOutcome {
    for _ in 0..200 {
        let described: ws::DescribeActivityExecutionResponse = client
            .call_unary(
                DESCRIBE_ACTIVITY,
                ws::DescribeActivityExecutionRequest {
                    namespace: NS.to_string(),
                    activity_id: activity_id.to_string(),
                    run_id: run_id.to_string(),
                    include_outcome: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        if described.info.as_ref().is_some_and(|i| i.status == status) {
            return described.outcome.expect("outcome of a closed activity");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("standalone activity {activity_id} never reached status {status}");
}

// The standalone-activity code labelled `retry_state: 5` as CANCEL_REQUESTED; 5 is
// RETRY_STATE_RETRY_POLICY_NOT_SET and cancel-requested is 7 (`temporal/api/enums/v1/workflow.proto`).
// Neither is what Temporal reports: a cancelled or terminated standalone activity records no
// retry state (`chasm/lib/activity/statemachine.go`, `applyCanceled` and `applyTerminated`
// leave `Outcome.RetryState` unset), and its functional tests expect
// RETRY_STATE_UNSPECIFIED for both (`tests/activity_standalone_test.go`,
// `TestPollActivityExecution` "cancellation" and "termination").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_or_terminated_standalone_activity_reports_no_retry_state() {
    let mut fx = fixture("integ_standalone_outcome", 0x1A7E_0003).await;
    let tq = "tq-standalone-outcome";

    let run_id = start_standalone(&mut fx.client, "sa-cancelled", tq).await;
    poll_activity(&mut fx.client, tq, "worker-1").await;
    let _: ws::RequestCancelActivityExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelActivityExecution",
            ws::RequestCancelActivityExecutionRequest {
                namespace: NS.to_string(),
                activity_id: "sa-cancelled".to_string(),
                run_id: run_id.clone(),
                identity: "client".to_string(),
                request_id: "cancel-sa".to_string(),
                reason: "no longer needed".to_string(),
            },
        )
        .await
        .unwrap();
    let _: RespondActivityTaskCanceledByIdResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById",
            RespondActivityTaskCanceledByIdRequest {
                namespace: NS.to_string(),
                run_id: run_id.clone(),
                activity_id: "sa-cancelled".to_string(),
                identity: "worker-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cancelled =
        closed_outcome(&mut fx.client, "sa-cancelled", &run_id, ACTIVITY_EXECUTION_STATUS_CANCELED).await;
    assert_eq!(cancelled.retry_state, RETRY_STATE_UNSPECIFIED);
    assert!(outcome_failure(&cancelled).is_some_and(|f| f.canceled_failure_info_ref().is_some()));

    let run_id = start_standalone(&mut fx.client, "sa-terminated", tq).await;
    let _: ws::TerminateActivityExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/TerminateActivityExecution",
            ws::TerminateActivityExecutionRequest {
                namespace: NS.to_string(),
                activity_id: "sa-terminated".to_string(),
                run_id: run_id.clone(),
                identity: "client".to_string(),
                request_id: "terminate-sa".to_string(),
                reason: "test termination".to_string(),
            },
        )
        .await
        .unwrap();
    let terminated =
        closed_outcome(&mut fx.client, "sa-terminated", &run_id, ACTIVITY_EXECUTION_STATUS_TERMINATED).await;
    assert_eq!(terminated.retry_state, RETRY_STATE_UNSPECIFIED);
    assert!(outcome_failure(&terminated).is_some_and(|f| f.terminated_failure_info_ref().is_some()));
}

// Standalone-activity List and Count run the workflow query checker with `ActivityId` and
// `ActivityType` as attributes. The checker must accept both names and still refuse what it
// refuses for workflows (finding 1.6): an unknown execution status, a bare word on the right,
// and a `GROUP BY` on anything but `ExecutionStatus`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_queries_accept_activity_attributes_and_keep_the_type_checks() {
    let mut fx = fixture("integ_activity_query", 0x1A7E_0004).await;
    start_standalone(&mut fx.client, "q-a", "tq-q").await;
    start_standalone(&mut fx.client, "q-b", "tq-q").await;

    const LIST: &str = "/temporal.api.workflowservice.v1.WorkflowService/ListActivityExecutions";
    const COUNT: &str = "/temporal.api.workflowservice.v1.WorkflowService/CountActivityExecutions";
    let list = |query: &str| ws::ListActivityExecutionsRequest {
        namespace: NS.to_string(),
        query: query.to_string(),
        ..Default::default()
    };
    let page: ws::ListActivityExecutionsResponse = fx
        .client
        .call_unary(LIST, list("ActivityId = 'q-a' AND ActivityType = 'Standalone'"))
        .await
        .unwrap();
    let ids: Vec<&str> = page.executions.iter().map(|e| e.activity_id.as_str()).collect();
    assert_eq!(ids, ["q-a"]);
    let counted: ws::CountActivityExecutionsResponse = fx
        .client
        .call_unary(
            COUNT,
            ws::CountActivityExecutionsRequest {
                namespace: NS.to_string(),
                query: "ActivityType = 'Standalone' GROUP BY ExecutionStatus".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(counted.count, 2);

    for refused in [
        "ExecutionStatus = 'Bogus'",
        "ActivityId = qa",
        "StartTime > 'yesterday'",
    ] {
        let err = fx
            .client
            .call_unary::<_, ws::ListActivityExecutionsResponse>(LIST, list(refused))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{refused}");
    }
    let err = fx
        .client
        .call_unary::<_, ws::CountActivityExecutionsResponse>(
            COUNT,
            ws::CountActivityExecutionsRequest {
                namespace: NS.to_string(),
                query: "GROUP BY ActivityType".to_string(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

async fn describe_info(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str) -> WorkflowExecutionInfo {
    client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: execution(wf_id, run_id),
        })
        .await
        .unwrap()
        .workflow_execution_info
        .unwrap()
}

/// Finding 2.1: `history_length` is the number of events the history call returns.
async fn assert_history_length_matches(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str) {
    let events = history_of(client, wf_id, run_id).await;
    let info = describe_info(client, wf_id, run_id).await;
    assert_eq!(
        info.history_length,
        events.len() as i64,
        "Describe.history_length disagrees with GetWorkflowExecutionHistory for run {run_id}"
    );
    assert_eq!(events.last().unwrap().event_id, events.len() as i64);
}

fn complete_workflow_cmd() -> Command {
    Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes::default(),
        )),
        ..Default::default()
    }
}

// A reset copies the base run's events up to the reset point (Temporal's resetter replays the
// base history into the new run), so the copied events must be the base run's own, including
// what history and activities now record beside the DAG: the workers of each workflow task and
// activity, a signal's request id and a cancellation's requester. The reset marker events
// count in `history_length` like any other (finding 2.1 for a reset run).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_run_copies_recorded_facts_and_counts_its_marker() {
    let mut fx = fixture("integ_reset_copy", 0x1A7E_0005).await;
    let (wf, tq) = ("wf-reset-copy", "tq-reset-copy");
    let base_run = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    complete_wft(
        &mut fx.client,
        t1.task_token,
        vec![schedule_activity(retried_activity("a1", tq, 1))],
    )
    .await;
    let attempt = poll_activity(&mut fx.client, tq, "act-worker-1").await;
    fail_activity(&mut fx.client, attempt.task_token, app_failure("first try"), "act-worker-1").await;
    fx.handle.advance_lease_clock_ms(50).await;
    let attempt = poll_activity(&mut fx.client, tq, "act-worker-2").await;
    complete_activity(&mut fx.client, attempt.task_token, "act-worker-2").await;
    fx.client
        .signal_workflow_execution(SignalWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: execution(wf, ""),
            signal_name: "go".to_string(),
            identity: "signaller".to_string(),
            request_id: "signal-request-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    fx.client
        .request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: execution(wf, ""),
            identity: "canceller".to_string(),
            reason: "asked to stop".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let t2 = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, t2.task_token, vec![complete_workflow_cmd()]).await;
    let base_events = history_of(&mut fx.client, wf, &base_run).await;
    assert_history_length_matches(&mut fx.client, wf, &base_run).await;
    let finish_event_id = base_events
        .iter()
        .rev()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .unwrap()
        .event_id;
    let copied = (finish_event_id - 1) as usize;

    let reset: ws::ResetWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
            ws::ResetWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf, &base_run),
                reason: "integration reset".to_string(),
                workflow_task_finish_event_id: finish_event_id,
                request_id: "integration-reset-1".to_string(),
                identity: "resetter".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let new_run = reset.run_id;

    let pending = history_of(&mut fx.client, wf, &new_run).await;
    assert_eq!(
        pending[..copied],
        base_events[..copied],
        "the copied events differ from the base run's"
    );
    assert!(
        pending.iter().all(|e| !format!("{e:?}").contains("flux-worker")),
        "a copied event lost the identity the base run recorded"
    );
    assert_eq!(pending[copied].event_type, EVENT_TYPE_WORKFLOW_TASK_FAILED);
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;

    let t3 = poll_wft(&mut fx.client, tq).await;
    assert_eq!(t3.workflow_execution.as_ref().unwrap().run_id, new_run);
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;
    complete_wft(&mut fx.client, t3.task_token, vec![complete_workflow_cmd()]).await;
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;
    assert_history_length_matches(&mut fx.client, wf, &base_run).await;

    // Reset the base run again, to its first workflow task: the signal now comes after the
    // reset point and is reapplied, keeping its request id (`workflow_resetter.go` passes the
    // base event's `request_id` to `AddWorkflowExecutionSignaled`).
    let first_finish = base_events
        .iter()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .unwrap()
        .event_id;
    let reset: ws::ResetWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
            ws::ResetWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf, &base_run),
                reason: "integration reset to the first task".to_string(),
                workflow_task_finish_event_id: first_finish,
                request_id: "integration-reset-2".to_string(),
                identity: "resetter".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let reapplied_run = reset.run_id;
    let events = history_of(&mut fx.client, wf, &reapplied_run).await;
    let reapplied = events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("the signal is reapplied to the new run");
    assert_eq!(reapplied.signal_name, "go");
    assert_eq!(reapplied.request_id, "signal-request-1");
    assert_eq!(reapplied.identity, "signaller");
    assert_history_length_matches(&mut fx.client, wf, &reapplied_run).await;
}

// Every `.flux.meta` frame is dispatched on its first byte in one `match` during replay
// (`MetaJournal::apply_frames_slice`); main uses the literal tags 1 to 34. The record kinds the
// parity branches added share that space, and a node that predates one skips it as unknown, so
// a number reused for another meaning would be applied as the wrong record.
#[test]
fn journal_record_kinds_added_by_the_parity_branches_are_unique() {
    const MAIN_LAST_TAG: u8 = 34;
    let added = [
        ("history fidelity", fidelity_records::META_TAG_FIDELITY),
        ("reset state", reset_workflow::META_REC_RESET_STATE),
        ("activity attempt", crate::activity_parity::META_FRAME_ACTIVITY_ATTEMPT),
        ("workflow task turn note", crate::wft_lifecycle::META_TAG_WFT_TURN_NOTE),
        ("workflow task closed", crate::wft_lifecycle::META_TAG_WFT_CLOSED),
        ("sticky queue change", crate::wft_lifecycle::META_TAG_STICKY_CHANGE),
        ("compaction epoch", META_TAG_COMPACTION_EPOCH),
        ("workflow pause", crate::wft_lifecycle::META_TAG_WORKFLOW_PAUSE),
        ("schedule upsert", META_TAG_SCHEDULE_UPSERT),
        ("schedule delete", META_TAG_SCHEDULE_DELETE),
    ];
    for (i, (name, tag)) in added.iter().enumerate() {
        assert!(*tag > MAIN_LAST_TAG, "{name} reuses main's tag {tag}");
        for (other, other_tag) in &added[i + 1..] {
            assert_ne!(tag, other_tag, "{name} and {other} share tag {tag}");
        }
    }
}

// ---------------------------------------------------------------------------
// Workflow-task lifecycle together with reset, history and activities
// ---------------------------------------------------------------------------

fn start_timer_cmd(timer_id: &str) -> Command {
    Command {
        command_type: COMMAND_TYPE_START_TIMER,
        attributes: Some(command::Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: timer_id.to_string(),
                start_to_fire_timeout: Some(ProtoDuration::from_millis(3_600_000)),
            },
        )),
        ..Default::default()
    }
}

fn sticky_queue(name: &str, normal: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_STICKY,
        normal_name: normal.to_string(),
    }
}

async fn poll_sticky(client: &mut FluxTemporalClient, sticky: &str, normal: &str) -> PollWorkflowTaskQueueResponse {
    let task = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: Some(sticky_queue(sticky, normal)),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!task.task_token.is_empty(), "no workflow task on sticky queue {sticky}");
    task
}

async fn complete_wft_sticky(
    client: &mut FluxTemporalClient,
    task_token: Vec<u8>,
    commands: Vec<Command>,
    sticky: &str,
    normal: &str,
) {
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token,
            commands,
            identity: "wf-worker".to_string(),
            sticky_attributes: Some(StickyExecutionAttributes {
                worker_task_queue: Some(sticky_queue(sticky, normal)),
                schedule_to_start_timeout: Some(ProtoDuration::from_millis(5_000)),
            }),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn fail_wft(client: &mut FluxTemporalClient, task_token: Vec<u8>, cause: i32) {
    let _: RespondWorkflowTaskFailedResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
            RespondWorkflowTaskFailedRequest {
                task_token,
                cause,
                failure: Some(app_failure("replay failed")),
                identity: "wf-worker".to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn signal(client: &mut FluxTemporalClient, wf_id: &str, name: &str) {
    client
        .signal_workflow_execution(SignalWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: execution(wf_id, ""),
            signal_name: name.to_string(),
            identity: "signaller".to_string(),
            request_id: format!("{wf_id}-{name}"),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn reset_to(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str, finish_event_id: i64) -> String {
    let reset: ws::ResetWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
            ws::ResetWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf_id, run_id),
                reason: "integration reset".to_string(),
                workflow_task_finish_event_id: finish_event_id,
                request_id: format!("reset-{wf_id}-{finish_event_id}"),
                identity: "resetter".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    reset.run_id
}

fn event_types(events: &[HistoryEvent]) -> Vec<i32> {
    events.iter().map(|e| e.event_type).collect()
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

fn reset_marker(event: &HistoryEvent) -> &WorkflowTaskFailedEventAttributes {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a))
            if a.cause == WorkflowTaskFailedCause::ResetWorkflow as i32 =>
        {
            a
        }
        other => panic!("event {} is not the reset marker: {other:?}", event.event_id),
    }
}

fn scheduled_kind(event: &HistoryEvent) -> i32 {
    match event.attributes.as_ref() {
        Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => {
            a.task_queue.as_ref().map_or(0, |q| q.kind)
        }
        other => panic!("event {} is not WorkflowTaskScheduled: {other:?}", event.event_id),
    }
}

/// The id of the event after the last `WorkflowTaskStarted`: a reset there lands on that task.
fn after_last_task_start(events: &[HistoryEvent]) -> i64 {
    events
        .iter()
        .rev()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_STARTED)
        .unwrap()
        .event_id
        + 1
}

// Temporal's resetter replays the base history into the new run, so every event before the reset
// point is the base run's own. What the workflow-task records add to the steps (journal frames
// 35-37) must come along: a signal buffered behind a task is written after that task's events,
// a failed task keeps its events, and a task scheduled while the run was sticky names the sticky
// queue. The reset itself fails the task it lands on and clears the sticky queue, so the new
// task goes to the normal queue (`failWorkflowTask`: `ClearStickyTaskQueue`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_copies_the_workflow_task_records_of_its_prefix() {
    let mut fx = fixture("integ_reset_wft", 0x1A7E_0101).await;
    let (wf, tq, sticky) = ("wf-reset-wft", "tq-reset-wft", "tq-reset-wft-sticky");
    let base_run = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    signal(&mut fx.client, wf, "s0").await;
    complete_wft_sticky(&mut fx.client, t1.task_token, vec![start_timer_cmd("t1")], sticky, tq).await;
    let t2 = poll_sticky(&mut fx.client, sticky, tq).await;
    fail_wft(&mut fx.client, t2.task_token, 21).await;
    let t3 = poll_wft(&mut fx.client, tq).await;
    signal(&mut fx.client, wf, "s2").await;
    complete_wft_sticky(&mut fx.client, t3.task_token, vec![start_timer_cmd("t2")], sticky, tq).await;
    let t4 = poll_sticky(&mut fx.client, sticky, tq).await;
    complete_wft_sticky(&mut fx.client, t4.task_token, vec![start_timer_cmd("t3")], sticky, tq).await;
    signal(&mut fx.client, wf, "s3").await;
    let t5 = poll_sticky(&mut fx.client, sticky, tq).await;
    complete_wft_sticky(&mut fx.client, t5.task_token, vec![start_timer_cmd("t4")], sticky, tq).await;

    let base = history_of(&mut fx.client, wf, &base_run).await;
    assert_eq!(
        event_types(&base),
        [
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_TIMER_STARTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_TIMER_STARTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_TIMER_STARTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_TIMER_STARTED,
        ]
    );
    assert_eq!(scheduled_kind(&base[6]), TASK_QUEUE_KIND_STICKY);
    assert_eq!(scheduled_kind(&base[9]), TASK_QUEUE_KIND_NORMAL);
    assert_eq!(scheduled_kind(&base[14]), TASK_QUEUE_KIND_STICKY);

    let finish = after_last_task_start(&base);
    let new_run = reset_to(&mut fx.client, wf, &base_run, finish).await;
    let events = history_of(&mut fx.client, wf, &new_run).await;
    let copied = (finish - 1) as usize;
    assert_eq!(events[..copied], base[..copied], "the copied events differ from the base run's");
    assert_eq!(
        event_types(&events[copied..]),
        [EVENT_TYPE_WORKFLOW_TASK_FAILED, EVENT_TYPE_WORKFLOW_TASK_SCHEDULED]
    );
    let marker = reset_marker(&events[copied]);
    assert_eq!((marker.scheduled_event_id, marker.started_event_id), (20, 21));
    assert_eq!(scheduled_kind(&events[copied + 1]), TASK_QUEUE_KIND_NORMAL);
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;

    let t6 = poll_wft(&mut fx.client, tq).await;
    assert_eq!(t6.workflow_execution.unwrap().run_id, new_run);
    complete_wft(&mut fx.client, t6.task_token, vec![complete_workflow_cmd()]).await;
    let finished = history_of(&mut fx.client, wf, &new_run).await;
    assert_eq!(finished[..copied], base[..copied]);
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;
}

// A signal that arrived while the task was started is buffered on Temporal and written after
// the task's events, so a reset to that task leaves it after the reset point: it is reapplied
// after the marker, and the new task is scheduled after it (`workflow_resetter.go`: reapply,
// then `ScheduleWorkflowTask`). The step that recorded it comes before the task's own steps,
// so the copy cannot simply end at the task's first step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_signal_buffered_behind_the_reset_task_is_reapplied_after_the_marker() {
    let mut fx = fixture("integ_reset_buffered", 0x1A7E_0102).await;
    let (wf, tq) = ("wf-reset-buffered", "tq-reset-buffered");
    let base_run = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, t1.task_token, vec![start_timer_cmd("t1")]).await;
    signal(&mut fx.client, wf, "s1").await;
    let t2 = poll_wft(&mut fx.client, tq).await;
    signal(&mut fx.client, wf, "s2").await;
    complete_wft(&mut fx.client, t2.task_token, vec![start_timer_cmd("t2")]).await;
    let base = history_of(&mut fx.client, wf, &base_run).await;
    assert_eq!(signal_names(&base), ["s1", "s2"]);
    assert_eq!(base[10].event_type, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED);

    let finish = after_last_task_start(&base);
    assert_eq!(finish, 9);
    let new_run = reset_to(&mut fx.client, wf, &base_run, finish).await;
    let events = history_of(&mut fx.client, wf, &new_run).await;
    assert_eq!(events[..8], base[..8]);
    assert_eq!(
        event_types(&events[8..]),
        [
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        ]
    );
    assert_eq!(signal_names(&events), ["s1", "s2"]);
    let marker = reset_marker(&events[8]);
    assert_eq!((marker.scheduled_event_id, marker.started_event_id), (7, 8));
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;
}

// A signal that arrived after the task was scheduled and before it started follows the task's
// WorkflowTaskScheduled. A reset to that task copies the signal, and with it the scheduled event
// it follows: the marker refers to that event instead of writing the task's scheduling twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_marker_refers_to_the_copied_scheduled_event_of_its_task() {
    let mut fx = fixture("integ_reset_sched", 0x1A7E_0103).await;
    let (wf, tq) = ("wf-reset-sched", "tq-reset-sched");
    let base_run = start(&mut fx.client, wf, tq).await;
    let t1 = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, t1.task_token, vec![start_timer_cmd("t1")]).await;
    signal(&mut fx.client, wf, "s1").await;
    signal(&mut fx.client, wf, "s2").await;
    let t2 = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, t2.task_token, vec![start_timer_cmd("t2")]).await;
    let base = history_of(&mut fx.client, wf, &base_run).await;
    assert_eq!(
        event_types(&base[5..9]),
        [
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
        ]
    );

    let finish = after_last_task_start(&base);
    let new_run = reset_to(&mut fx.client, wf, &base_run, finish).await;
    let events = history_of(&mut fx.client, wf, &new_run).await;
    assert_eq!(events[..9], base[..9]);
    assert_eq!(
        event_types(&events[9..]),
        [EVENT_TYPE_WORKFLOW_TASK_FAILED, EVENT_TYPE_WORKFLOW_TASK_SCHEDULED]
    );
    let marker = reset_marker(&events[9]);
    assert_eq!((marker.scheduled_event_id, marker.started_event_id), (7, 9));
    assert_history_length_matches(&mut fx.client, wf, &new_run).await;
    let t3 = poll_wft(&mut fx.client, tq).await;
    assert_eq!(t3.started_event_id, 12);
}

// Temporal `TestTerminateWorkflowOnMessageTooLargeFailure`: a worker that reports its answer
// was too large has the run terminated in the same call (`respondworkflowtaskfailed`:
// `TerminateWorkflow`), which fails the started task as FORCE_CLOSE_COMMAND, flushes the
// buffered signal and closes the run; no retry is scheduled and the worker's cause is not
// recorded. Expected history, from that test: Started, Scheduled, Started, Failed, Signaled,
// Terminated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oversized_task_answer_terminates_the_run_in_the_same_call() {
    let mut fx = fixture("integ_oversize", 0x1A7E_0104).await;
    let (wf, tq) = ("wf-oversize", "tq-oversize");
    let run = start(&mut fx.client, wf, tq).await;
    let task = poll_wft(&mut fx.client, tq).await;
    signal(&mut fx.client, wf, "buffered-signal").await;
    fail_wft(&mut fx.client, task.task_token, 36).await;

    let info = describe_info(&mut fx.client, wf, &run).await;
    assert_eq!(info.status, WORKFLOW_EXECUTION_STATUS_TERMINATED);
    let events = history_of(&mut fx.client, wf, &run).await;
    assert_eq!(
        event_types(&events),
        [
            EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
            EVENT_TYPE_WORKFLOW_TASK_FAILED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        ]
    );
    let Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(failed)) =
        events[3].attributes.as_ref()
    else {
        unreachable!()
    };
    assert_eq!(failed.cause, WorkflowTaskFailedCause::ForceCloseCommand as i32);
    assert_eq!(failed.identity, "history-service");
    let Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(terminated)) =
        events[5].attributes.as_ref()
    else {
        unreachable!()
    };
    assert_eq!(terminated.reason, "GrpcMessageTooLarge");
    assert_eq!(terminated.identity, "history-service");
    assert_history_length_matches(&mut fx.client, wf, &run).await;
}

// Finding 2.1 with the events the workflow-task lifecycle now writes: `history_length` stays the
// number of events the history call returns while a task times out, while a retry is out, while
// a signal waits behind a started task and once it is written after that task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_length_counts_timed_out_tasks_and_buffered_signals() {
    let mut fx = fixture("integ_len_wft", 0x1A7E_0105).await;
    let (wf, tq) = ("wf-len-wft", "tq-len-wft");
    let run = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            workflow_task_timeout: Some(ProtoDuration::from_millis(1_000)),
            request_id: format!("start-{wf}"),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id;
    let _abandoned = poll_wft(&mut fx.client, tq).await;
    assert_history_length_matches(&mut fx.client, wf, &run).await;
    assert_eq!(fx.handle.advance_lease_clock_ms(1_500).await, 1);
    let timed_out = history_of(&mut fx.client, wf, &run).await;
    assert!(timed_out
        .iter()
        .any(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT));
    assert_history_length_matches(&mut fx.client, wf, &run).await;

    let retry = poll_wft(&mut fx.client, tq).await;
    assert_eq!(retry.attempt, 2);
    assert_history_length_matches(&mut fx.client, wf, &run).await;
    signal(&mut fx.client, wf, "behind-the-task").await;
    assert_history_length_matches(&mut fx.client, wf, &run).await;
    complete_wft(&mut fx.client, retry.task_token, vec![start_timer_cmd("t1")]).await;
    let events = history_of(&mut fx.client, wf, &run).await;
    assert_eq!(
        event_types(&events[events.len() - 2..]),
        [EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, EVENT_TYPE_WORKFLOW_TASK_SCHEDULED]
    );
    assert_history_length_matches(&mut fx.client, wf, &run).await;
}

// `Describe` counts the history the history call returns, and a first task held back by a start
// delay is not in it yet (Temporal schedules it when the delay ends).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_length_leaves_out_a_first_task_held_back_by_a_start_delay() {
    let mut fx = fixture("integ_len_delay", 0x1A7E_0106).await;
    let (wf, tq) = ("wf-len-delay", "tq-len-delay");
    let run = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            workflow_start_delay: Some(ProtoDuration::from_millis(3_600_000)),
            request_id: format!("start-{wf}"),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id;
    let events = history_of(&mut fx.client, wf, &run).await;
    assert_eq!(event_types(&events), [EVENT_TYPE_WORKFLOW_EXECUTION_STARTED]);
    assert_history_length_matches(&mut fx.client, wf, &run).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn archived_closed_history_keeps_the_closing_worker_and_matches_listed_size() {
    let dir = ScopedTestDir::new("integ_arch_worker");
    let cfg = ShardConfig {
        max_hot_executions: 8,
        ..ShardConfig::default()
    };
    let (_handle, _addr, mut client) = spawn_test_edge(0x1A7E_0107, dir.0.clone(), cfg).await;
    let (wf, tq) = ("wf-arch-worker", "tq-arch-worker");
    let run = start(&mut client, wf, tq).await;
    let wft = poll_wft(&mut client, tq).await;
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            identity: "worker-closing-99".to_string(),
            binary_checksum: "cs-closing-99".to_string(),
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                    CompleteWorkflowExecutionCommandAttributes::default(),
                )),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();

    let desc_hot: DescribeWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
            DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: execution(wf, &run),
            },
        )
        .await
        .unwrap();
    let listed: ListWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        desc_hot.workflow_execution_info.unwrap().history_size_bytes,
        listed.executions[0].history_size_bytes
    );

    for i in 0..7 {
        let _ = start(&mut client, &format!("evict-arch-{i}"), "tq-evict").await;
    }
    let arch_resp = client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: execution(wf, &run),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(arch_resp.archived);
    let comp = arch_resp
        .history
        .unwrap()
        .events
        .into_iter()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
        .unwrap();
    let Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(attrs)) =
        comp.attributes
    else {
        panic!("missing completed attrs");
    };
    assert_eq!(attrs.identity, "worker-closing-99");
    assert_eq!(attrs.binary_checksum, "cs-closing-99");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fork_branches_track_sticky_queues_independently() {
    let mut fx = fixture("integ_fork_sticky", 0x1A7E_0108).await;
    let (wf, tq) = ("wf-fork-sticky-indep", "tq-fork-sticky");
    let run = start(&mut fx.client, wf, tq).await;
    let wft0 = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, wft0.task_token, vec![start_timer_cmd("t0")]).await;

    let fork: ForkWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ForkWorkflowExecution",
            ForkWorkflowExecutionRequest {
                namespace: NS.to_string(),
                parent_execution: execution(wf, &run),
                branch_count: 2,
                request_id: "fork-sticky-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let b1 = fork.child_executions[0].run_id.clone();
    let b2 = fork.child_executions[1].run_id.clone();

    for (idx, br) in [(1, b1.clone()), (2, b2.clone())] {
        fx.client
            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf, &br),
                signal_name: "step1".to_string(),
                request_id: format!("sig1-{idx}"),
                ..Default::default()
            })
            .await
            .unwrap();
        let polled = poll_wft(&mut fx.client, tq).await;
        assert_eq!(polled.workflow_execution.as_ref().unwrap().run_id, br);
        fx.client
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: polled.task_token,
                identity: "sticky-w".to_string(),
                sticky_attributes: Some(
                    flux_proto::temporal::api::taskqueue::v1::StickyExecutionAttributes {
                        worker_task_queue: Some(TaskQueue {
                            name: "shared-worker-sticky".to_string(),
                            kind: TASK_QUEUE_KIND_STICKY,
                            normal_name: tq.to_string(),
                        }),
                        schedule_to_start_timeout: Some(ProtoDuration::from_millis(5_000)),
                    },
                ),
                commands: vec![start_timer_cmd(&format!("tb-{idx}"))],
                ..Default::default()
            })
            .await
            .unwrap();
    }

    for (idx, br) in [(1, b1.clone()), (2, b2.clone())] {
        fx.client
            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf, &br),
                signal_name: "step2".to_string(),
                request_id: format!("sig2-{idx}"),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    for br in [b1, b2] {
        let events = history_of(&mut fx.client, wf, &br).await;
        let last_tq = events
            .iter()
            .rev()
            .find_map(|e| match e.attributes.as_ref()? {
                history_event::Attributes::WorkflowTaskScheduledEventAttributes(a) => {
                    Some(a.task_queue.as_ref()?.name.clone())
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(last_tq, "shared-worker-sticky");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continued_as_new_close_event_filter_matches_full_history_and_past_cron_is_refused() {
    let mut fx = fixture("integ_can_close_and_cron", 0x1A7E_0109).await;

    let past_err = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: "wf-past-cron".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue("tq-past"),
            cron_schedule: "0 0 * * * 2020".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(past_err.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        past_err.message(),
        "invalid CronSchedule, no time can be found to satisfy the schedule"
    );

    let (wf, tq) = ("wf-can-close-match", "tq-can-close");
    let run = start(&mut fx.client, wf, tq).await;
    signal(&mut fx.client, wf, "extra").await;
    let polled = poll_wft(&mut fx.client, tq).await;
    complete_wft(
        &mut fx.client,
        polled.task_token,
        vec![Command {
            command_type: COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
            attributes: Some(
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    ContinueAsNewWorkflowExecutionCommandAttributes {
                        workflow_type: Some(WorkflowType {
                            name: "Scripted".to_string(),
                        }),
                        task_queue: task_queue(tq),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
    )
    .await;

    let full = history_of(&mut fx.client, wf, &run).await;
    let close_only = fx
        .client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: execution(wf, &run),
            history_event_filter_type:
                flux_proto::temporal::api::enums::v1::HistoryEventFilterType::CloseEvent as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap()
        .events;
    assert_eq!(close_only.len(), 1);
    assert_eq!(close_only[0].event_id, full.last().unwrap().event_id);
    assert_eq!(close_only[0].event_id, 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_refreshes_run_expiration_time_in_describe_and_clamps_to_execution_timeout() {
    let mut fx = fixture("integ_reset_run_exp", 0x1A7E_010A).await;
    let (wf, tq) = ("wf-reset-run-exp", "tq-reset-run-exp");
    let run = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            workflow_execution_timeout: Some(ProtoDuration::from_millis(5_000)),
            workflow_run_timeout: Some(ProtoDuration::from_millis(10_000)),
            request_id: "start-reset-exp".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id;

    let desc0: DescribeWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
            DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: execution(wf, &run),
            },
        )
        .await
        .unwrap();
    let ext0 = desc0.workflow_extended_info.unwrap();
    let run_exp0 = ext0.run_expiration_time.unwrap().to_epoch_millis();
    let exec_exp0 = ext0.execution_expiration_time.unwrap().to_epoch_millis();
    assert_eq!(run_exp0, exec_exp0);

    let polled = poll_wft(&mut fx.client, tq).await;
    complete_wft(&mut fx.client, polled.task_token, vec![start_timer_cmd("t1")]).await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    let reset_resp: ws::ResetWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution",
            ws::ResetWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf, &run),
                workflow_task_finish_event_id: 4,
                request_id: "reset-exp-1".to_string(),
                reason: "refresh".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let desc1: DescribeWorkflowExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
            DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: execution(wf, &reset_resp.run_id),
            },
        )
        .await
        .unwrap();
    let ext1 = desc1.workflow_extended_info.unwrap();
    let run_exp1 = ext1.run_expiration_time.unwrap().to_epoch_millis();
    let exec_exp1 = ext1.execution_expiration_time.unwrap().to_epoch_millis();
    assert_eq!(run_exp1, exec_exp1);
    assert!(run_exp1 >= run_exp0 + 100);
}

#[tokio::test]
async fn attached_queries_delivered_on_inline_heartbeat_and_rebuffered_on_wft_failure() {
    let mut fx = fixture("attached_queries_inline_wft", 9101).await;
    let wf = "wf-attached-query-heartbeat";
    let tq = "tq-attached-query-heartbeat";

    let run = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "LocalActivityWf".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: "start-aq-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id;

    // 1. Lease WFT1 (simulating an open local-activity turn).
    let wft1 = poll_wft(&mut fx.client, tq).await;
    assert!(wft1.queries.is_empty());

    // 2. While WFT1 is leased, launch a consistent QueryWorkflow RPC in the background.
    let mut query_cli = fx.client.clone();
    let run_for_q = run.clone();
    let q_handle = tokio::spawn(async move {
        query_cli
            .query_workflow(QueryWorkflowRequest {
                namespace: NS.to_string(),
                execution: execution(wf, &run_for_q),
                query: Some(WorkflowQuery {
                    query_type: "activity_result".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;

    // 3. Complete WFT1 as a local-activity heartbeat (`force_create_new_workflow_task = true`,
    //    `return_new_workflow_task = true`): the inline WFT2 must carry the attached query!
    let hb_resp = fx
        .client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "worker-la".to_string(),
            force_create_new_workflow_task: true,
            return_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let wft2 = hb_resp.workflow_task.expect("inline WFT2 returned");
    assert_eq!(wft2.queries.len(), 1);
    let (qid2, qproto2) = wft2.queries.iter().next().unwrap();
    assert_eq!(qproto2.query_type, "activity_result");

    // 4. Fail WFT2: the attached query must be re-buffered onto WFT3 rather than lost!
    let _: RespondWorkflowTaskFailedResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
            RespondWorkflowTaskFailedRequest {
                task_token: wft2.task_token,
                cause: WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure as i32,
                failure: Some(app_failure("transient panic")),
                identity: "worker-la".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let wft3 = poll_wft(&mut fx.client, tq).await;
    assert_eq!(wft3.queries.len(), 1);
    let (qid3, qproto3) = wft3.queries.iter().next().unwrap();
    assert_eq!(qproto3.query_type, "activity_result");
    let _ = qid2;

    // 5. Answer `query_results[qid3]` on normal WFT3 completion and verify `QueryWorkflow` resolves!
    let mut query_results = std::collections::HashMap::new();
    query_results.insert(
        qid3.clone(),
        WorkflowQueryResult {
            result_type: QUERY_RESULT_TYPE_ANSWERED,
            answer: Some(Payloads::from_single_bytes(b"\"Error: CancelledError\"".to_vec())),
            ..Default::default()
        },
    );
    fx.client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft3.task_token,
            identity: "worker-la".to_string(),
            query_results,
            ..Default::default()
        })
        .await
        .unwrap();

    let q_resp = tokio::time::timeout(Duration::from_secs(2), q_handle)
        .await
        .expect("QueryWorkflow must resolve without timing out")
        .unwrap()
        .unwrap();
    assert_eq!(
        q_resp.query_result.unwrap().first_bytes(),
        b"\"Error: CancelledError\""
    );
}

#[tokio::test]
async fn short_timer_fires_while_local_activity_heartbeat_holds_wft_lease() {
    let mut fx = fixture("timer_during_inline_wft_hb", 9102).await;
    let wf = "wf-timer-during-la-heartbeat";
    let tq = "tq-timer-during-la-heartbeat";

    let run = fx
        .client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "CancelLocalActWf".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: "start-timer-hb-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .run_id;

    // 1. WFT1 starts a 10ms timer while keeping a local activity open via inline WFT2 heartbeat.
    let wft1 = poll_wft(&mut fx.client, tq).await;
    let cmd_timer = Command {
        command_type: COMMAND_TYPE_START_TIMER,
        attributes: Some(command::Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: "la-cancel-timer".to_string(),
                start_to_fire_timeout: Some(ProtoDuration::from_millis(10)),
            },
        )),
        ..Default::default()
    };
    let hb1 = fx
        .client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft1.task_token,
            identity: "worker-la".to_string(),
            commands: vec![cmd_timer],
            force_create_new_workflow_task: true,
            return_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let wft2 = hb1.workflow_task.expect("inline WFT2 returned");

    // 2. Sleep 60ms while WFT2 is actively leased so the 10ms timer fires during the lease.
    tokio::time::sleep(Duration::from_millis(60)).await;

    // 3. Complete WFT2 with another heartbeat (`return_new_workflow_task = true`):
    //    inline WFT3 MUST contain `EVENT_TYPE_TIMER_FIRED` for `"la-cancel-timer"`!
    let hb2 = fx
        .client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft2.task_token,
            identity: "worker-la".to_string(),
            force_create_new_workflow_task: true,
            return_new_workflow_task: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let wft3 = hb2.workflow_task.expect("inline WFT3 returned");
    let events = wft3.history.unwrap().events;
    assert!(
        events.iter().any(|e| {
            e.event_type == EVENT_TYPE_TIMER_FIRED
                && matches!(
                    &e.attributes,
                    Some(history_event::Attributes::TimerFiredEventAttributes(a))
                        if a.timer_id == "la-cancel-timer"
                )
        }),
        "expected TimerFired in inline WFT3 incremental events, got: {events:?}"
    );
    let _ = run;
}




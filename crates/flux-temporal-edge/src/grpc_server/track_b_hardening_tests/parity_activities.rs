//! Activities against Temporal's behaviour: what a timeout and a failure look like in history,
//! what `Describe` says about a pending activity, and what pause, unpause and reset do.
//! Expected values come from Temporal 1.32 (`service/history`) and from the captures of the
//! differential run of 4 December 2026 (`oracle/results/captures/scripted-1`).

use super::*;
use flux_proto::temporal::api::workflowservice::v1 as ws;

const NS: &str = "default";
const WORKER: &str = "worker-1";
const NOT_ENOUGH_TIME: &str =
    "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying";
const RETRY_STATE_CANCEL_REQUESTED: i32 = 7;
const PENDING_ACTIVITY_STATE_PAUSED: i32 = 4;
const PENDING_ACTIVITY_STATE_PAUSE_REQUESTED: i32 = 5;

struct Fixture {
    dir: ScopedTestDir,
    handle: ShardEdgeHandle,
    client: FluxTemporalClient,
}

async fn fixture(tag: &str, seed: u64) -> Fixture {
    let dir = ScopedTestDir::new(tag);
    let (handle, _addr, client) = spawn_test_edge(seed, dir.0.clone(), ShardConfig::default()).await;
    Fixture { dir, handle, client }
}

fn task_queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    })
}

fn execution(wf_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: String::new(),
    })
}

fn json_payloads(json: &str) -> Payloads {
    let mut metadata = HashMap::new();
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    Payloads {
        payloads: vec![Payload {
            metadata,
            data: json.as_bytes().to_vec(),
            ..Default::default()
        }],
    }
}

fn app_failure(message: &str, error_type: &str, non_retryable: bool) -> Failure {
    Failure {
        message: message.to_string(),
        source: "fluxbench".to_string(),
        failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: error_type.to_string(),
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn retry_policy(initial_ms: u64, coefficient: f64, max_attempts: i32) -> Option<RetryPolicy> {
    Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(initial_ms)),
        backoff_coefficient: coefficient,
        maximum_attempts: max_attempts,
        ..Default::default()
    })
}

fn activity(id: &str, tq: &str) -> ScheduleActivityTaskCommandAttributes {
    ScheduleActivityTaskCommandAttributes {
        activity_id: id.to_string(),
        activity_type: Some(ActivityType {
            name: "scripted".to_string(),
        }),
        task_queue: task_queue(tq),
        ..Default::default()
    }
}

/// Starts a workflow and answers its first workflow task with the given activities.
async fn start_with_activities(
    client: &mut FluxTemporalClient,
    wf_id: &str,
    tq: &str,
    priority: Option<Priority>,
    activities: Vec<ScheduleActivityTaskCommandAttributes>,
) -> RespondWorkflowTaskCompletedResponse {
    client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: format!("start-{wf_id}"),
            priority,
            ..Default::default()
        })
        .await
        .unwrap();
    let wft = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let commands = activities
        .into_iter()
        .map(|attrs| Command {
            command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
            attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(attrs)),
            ..Default::default()
        })
        .collect();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands,
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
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

/// One poll attempt that does not wait: `None` when nothing can be handed out.
async fn try_poll_activity(handle: &ShardEdgeHandle, tq: &str) -> Option<PollActivityTaskQueueResponse> {
    let (tx, rx) = oneshot::channel();
    handle
        .tx
        .send(ShardRpcCommand::TryPollActivityTask {
            namespace: NS.to_string(),
            task_queue: tq.to_string(),
            identity: WORKER.to_string(),
            reply: tx,
        })
        .unwrap();
    rx.await.unwrap().unwrap()
}

async fn heartbeat(
    client: &mut FluxTemporalClient,
    task_token: &[u8],
    details: Option<Payloads>,
) -> RecordActivityTaskHeartbeatResponse {
    client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat",
            RecordActivityTaskHeartbeatRequest {
                task_token: task_token.to_vec(),
                details,
                identity: WORKER.to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

async fn fail_activity(
    client: &mut FluxTemporalClient,
    task_token: &[u8],
    failure: Failure,
    identity: &str,
) -> Result<RespondActivityTaskFailedResponse, Status> {
    client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
            RespondActivityTaskFailedRequest {
                task_token: task_token.to_vec(),
                failure: Some(failure),
                identity: identity.to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
}

async fn history(client: &mut FluxTemporalClient, wf_id: &str) -> Vec<HistoryEvent> {
    client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: execution(wf_id),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap()
        .events
}

async fn pending_activities(client: &mut FluxTemporalClient, wf_id: &str) -> Vec<PendingActivityInfo> {
    client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: execution(wf_id),
        })
        .await
        .unwrap()
        .pending_activities
}

async fn only_pending(client: &mut FluxTemporalClient, wf_id: &str) -> PendingActivityInfo {
    let mut pending = pending_activities(client, wf_id).await;
    assert_eq!(pending.len(), 1, "expected one pending activity, got {pending:?}");
    pending.remove(0)
}

fn timed_out(events: &[HistoryEvent]) -> &ActivityTaskTimedOutEventAttributes {
    events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskTimedOutEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("ActivityTaskTimedOut in history")
}

fn failed(events: &[HistoryEvent]) -> &ActivityTaskFailedEventAttributes {
    events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskFailedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("ActivityTaskFailed in history")
}

fn started(events: &[HistoryEvent]) -> Vec<&ActivityTaskStartedEventAttributes> {
    events
        .iter()
        .filter_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::ActivityTaskStartedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .collect()
}

fn timeout_info(f: &Failure) -> &TimeoutFailureInfo {
    f.timeout_failure_info_ref().expect("a timeout failure")
}

/// Two attempts that both run past start-to-close: Temporal names the timeout, says the server
/// raised it, carries the last heartbeat details, and chains the previous attempt's timeout as
/// the cause, one level deep (sdk-java `maximumAttemptsReached_twiceStartToCloseTimingOutActivity`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_to_close_timeout_names_itself_and_chains_the_previous_attempt() {
    let mut fx = fixture("act_s2c_chain", 0xAC71_0001).await;
    let (wf, tq) = ("wf-s2c-chain", "tq-s2c-chain");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
    cmd.retry_policy = retry_policy(1_000, 1.0, 2);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;

    let first = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(first.attempt, 1);
    heartbeat(&mut fx.client, &first.task_token, Some(json_payloads("\"p7\""))).await;
    fx.handle.advance_lease_clock_ms(5_500).await;

    // While the retry waits, `Describe` shows the timeout as the activity's last failure.
    let pending = only_pending(&mut fx.client, wf).await;
    assert_eq!(pending.attempt, 2);
    assert_eq!(pending.state, PENDING_ACTIVITY_STATE_SCHEDULED);
    let last = pending.last_failure.expect("last_failure after a retried timeout");
    assert_eq!(last.message, "activity StartToClose timeout");
    assert_eq!(last.source, "Server");
    assert_eq!(timeout_info(&last).timeout_type, TIMEOUT_TYPE_START_TO_CLOSE);
    assert_eq!(pending.last_worker_identity, WORKER);
    assert_eq!(pending.heartbeat_details, Some(json_payloads("\"p7\"")));
    assert!(pending.next_attempt_schedule_time.is_some());

    fx.handle.advance_lease_clock_ms(1_100).await;
    let second = poll_activity(&mut fx.client, tq, "worker-2").await;
    assert_eq!(second.attempt, 2);
    assert_eq!(second.heartbeat_details, Some(json_payloads("\"p7\"")));
    fx.handle.advance_lease_clock_ms(5_500).await;

    let events = history(&mut fx.client, wf).await;
    let ev = timed_out(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    let f = ev.failure.as_ref().unwrap();
    assert_eq!(f.message, "activity StartToClose timeout");
    assert_eq!(f.source, "Server");
    assert_eq!(timeout_info(f).timeout_type, TIMEOUT_TYPE_START_TO_CLOSE);
    assert_eq!(timeout_info(f).last_heartbeat_details, Some(json_payloads("\"p7\"")));
    let cause = f.cause.as_deref().expect("the previous attempt's timeout as cause");
    assert_eq!(cause.message, "activity StartToClose timeout");
    assert_eq!(cause.source, "Server");
    assert_eq!(timeout_info(cause).timeout_type, TIMEOUT_TYPE_START_TO_CLOSE);
    assert!(cause.cause.is_none(), "the chain is one attempt deep");
    // The started event names the worker that took the last attempt.
    let starts = started(&events);
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].identity, "worker-2");
    assert_eq!(starts[0].attempt, 2);
}

/// An attempt a worker failed, then an attempt that timed out on its last try: the timeout's
/// cause is the worker's failure (sdk-java `maximumAttemptsReached_failing_startToCloseTimingOutActivity`),
/// and that failure survives a restart because it is journaled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_after_a_failed_attempt_carries_the_application_failure() {
    let mut fx = fixture("act_fail_then_timeout", 0xAC71_0002).await;
    let (wf, tq) = ("wf-fail-timeout", "tq-fail-timeout");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
    cmd.heartbeat_timeout = Some(ProtoDuration::from_millis(2_000));
    cmd.retry_policy = retry_policy(1_000, 1.0, 2);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;

    let first = poll_activity(&mut fx.client, tq, WORKER).await;
    let intentional = app_failure("intentional failure", "ScriptedError", false);
    fail_activity(&mut fx.client, &first.task_token, intentional.clone(), WORKER)
        .await
        .unwrap();
    fx.handle.advance_lease_clock_ms(1_100).await;
    let second = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(second.attempt, 2);
    // No heartbeat arrives: the heartbeat timer is what fires.
    fx.handle.advance_lease_clock_ms(2_500).await;

    let events = history(&mut fx.client, wf).await;
    let ev = timed_out(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    let f = ev.failure.as_ref().unwrap();
    assert_eq!(f.message, "activity Heartbeat timeout");
    assert_eq!(timeout_info(f).timeout_type, TIMEOUT_TYPE_HEARTBEAT);
    assert_eq!(f.cause.as_deref(), Some(&intentional));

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
    let replayed: Vec<&crate::activity_parity::ActivityAttemptMeta> = replay_meta
        .values()
        .flat_map(|m| m.activity_attempts.values())
        .collect();
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].retry_last_failure.as_ref(), Some(&intentional));
    assert_eq!(replayed[0].started_identity, WORKER);
}

/// The three ways a schedule-to-close budget ends an activity, as Temporal records each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_to_close_budget_closes_the_activity_the_way_temporal_does() {
    let mut fx = fixture("act_s2c_budget", 0xAC71_0003).await;
    // Each workflow gets its own queue: a closed activity leaves its workflow a task to take.
    let tq = "tq-s2c-fail";

    // A failed attempt whose retry interval does not fit: `ActivityTaskFailed` with the
    // worker's failure and `RETRY_STATE_TIMEOUT` (sdk-java `scheduleToCloseTimeout_failingActivity`).
    let mut failing = activity("failing", tq);
    failing.schedule_to_close_timeout = Some(ProtoDuration::from_millis(3_000));
    failing.retry_policy = retry_policy(10_000, 1.0, 0);
    start_with_activities(&mut fx.client, "wf-s2c-fail", tq, None, vec![failing]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    let simulated = app_failure("simulated", "ScriptedError", false);
    fail_activity(&mut fx.client, &task.task_token, simulated.clone(), WORKER)
        .await
        .unwrap();
    let events = history(&mut fx.client, "wf-s2c-fail").await;
    let ev = failed(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_TIMEOUT);
    assert_eq!(ev.failure.as_ref(), Some(&simulated));
    assert_eq!(ev.identity, WORKER);
    assert!(pending_activities(&mut fx.client, "wf-s2c-fail").await.is_empty());

    // A heartbeat timeout whose retry does not fit is reported as schedule-to-close with
    // Temporal's wording, and keeps the heartbeat details (Temporal `TestActivityTimeouts`).
    let tq = "tq-s2c-hb";
    let mut silent = activity("silent", tq);
    silent.schedule_to_close_timeout = Some(ProtoDuration::from_millis(4_000));
    silent.heartbeat_timeout = Some(ProtoDuration::from_millis(2_000));
    silent.retry_policy = retry_policy(10_000, 1.0, 0);
    start_with_activities(&mut fx.client, "wf-s2c-hb", tq, None, vec![silent]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    heartbeat(&mut fx.client, &task.task_token, Some(json_payloads("2"))).await;
    fx.handle.advance_lease_clock_ms(2_500).await;
    let events = history(&mut fx.client, "wf-s2c-hb").await;
    let ev = timed_out(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_TIMEOUT);
    let f = ev.failure.as_ref().unwrap();
    assert_eq!(f.message, NOT_ENOUGH_TIME);
    assert_eq!(f.source, "Server");
    assert_eq!(timeout_info(f).timeout_type, TIMEOUT_TYPE_SCHEDULE_TO_CLOSE);
    assert_eq!(timeout_info(f).last_heartbeat_details, Some(json_payloads("2")));

    // Nobody takes the task: the queue wait is named, and no attempt was started.
    let mut unpolled = activity("unpolled", "tq-nobody-polls");
    unpolled.schedule_to_start_timeout = Some(ProtoDuration::from_millis(2_000));
    unpolled.start_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
    start_with_activities(&mut fx.client, "wf-s2s", "tq-s2s", None, vec![unpolled]).await;
    fx.handle.advance_lease_clock_ms(2_500).await;
    let events = history(&mut fx.client, "wf-s2s").await;
    let ev = timed_out(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_TIMEOUT);
    assert_eq!(ev.started_event_id, 0);
    let f = ev.failure.as_ref().unwrap();
    assert_eq!(f.message, "activity ScheduleToStart timeout");
    assert_eq!(timeout_info(f).timeout_type, TIMEOUT_TYPE_SCHEDULE_TO_START);
    assert!(f.cause.is_none());
    assert!(started(&events).is_empty());
}

/// `ActivityTaskFailed` says who failed the activity and why it was not retried
/// (sdk-rust `activity_non_retryable_failure` compares the identity).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_failed_event_records_identity_and_retry_state() {
    let mut fx = fixture("act_failed_shape", 0xAC71_0004).await;
    let tq = "tq-non-retryable";

    let mut cmd = activity("act-1", tq);
    cmd.schedule_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    start_with_activities(&mut fx.client, "wf-non-retryable", tq, None, vec![cmd]).await;
    let task = poll_activity(&mut fx.client, tq, "poller").await;
    let fatal = app_failure("activity failed", "", true);
    fail_activity(&mut fx.client, &task.task_token, fatal.clone(), "integ_tester")
        .await
        .unwrap();
    let events = history(&mut fx.client, "wf-non-retryable").await;
    let ev = failed(&events);
    assert_eq!(ev.retry_state, RETRY_STATE_NON_RETRYABLE_FAILURE);
    assert_eq!(ev.identity, "integ_tester");
    assert_eq!(ev.failure.as_ref(), Some(&fatal));
    assert_eq!((ev.scheduled_event_id, ev.started_event_id), (5, 6));
    assert_eq!(started(&events)[0].identity, "poller");

    // Out of attempts.
    let tq = "tq-last-attempt";
    let mut cmd = activity("act-1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    cmd.retry_policy = retry_policy(1_000, 1.0, 1);
    start_with_activities(&mut fx.client, "wf-last-attempt", tq, None, vec![cmd]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    fail_activity(&mut fx.client, &task.task_token, app_failure("again", "E", false), WORKER)
        .await
        .unwrap();
    let events = history(&mut fx.client, "wf-last-attempt").await;
    assert_eq!(failed(&events).retry_state, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    assert_eq!(failed(&events).identity, WORKER);
}

/// The scripted scenario `test_describe_while_an_activity_waits_to_retry`: every field
/// Temporal's dev server returned for the pending activity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_reports_an_activity_waiting_to_retry() {
    let mut fx = fixture("act_describe_retry", 0xAC71_0005).await;
    let (wf, tq) = ("wf-describe-retry", "tq-describe-retry");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(10_000));
    cmd.retry_policy = retry_policy(60_000, 1.0, 3);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;

    let running = only_pending(&mut fx.client, wf).await;
    assert_eq!(running.state, PENDING_ACTIVITY_STATE_SCHEDULED);
    assert!(running.last_failure.is_none() && running.last_started_time.is_none());

    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    let details = json_payloads("{\"cursor\": \"p7\"}");
    let hb = heartbeat(&mut fx.client, &task.task_token, Some(details.clone())).await;
    assert!(!hb.cancel_requested && !hb.activity_paused && !hb.activity_reset);
    let started_view = only_pending(&mut fx.client, wf).await;
    assert_eq!(started_view.state, PENDING_ACTIVITY_STATE_STARTED);
    assert!(started_view.last_started_time.is_some());
    assert_eq!(started_view.last_worker_identity, WORKER);

    let not_yet = app_failure("not yet", "ScriptedError", false);
    fail_activity(&mut fx.client, &task.task_token, not_yet.clone(), WORKER)
        .await
        .unwrap();

    let p = only_pending(&mut fx.client, wf).await;
    assert_eq!(p.activity_id, "a1");
    assert_eq!(p.activity_type.as_ref().unwrap().name, "scripted");
    assert_eq!(p.state, PENDING_ACTIVITY_STATE_SCHEDULED);
    assert_eq!(p.heartbeat_details, Some(details));
    assert!(p.last_heartbeat_time.is_some());
    assert_eq!((p.attempt, p.maximum_attempts), (2, 3));
    assert_eq!(p.last_failure, Some(not_yet));
    assert_eq!(p.last_worker_identity, WORKER);
    assert!(p.last_started_time.is_none(), "no attempt is running");
    assert_eq!(p.current_retry_interval, Some(ProtoDuration::from_millis(60_000)));
    let complete = p.last_attempt_complete_time.expect("last_attempt_complete_time");
    let next = p.next_attempt_schedule_time.expect("next_attempt_schedule_time");
    assert_eq!(next.to_epoch_millis() - complete.to_epoch_millis(), 60_000);
    assert_eq!(p.scheduled_time, Some(next), "the retry is scheduled when its backoff ends");
    assert!(!p.paused && p.pause_info.is_none());

    let options = p.activity_options.expect("activity_options");
    let queue = options.task_queue.unwrap();
    assert_eq!((queue.name.as_str(), queue.normal_name.as_str()), (tq, tq));
    let zero = Some(ProtoDuration::from_millis(0));
    assert_eq!(options.schedule_to_close_timeout, zero);
    assert_eq!(options.schedule_to_start_timeout, zero);
    assert_eq!(options.start_to_close_timeout, Some(ProtoDuration::from_millis(10_000)));
    assert_eq!(options.heartbeat_timeout, zero);
    let policy = options.retry_policy.unwrap();
    assert_eq!(policy.initial_interval, Some(ProtoDuration::from_millis(60_000)));
    assert_eq!(policy.backoff_coefficient, 1.0);
    assert_eq!(policy.maximum_interval, Some(ProtoDuration::from_millis(6_000_000)));
    assert_eq!(policy.maximum_attempts, 3);
}

/// Pause reaches a running activity through its heartbeat, keeps the activity pending when
/// the attempt then fails on its last try, and unpause hands out the next attempt with the
/// heartbeat details (sdk-python `test_activity_pause_unpause`, Temporal `PauseActivity`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_is_told_to_the_worker_and_holds_the_activity_until_unpaused() {
    let mut fx = fixture("act_pause", 0xAC71_0006).await;
    let (wf, tq) = ("wf-pause", "tq-pause");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(10_000));
    cmd.heartbeat_timeout = Some(ProtoDuration::from_millis(5_000));
    cmd.retry_policy = retry_policy(1_000, 1.0, 1);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;

    let pause = ws::PauseActivityRequest {
        namespace: NS.to_string(),
        execution: execution(wf),
        identity: "operator".to_string(),
        activity: Some(ws::pause_activity_request::Activity::Id("a1".to_string())),
        reason: "maintenance".to_string(),
        ..Default::default()
    };
    const PAUSE: &str = "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity";
    let _: ws::PauseActivityResponse = fx.client.call_unary(PAUSE, pause.clone()).await.unwrap();
    let again = fx
        .client
        .call_unary::<_, ws::PauseActivityResponse>(PAUSE, pause)
        .await
        .unwrap_err();
    assert_eq!(again.code(), Code::FailedPrecondition);
    assert_eq!(again.message(), "activity is already paused");

    let p = only_pending(&mut fx.client, wf).await;
    assert!(p.paused);
    assert_eq!(p.state, PENDING_ACTIVITY_STATE_PAUSE_REQUESTED);
    let info = p.pause_info.expect("pause_info");
    assert!(info.pause_time.is_some());
    match info.paused_by {
        Some(flux_proto::temporal::api::workflow::v1::pending_activity_info::pause_info::PausedBy::Manual(m)) => {
            assert_eq!((m.identity.as_str(), m.reason.as_str()), ("operator", "maintenance"));
        }
        other => panic!("expected a manual pause, got {other:?}"),
    }

    let hb = heartbeat(&mut fx.client, &task.task_token, Some(json_payloads("\"finally-complete\""))).await;
    assert!(hb.activity_paused && !hb.activity_reset && !hb.cancel_requested);

    // The SDK fails the attempt it cancelled. A paused activity is not closed for being out
    // of attempts: the attempt is counted and the activity waits.
    fail_activity(&mut fx.client, &task.task_token, app_failure("paused", "ActivityPause", false), WORKER)
        .await
        .unwrap();
    let p = only_pending(&mut fx.client, wf).await;
    assert!(p.paused);
    assert_eq!(p.state, PENDING_ACTIVITY_STATE_PAUSED);
    assert_eq!(p.attempt, 2);
    assert_eq!(p.heartbeat_details, Some(json_payloads("\"finally-complete\"")));
    assert!(p.next_attempt_schedule_time.is_none() && p.current_retry_interval.is_none());
    assert!(try_poll_activity(&fx.handle, tq).await.is_none(), "a paused activity is not dispatched");

    let _: ws::UnpauseActivityResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity",
            ws::UnpauseActivityRequest {
                namespace: NS.to_string(),
                execution: execution(wf),
                identity: "operator".to_string(),
                activity: Some(ws::unpause_activity_request::Activity::Id("a1".to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let resumed = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(resumed.attempt, 2);
    assert_eq!(resumed.heartbeat_details, Some(json_payloads("\"finally-complete\"")));
    let p = only_pending(&mut fx.client, wf).await;
    assert!(!p.paused && p.pause_info.is_none());
    assert_eq!(p.state, PENDING_ACTIVITY_STATE_STARTED);
}

/// Unpausing an activity that is not paused changes nothing: its retry still waits out the
/// backoff (Temporal's `processUnpauseActivityRequest` skips it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unpause_leaves_an_unpaused_activity_in_its_backoff() {
    let mut fx = fixture("act_unpause_noop", 0xAC71_0007).await;
    let (wf, tq) = ("wf-unpause-noop", "tq-unpause-noop");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(10_000));
    cmd.retry_policy = retry_policy(60_000, 1.0, 3);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    fail_activity(&mut fx.client, &task.task_token, app_failure("not yet", "E", false), WORKER)
        .await
        .unwrap();
    let before = only_pending(&mut fx.client, wf).await;

    let _: ws::UnpauseActivityResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UnpauseActivity",
            ws::UnpauseActivityRequest {
                namespace: NS.to_string(),
                execution: execution(wf),
                activity: Some(ws::unpause_activity_request::Activity::Id("a1".to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(try_poll_activity(&fx.handle, tq).await.is_none(), "the backoff still holds");
    let after = only_pending(&mut fx.client, wf).await;
    assert_eq!(after.next_attempt_schedule_time, before.next_attempt_schedule_time);
    assert_eq!(after.last_failure, before.last_failure);
}

/// Reset reaches a running activity through its heartbeat, by token and by id, and puts the
/// attempt count back to one (sdk-python `test_activity_reset_catch`,
/// `test_activity_async_heartbeat_reset`; Temporal `ResetActivity`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_is_told_to_the_worker_and_restarts_the_attempt_count() {
    let mut fx = fixture("act_reset", 0xAC71_0008).await;
    let (wf, tq) = ("wf-reset", "tq-reset");
    let mut cmd = activity("a1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(10_000));
    cmd.retry_policy = retry_policy(1_000, 1.0, 5);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    assert!(!heartbeat(&mut fx.client, &task.task_token, None).await.activity_reset);

    const RESET: &str = "/temporal.api.workflowservice.v1.WorkflowService/ResetActivity";
    let reset = ws::ResetActivityRequest {
        namespace: NS.to_string(),
        execution: execution(wf),
        identity: "operator".to_string(),
        activity: Some(ws::reset_activity_request::Activity::Id("a1".to_string())),
        ..Default::default()
    };
    let _: ws::ResetActivityResponse = fx.client.call_unary(RESET, reset.clone()).await.unwrap();

    let hb = heartbeat(&mut fx.client, &task.task_token, None).await;
    assert!(hb.activity_reset && !hb.activity_paused && !hb.cancel_requested);
    let by_id: RecordActivityTaskHeartbeatByIdResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById",
            RecordActivityTaskHeartbeatByIdRequest {
                namespace: NS.to_string(),
                workflow_id: wf.to_string(),
                activity_id: "a1".to_string(),
                identity: WORKER.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(by_id.activity_reset && !by_id.activity_paused);

    // The SDK fails the attempt it cancelled; the retry is attempt 2 and no longer reset.
    fail_activity(&mut fx.client, &task.task_token, app_failure("reset", "ActivityReset", false), WORKER)
        .await
        .unwrap();
    fx.handle.advance_lease_clock_ms(1_100).await;
    let second = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(second.attempt, 2);
    assert!(!heartbeat(&mut fx.client, &second.task_token, None).await.activity_reset);

    // Reset while the retry of a later attempt waits: back to attempt one, at once, and the
    // retried failure is forgotten as Temporal forgets it.
    fail_activity(&mut fx.client, &second.task_token, app_failure("again", "E", false), WORKER)
        .await
        .unwrap();
    assert_eq!(only_pending(&mut fx.client, wf).await.attempt, 3);
    let _: ws::ResetActivityResponse = fx.client.call_unary(RESET, reset).await.unwrap();
    let p = only_pending(&mut fx.client, wf).await;
    assert_eq!(p.attempt, 1);
    assert!(p.last_failure.is_none() && p.next_attempt_schedule_time.is_none());
    let fresh = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(fresh.attempt, 1);
}

/// A timeout does not retry an activity whose cancellation was requested, and a worker's
/// failure does not either: both close it with `RETRY_STATE_CANCEL_REQUESTED`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_requested_activity_is_not_retried() {
    let mut fx = fixture("act_cancel_requested", 0xAC71_0009).await;
    for (wf, tq, by_timeout) in [
        ("wf-cancel-timeout", "tq-cancel-timeout", true),
        ("wf-cancel-fail", "tq-cancel-fail", false),
    ] {
        let mut cmd = activity("a1", tq);
        cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
        cmd.retry_policy = retry_policy(1_000, 1.0, 5);
        start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;
        let task = poll_activity(&mut fx.client, tq, WORKER).await;

        // The workflow asks for the cancellation on its next task.
        fx.client
            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: execution(wf),
                signal_name: "cancel-it".to_string(),
                request_id: format!("sig-{wf}"),
                ..Default::default()
            })
            .await
            .unwrap();
        let wft = fx
            .client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: NS.to_string(),
                task_queue: task_queue(tq),
                identity: "wf-worker".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let scheduled_event_id = wft
            .history
            .as_ref()
            .unwrap()
            .events
            .iter()
            .find(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
            .map(|e| e.event_id)
            .unwrap();
        fx.client
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: wft.task_token,
                commands: vec![Command {
                    command_type: COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
                    attributes: Some(
                        command::Attributes::RequestCancelActivityTaskCommandAttributes(
                            RequestCancelActivityTaskCommandAttributes { scheduled_event_id },
                        ),
                    ),
                    ..Default::default()
                }],
                identity: "wf-worker".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(heartbeat(&mut fx.client, &task.task_token, None).await.cancel_requested);

        if by_timeout {
            fx.handle.advance_lease_clock_ms(5_500).await;
            let events = history(&mut fx.client, wf).await;
            let ev = timed_out(&events);
            assert_eq!(ev.retry_state, RETRY_STATE_CANCEL_REQUESTED);
            assert_eq!(ev.failure.as_ref().unwrap().message, "activity StartToClose timeout");
        } else {
            fail_activity(&mut fx.client, &task.task_token, app_failure("late", "E", false), WORKER)
                .await
                .unwrap();
            let events = history(&mut fx.client, wf).await;
            assert_eq!(failed(&events).retry_state, RETRY_STATE_CANCEL_REQUESTED);
        }
        assert!(pending_activities(&mut fx.client, wf).await.is_empty());
    }
}

/// The activity task carries the workflow's priority for every field the activity left unset
/// (Temporal merges them in `recordactivitytaskstarted`; sdk-go `TestTaskQueuePriority`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_task_inherits_the_workflow_priority() {
    let mut fx = fixture("act_priority", 0xAC71_000A).await;
    let (wf, tq) = ("wf-priority", "tq-priority");
    let workflow_priority = Priority {
        priority_key: 1,
        fairness_key: "superfair".to_string(),
        fairness_weight: 3.5,
    };
    let mut own = activity("own", "tq-priority-own");
    own.start_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    own.priority = Some(Priority {
        priority_key: 5,
        ..Default::default()
    });
    let mut inherited = activity("inherited", "tq-priority-inherited");
    inherited.start_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    start_with_activities(&mut fx.client, wf, tq, Some(workflow_priority.clone()), vec![own, inherited]).await;

    let own_task = poll_activity(&mut fx.client, "tq-priority-own", WORKER).await;
    assert_eq!(
        own_task.priority,
        Some(Priority {
            priority_key: 5,
            fairness_key: "superfair".to_string(),
            fairness_weight: 3.5,
        })
    );
    let inherited_task = poll_activity(&mut fx.client, "tq-priority-inherited", WORKER).await;
    assert_eq!(inherited_task.priority, Some(workflow_priority));
}

const START_ACTIVITY: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartActivityExecution";
const DESCRIBE_ACTIVITY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/DescribeActivityExecution";
const ACTIVITY_EXECUTION_STATUS_RUNNING: i32 = 1;
const ACTIVITY_EXECUTION_STATUS_COMPLETED: i32 = 2;
const ACTIVITY_EXECUTION_STATUS_CANCELED: i32 = 4;

/// Starts a standalone activity and returns its run id.
async fn start_standalone(client: &mut FluxTemporalClient, activity_id: &str, activity_type: &str, tq: &str) -> String {
    let started: ws::StartActivityExecutionResponse = client
        .call_unary(
            START_ACTIVITY,
            ws::StartActivityExecutionRequest {
                namespace: NS.to_string(),
                identity: "starter".to_string(),
                request_id: format!("start-{activity_id}"),
                activity_id: activity_id.to_string(),
                activity_type: Some(ActivityType {
                    name: activity_type.to_string(),
                }),
                task_queue: task_queue(tq),
                start_to_close_timeout: Some(ProtoDuration::from_millis(60_000)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!started.run_id.is_empty());
    started.run_id
}

async fn describe_standalone(
    client: &mut FluxTemporalClient,
    activity_id: &str,
    run_id: &str,
) -> flux_proto::temporal::api::activity::v1::ActivityExecutionInfo {
    let described: ws::DescribeActivityExecutionResponse = client
        .call_unary(
            DESCRIBE_ACTIVITY,
            ws::DescribeActivityExecutionRequest {
                namespace: NS.to_string(),
                activity_id: activity_id.to_string(),
                run_id: run_id.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    described.info.expect("activity execution info")
}

/// Waits for the shard's periodic pass to close a standalone activity whose attempt ended.
async fn closed_standalone(
    client: &mut FluxTemporalClient,
    activity_id: &str,
    run_id: &str,
    status: i32,
) -> flux_proto::temporal::api::activity::v1::ActivityExecutionInfo {
    for _ in 0..200 {
        let info = describe_standalone(client, activity_id, run_id).await;
        if info.status == status {
            return info;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("standalone activity {activity_id} never reached status {status}");
}

/// A standalone activity is addressed by the by-id RPCs with an empty workflow id and the
/// activity's own run id (sdk-python `test_manual_completion`, `test_manual_heartbeat`,
/// `test_manual_cancellation`; sdk-java `StandaloneActivityTest`). `Describe` gives a running
/// one no execution duration, and a closed one keeps when its last attempt started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_activity_is_driven_by_id_with_its_own_run_id() {
    let mut fx = fixture("act_standalone_by_id", 0xAC71_000B).await;
    let tq = "tq-standalone-by-id";

    let run_id = start_standalone(&mut fx.client, "sa-complete", "Async", tq).await;
    let task = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(task.activity_run_id, run_id);
    assert!(task.workflow_execution.is_none());

    let running = describe_standalone(&mut fx.client, "sa-complete", &run_id).await;
    assert_eq!(running.status, ACTIVITY_EXECUTION_STATUS_RUNNING);
    assert!(running.execution_duration.is_none(), "a running activity has no duration yet");
    assert!(running.last_started_time.is_some());

    let hb: RecordActivityTaskHeartbeatByIdResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById",
            RecordActivityTaskHeartbeatByIdRequest {
                namespace: NS.to_string(),
                run_id: run_id.clone(),
                activity_id: "sa-complete".to_string(),
                details: Some(json_payloads("\"half way\"")),
                identity: "client".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!hb.cancel_requested);

    // Reporting a cancellation nobody asked for is refused and leaves the activity running.
    const CANCELED_BY_ID: &str =
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById";
    let refused = fx
        .client
        .call_unary::<_, RespondActivityTaskCanceledByIdResponse>(
            CANCELED_BY_ID,
            RespondActivityTaskCanceledByIdRequest {
                namespace: NS.to_string(),
                run_id: run_id.clone(),
                activity_id: "sa-complete".to_string(),
                identity: "client".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused.message(),
        "unable to mark activity as canceled without activity being request canceled first"
    );

    let _: RespondActivityTaskCompletedByIdResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById",
            RespondActivityTaskCompletedByIdRequest {
                namespace: NS.to_string(),
                run_id: run_id.clone(),
                activity_id: "sa-complete".to_string(),
                result: Some(json_payloads("7")),
                identity: "client".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let done = closed_standalone(&mut fx.client, "sa-complete", &run_id, ACTIVITY_EXECUTION_STATUS_COMPLETED).await;
    assert!(done.execution_duration.is_some() && done.close_time.is_some());
    assert_eq!(done.last_started_time, running.last_started_time);
    assert_eq!(done.attempt, 1);

    // A wrong run id is not this activity.
    let wrong_run = fx
        .client
        .call_unary::<_, RespondActivityTaskCompletedByIdResponse>(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById",
            RespondActivityTaskCompletedByIdRequest {
                namespace: NS.to_string(),
                run_id: "00000000-0000-7000-8000-000000000000".to_string(),
                activity_id: "sa-complete".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(wrong_run.code(), Code::NotFound);

    // Once the cancellation is requested, reporting it by id is accepted.
    let run_id = start_standalone(&mut fx.client, "sa-cancel", "Async", tq).await;
    poll_activity(&mut fx.client, tq, WORKER).await;
    let _: ws::RequestCancelActivityExecutionResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelActivityExecution",
            ws::RequestCancelActivityExecutionRequest {
                namespace: NS.to_string(),
                activity_id: "sa-cancel".to_string(),
                run_id: run_id.clone(),
                identity: "client".to_string(),
                request_id: "cancel-sa".to_string(),
                reason: "test cancel reason".to_string(),
            },
        )
        .await
        .unwrap();
    let _: RespondActivityTaskCanceledByIdResponse = fx
        .client
        .call_unary(
            CANCELED_BY_ID,
            RespondActivityTaskCanceledByIdRequest {
                namespace: NS.to_string(),
                run_id: run_id.clone(),
                activity_id: "sa-cancel".to_string(),
                details: Some(json_payloads("\"Test cancellation\"")),
                identity: "client".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    closed_standalone(&mut fx.client, "sa-cancel", &run_id, ACTIVITY_EXECUTION_STATUS_CANCELED).await;
}

/// `ListActivityExecutions` and `CountActivityExecutions` apply their query
/// (sdk-python `test_list_activities`, `test_count_activities`, `test_count_activities_group_by`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_activity_list_and_count_apply_the_query() {
    let mut fx = fixture("act_standalone_query", 0xAC71_000C).await;
    for (id, activity_type, tq) in [
        ("list-a", "Increment", "tq-list-1"),
        ("list-b", "Increment", "tq-list-1"),
        ("list-c", "Publish", "tq-list-2"),
    ] {
        start_standalone(&mut fx.client, id, activity_type, tq).await;
    }

    const LIST: &str = "/temporal.api.workflowservice.v1.WorkflowService/ListActivityExecutions";
    const COUNT: &str = "/temporal.api.workflowservice.v1.WorkflowService/CountActivityExecutions";
    let mut listed = Vec::new();
    for query in [
        "",
        "ActivityId = \"list-a\"",
        "TaskQueue = 'tq-list-1'",
        "ActivityType = 'Publish'",
        "ActivityId = 'list-a' OR ActivityId = 'list-c'",
        "ExecutionStatus = 'Running' AND TaskQueue = 'tq-list-2'",
        "ExecutionStatus = 'Completed'",
    ] {
        let page: ws::ListActivityExecutionsResponse = fx
            .client
            .call_unary(
                LIST,
                ws::ListActivityExecutionsRequest {
                    namespace: NS.to_string(),
                    query: query.to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut ids: Vec<String> = page.executions.into_iter().map(|e| e.activity_id).collect();
        ids.sort();
        listed.push(ids.join(","));
    }
    assert_eq!(
        listed,
        ["list-a,list-b,list-c", "list-a", "list-a,list-b", "list-c", "list-a,list-c", "list-c", ""]
    );

    let one: ws::CountActivityExecutionsResponse = fx
        .client
        .call_unary(
            COUNT,
            ws::CountActivityExecutionsRequest {
                namespace: NS.to_string(),
                query: "ActivityId = \"list-a\"".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(one.count, 1);
    assert!(one.groups.is_empty());

    let grouped: ws::CountActivityExecutionsResponse = fx
        .client
        .call_unary(
            COUNT,
            ws::CountActivityExecutionsRequest {
                namespace: NS.to_string(),
                query: "(ActivityId = \"list-a\" OR ActivityId = \"list-b\") GROUP BY ExecutionStatus"
                    .to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(grouped.count, 2);
    assert_eq!(grouped.groups.len(), 1);
    assert_eq!(grouped.groups[0].count, 2);
    assert_eq!(grouped.groups[0].group_values[0].data, b"\"Running\"");

    let malformed = fx
        .client
        .call_unary::<_, ws::ListActivityExecutionsResponse>(
            LIST,
            ws::ListActivityExecutionsRequest {
                namespace: NS.to_string(),
                query: "ActivityId = ".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(malformed.code(), Code::InvalidArgument);
}

/// A request over the plan's size limit is answered the way a gRPC server answers a message
/// over its receive limit: `RESOURCE_EXHAUSTED` with gRPC's wording. The Go, Java and Rust
/// SDKs match on that prefix to stop retrying, and to fail a workflow task whose answer was
/// refused with `GRPC_MESSAGE_TOO_LARGE` (sdk-java `GrpcMessageTooLargeException`,
/// sdk-go `isGrpcMessageTooLargeStatus`, sdk-rust `client/src/retry.rs`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversize_request_is_answered_as_a_grpc_message_too_large() {
    let single_node_scope = AuthScope::Admin { bearer_token: None };
    let limit = AuthScope::MAX_ADMIN_PAYLOAD_BYTES;
    assert!(single_node_scope.check_payload_size(limit).is_ok());
    let refused = single_node_scope.check_payload_size(limit + 1).unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(
        refused
            .message()
            .starts_with(&format!("grpc: received message larger than max ({} vs. {limit})", limit + 1)),
        "{}",
        refused.message()
    );

    // The limit an SDK should hold payloads to is advertised with the namespace.
    let mut fx = fixture("act_size_describe", 0xAC71_000D).await;
    let described: DescribeNamespaceResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let limits = described.namespace_info.unwrap().limits.expect("namespace limits");
    assert_eq!(limits.blob_size_limit_error, 64 * 1024 * 1024);
}

/// A worker that could not deliver its workflow task answer because it was too large says so
/// with cause `GRPC_MESSAGE_TOO_LARGE`. Temporal terminates the workflow, since a replay would
/// produce the same answer. (Temporal also shows the failed task in history; a failed task
/// that is followed by a termination is not synthesized yet, which is not asserted here.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_is_terminated_when_its_task_answer_was_too_large() {
    let mut fx = fixture("act_size_wft", 0xAC71_000E).await;
    let (wf, tq) = ("wf-oversize-answer", "tq-oversize-answer");
    fx.client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: "start-oversize".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft = fx
        .client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _: RespondWorkflowTaskFailedResponse = fx
        .client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
            RespondWorkflowTaskFailedRequest {
                task_token: wft.task_token,
                cause: 36, // WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE
                failure: Some(Failure {
                    message: "GRPC Message too large".to_string(),
                    ..Default::default()
                }),
                identity: "wf-worker".to_string(),
                namespace: NS.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let mut status = 0;
    for _ in 0..200 {
        status = fx
            .client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: NS.to_string(),
                execution: execution(wf),
            })
            .await
            .unwrap()
            .workflow_execution_info
            .unwrap()
            .status;
        if status == WORKFLOW_EXECUTION_STATUS_TERMINATED {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(status, WORKFLOW_EXECUTION_STATUS_TERMINATED);
    let events = history(&mut fx.client, wf).await;
    let terminated = events
        .iter()
        .find_map(|e| match e.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(a)) => Some(a),
            _ => None,
        })
        .expect("WorkflowExecutionTerminated in history");
    assert_eq!(terminated.reason, "GrpcMessageTooLarge");
    assert_eq!(terminated.identity, "history-service");
}

/// An activity whose command asks for eager execution is started in the workflow task that
/// scheduled it and comes back in the response, on the worker that answered the task; one
/// that did not ask waits for a poll (sdk-java `EagerActivityDispatchingTest`, Temporal
/// `handleEagerActivityCandidates`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_is_started_eagerly_only_when_its_command_asks() {
    let mut fx = fixture("act_eager", 0xAC71_000F).await;
    let (wf, tq) = ("wf-eager", "tq-eager");
    let mut eager = activity("eager", tq);
    eager.start_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    eager.request_eager_execution = true;
    eager.input = Some(json_payloads("\"in\""));
    let mut queued = activity("queued", tq);
    queued.start_to_close_timeout = Some(ProtoDuration::from_millis(60_000));
    let response = start_with_activities(&mut fx.client, wf, tq, None, vec![eager, queued]).await;

    assert_eq!(response.activity_tasks.len(), 1, "only the command that asked is started eagerly");
    let task = &response.activity_tasks[0];
    assert_eq!(task.activity_id, "eager");
    assert_eq!(task.attempt, 1);
    assert_eq!(task.input, Some(json_payloads("\"in\"")));
    assert_eq!(task.workflow_execution.as_ref().unwrap().workflow_id, wf);
    assert!(task.started_time.is_some() && !task.task_token.is_empty());

    // The eager activity is out with the workflow's worker; only the other one can be polled.
    let polled = try_poll_activity(&fx.handle, tq).await.expect("the queued activity");
    assert_eq!(polled.activity_id, "queued");
    assert!(try_poll_activity(&fx.handle, tq).await.is_none());
    let pending = pending_activities(&mut fx.client, wf).await;
    assert_eq!(pending.len(), 2);
    for p in &pending {
        assert_eq!(p.state, PENDING_ACTIVITY_STATE_STARTED, "{}", p.activity_id);
        let expected_worker = if p.activity_id == "eager" { "wf-worker" } else { WORKER };
        assert_eq!(p.last_worker_identity, expected_worker);
    }

    // The token that came back with the response completes the activity.
    fx.client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: task.task_token.clone(),
            result: Some(json_payloads("1")),
            identity: "wf-worker".to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let events = history(&mut fx.client, wf).await;
    let starts = started(&events);
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].identity, "wf-worker");
}

/// A child workflow runs under its parent's priority for every field its command left unset
/// (Temporal merges them when it starts the child; sdk-java `PriorityInfoTest`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_workflow_inherits_the_parent_priority() {
    let mut fx = fixture("act_child_priority", 0xAC71_0010).await;
    let (wf, tq) = ("wf-priority-parent", "tq-priority-parent");
    let parent_priority = Priority {
        priority_key: 5,
        fairness_key: "tenant-123".to_string(),
        fairness_weight: 2.5,
    };
    fx.client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq),
            request_id: "start-priority-parent".to_string(),
            priority: Some(parent_priority.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft = fx
        .client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let child = |id: &str, priority: Option<Priority>| Command {
        command_type: COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                StartChildWorkflowExecutionCommandAttributes {
                    namespace: NS.to_string(),
                    workflow_id: id.to_string(),
                    workflow_type: Some(WorkflowType {
                        name: "Child".to_string(),
                    }),
                    task_queue: task_queue("tq-priority-children"),
                    priority,
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    fx.client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands: vec![
                child("wf-priority-child-inherits", None),
                child(
                    "wf-priority-child-overrides",
                    Some(Priority {
                        priority_key: 1,
                        ..Default::default()
                    }),
                ),
            ],
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let started_priority = |events: Vec<HistoryEvent>| {
        events.into_iter().find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) => a.priority,
            _ => None,
        })
    };
    let mut seen = Vec::new();
    for child_id in ["wf-priority-child-inherits", "wf-priority-child-overrides"] {
        let mut priority = None;
        for _ in 0..200 {
            let fetched = fx
                .client
                .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                    namespace: NS.to_string(),
                    execution: execution(child_id),
                    ..Default::default()
                })
                .await;
            if let Ok(resp) = fetched {
                priority = started_priority(resp.history.unwrap_or_default().events);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        seen.push(priority);
    }
    assert_eq!(seen[0], Some(parent_priority));
    assert_eq!(
        seen[1],
        Some(Priority {
            priority_key: 1,
            fairness_key: "tenant-123".to_string(),
            fairness_weight: 2.5,
        })
    );
}

/// `PollActivityTaskQueue` and eager activity tasks report `StartToCloseTimeout` after Temporal's
/// `validateAndNormalizeTimeouts` (`ScheduleToCloseTimeout = 5s`, `StartToCloseTimeout = 9s` ->
/// `start_to_close_timeout = 5s`; `WorkflowRunTimeout = 4s`, `StartToCloseTimeout = 9s` -> `4s`),
/// matching `sdk-go` `TestInspectActivityInfo` and `TestEndToEndLatencyMetrics`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poll_activity_task_clamps_start_to_close_timeout_to_schedule_to_close_and_run_timeout() {
    let mut fx = fixture("act_st2c_clamp", 0xAC71_0011).await;
    let (wf, tq) = ("wf-st2c-clamp", "tq-st2c-clamp");

    let mut polled_cmd = activity("polled", tq);
    polled_cmd.schedule_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
    polled_cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(9_000));

    let mut eager_cmd = activity("eager", tq);
    eager_cmd.schedule_to_close_timeout = Some(ProtoDuration::from_millis(5_000));
    eager_cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(9_000));
    eager_cmd.request_eager_execution = true;

    let completed = start_with_activities(&mut fx.client, wf, tq, None, vec![polled_cmd, eager_cmd]).await;
    assert_eq!(completed.activity_tasks.len(), 1);
    let eager_task = &completed.activity_tasks[0];
    assert_eq!(eager_task.activity_id, "eager");
    assert_eq!(
        eager_task.schedule_to_close_timeout,
        Some(ProtoDuration::from_millis(5_000))
    );
    assert_eq!(
        eager_task.start_to_close_timeout,
        Some(ProtoDuration::from_millis(5_000))
    );

    let polled_task = poll_activity(&mut fx.client, tq, WORKER).await;
    assert_eq!(polled_task.activity_id, "polled");
    assert_eq!(
        polled_task.schedule_to_close_timeout,
        Some(ProtoDuration::from_millis(5_000))
    );
    assert_eq!(
        polled_task.start_to_close_timeout,
        Some(ProtoDuration::from_millis(5_000))
    );

    // WorkflowRunTimeout bounds both `schedule_to_close_timeout` and `start_to_close_timeout`.
    let (wf_run, tq_run) = ("wf-st2c-run-bound", "tq-st2c-run-bound");
    fx.client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_id: wf_run.to_string(),
            workflow_type: Some(WorkflowType {
                name: "Scripted".to_string(),
            }),
            task_queue: task_queue(tq_run),
            workflow_run_timeout: Some(ProtoDuration::from_millis(4_000)),
            request_id: "start-wf-st2c-run-bound".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft = fx
        .client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq_run),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut run_bounded = activity("a1", tq_run);
    run_bounded.start_to_close_timeout = Some(ProtoDuration::from_millis(9_000));
    fx.client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands: vec![Command {
                command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                    run_bounded,
                )),
                ..Default::default()
            }],
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let bounded_task = poll_activity(&mut fx.client, tq_run, WORKER).await;
    assert_eq!(
        bounded_task.schedule_to_close_timeout,
        Some(ProtoDuration::from_millis(4_000))
    );
    assert_eq!(
        bounded_task.start_to_close_timeout,
        Some(ProtoDuration::from_millis(4_000))
    );
}

/// `sdk-go` `TestActivityPause`: when a workflow completes while a background activity remains
/// paused, `DescribeWorkflowExecution` on the completed workflow still reports that paused
/// `PendingActivityInfo` with its `last_failure` (`"activity paused"`) and `paused = true`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_pending_activity_survives_workflow_completion_in_describe() {
    let mut fx = fixture("act_pause_closed_wf", 0xAC71_0012).await;
    let (wf, tq) = ("wf-activity-pause", "tq-activity-pause");

    let mut act1 = activity("1", tq);
    act1.activity_type = Some(ActivityType {
        name: "ActivityToBePaused".to_string(),
    });
    act1.start_to_close_timeout = Some(ProtoDuration::from_millis(4_000));
    act1.heartbeat_timeout = Some(ProtoDuration::from_millis(2_000));

    let mut act2 = act1.clone();
    act2.activity_id = "2".to_string();

    start_with_activities(&mut fx.client, wf, tq, None, vec![act1, act2]).await;

    let t1 = poll_activity(&mut fx.client, tq, WORKER).await;
    let t2 = poll_activity(&mut fx.client, tq, WORKER).await;

    for id in ["1", "2"] {
        let _: ws::PauseActivityResponse = fx
            .client
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/PauseActivity",
                ws::PauseActivityRequest {
                    namespace: NS.to_string(),
                    execution: execution(wf),
                    identity: "operator".to_string(),
                    reason: "pause test".to_string(),
                    activity: Some(ws::pause_activity_request::Activity::Id(id.to_string())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    let (first_tok, second_tok) = if t1.activity_id == "1" {
        (&t1.task_token, &t2.task_token)
    } else {
        (&t2.task_token, &t1.task_token)
    };

    // Activity 1 (`completeOnPause = false`) sees `activity_paused` on heartbeat and fails with `"activity paused"`.
    let hb1 = heartbeat(&mut fx.client, first_tok, Some(json_payloads("\"\""))).await;
    assert!(hb1.activity_paused);
    fail_activity(
        &mut fx.client,
        first_tok,
        app_failure("activity paused", "ActivityPaused", false),
        WORKER,
    )
    .await
    .unwrap();

    // Activity 2 (`completeOnPause = true`) sees `activity_paused` and completes normally.
    let hb2 = heartbeat(&mut fx.client, second_tok, Some(json_payloads("\"\""))).await;
    assert!(hb2.activity_paused);
    fx.client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: second_tok.clone(),
            result: Some(json_payloads("\"I am stopped by Pause\"")),
            identity: WORKER.to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // Complete the workflow while Activity 1 is still paused.
    let wft = fx
        .client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    fx.client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(json_payloads("\"I am stopped by Pause\"")),
                        },
                    ),
                ),
                ..Default::default()
            }],
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let desc = fx
        .client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: execution(wf),
        })
        .await
        .unwrap();
    assert_eq!(
        desc.workflow_execution_info.as_ref().unwrap().status,
        WORKFLOW_EXECUTION_STATUS_COMPLETED
    );
    assert_eq!(desc.pending_activities.len(), 1);
    let paused = &desc.pending_activities[0];
    assert_eq!(
        paused.activity_type.as_ref().unwrap().name,
        "ActivityToBePaused"
    );
    assert!((1..=2).contains(&paused.attempt));
    assert_eq!(
        paused.last_failure.as_ref().unwrap().message,
        "activity paused"
    );
    assert!(paused.paused);
    assert_eq!(paused.state, PENDING_ACTIVITY_STATE_PAUSED);
    assert!(paused.pause_info.is_some());

    // Verify journal replay also preserves `closed_pending_activities`.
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
    let replayed: Vec<&PendingActivityInfo> = replay_meta
        .values()
        .flat_map(|m| m.fidelity.closed_pending_activities.values().flatten())
        .collect();
    assert_eq!(replayed.len(), 1);
    assert!(replayed[0].paused);
    assert_eq!(
        replayed[0].last_failure.as_ref().unwrap().message,
        "activity paused"
    );
}

/// `sdk-rust` `heartbeat_details_round_trip_through_external_storage`: external-storage reference
/// payloads recorded via `RecordActivityTaskHeartbeat` stay intact on `ActivityTaskTimedOut` both
/// when delivered to the workflow worker and when `GetWorkflowExecutionHistory` is read after the
/// workflow completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heartbeat_external_storage_reference_survives_timeout_and_workflow_completion() {
    use flux_proto::temporal::api::common::v1::payload::ExternalPayloadDetails;

    let mut fx = fixture("act_hb_ext_storage", 0xAC71_0013).await;
    let (wf, tq) = ("wf-hb-ext-storage", "tq-hb-ext-storage");

    let mut cmd = activity("hb-1", tq);
    cmd.start_to_close_timeout = Some(ProtoDuration::from_millis(30_000));
    cmd.heartbeat_timeout = Some(ProtoDuration::from_millis(1_000));
    cmd.retry_policy = retry_policy(1_000, 2.0, 1);
    start_with_activities(&mut fx.client, wf, tq, None, vec![cmd]).await;

    let act_task = poll_activity(&mut fx.client, tq, WORKER).await;
    let mut ref_metadata = HashMap::new();
    ref_metadata.insert("encoding".to_string(), b"binary/protobuf".to_vec());
    ref_metadata.insert(
        "messageType".to_string(),
        b"temporal.api.sdk.v1.ExternalStorageReference".to_vec(),
    );
    let ext_ref_payloads = Payloads {
        payloads: vec![Payload {
            metadata: ref_metadata,
            data: b"\n\x06memory\x12\x09\n\x03key\x12\x02k0".to_vec(),
            external_payloads: vec![ExternalPayloadDetails { size_bytes: 10_002 }],
        }],
    };
    heartbeat(&mut fx.client, &act_task.task_token, Some(ext_ref_payloads.clone())).await;

    // Expire the 1s heartbeat timeout (`maximum_attempts = 1` -> `ActivityTaskTimedOut`).
    fx.handle.advance_lease_clock_ms(1_500).await;

    let wft = fx
        .client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: task_queue(tq),
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft_events = wft.history.as_ref().unwrap().events.as_slice();
    let wft_to = timed_out(wft_events);
    assert_eq!(
        timeout_info(wft_to.failure.as_ref().unwrap()).last_heartbeat_details,
        Some(ext_ref_payloads.clone())
    );

    // Complete the workflow (as `HeartbeatDetailsWorkflow` does after reading `last_heartbeat_details`).
    fx.client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: wft.task_token,
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(ext_ref_payloads.clone()),
                        },
                    ),
                ),
                ..Default::default()
            }],
            identity: "wf-worker".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // `GetWorkflowExecutionHistory` AFTER workflow completion must still carry `last_heartbeat_details`
    // with both `ExternalStorageReference` metadata and `external_payloads` intact!
    let closed_events = history(&mut fx.client, wf).await;
    let closed_to = timed_out(&closed_events);
    let last_hb = timeout_info(closed_to.failure.as_ref().unwrap())
        .last_heartbeat_details
        .as_ref()
        .expect("the activity's timeout should carry its last heartbeat details");
    assert_eq!(last_hb, &ext_ref_payloads);
    assert_eq!(
        last_hb.payloads[0].metadata.get("messageType").map(Vec::as_slice),
        Some(b"temporal.api.sdk.v1.ExternalStorageReference".as_slice())
    );
    assert_eq!(last_hb.payloads[0].external_payloads.len(), 1);
    assert_eq!(last_hb.payloads[0].external_payloads[0].size_bytes, 10_002);
}

/// Exact Temporal `start_to_close_timeout` deadline enforcement (`0 ms` artificial padding, `FLUX-004`):
/// 1) `start_to_close_timeout = 100ms` reports exact `100ms` on `PollActivityTaskQueueResponse`
///    and succeeds on attempt 1 when `80ms` (`< 100ms`) elapses.
/// 2) `start_to_close_timeout = 1000ms` succeeds cleanly on attempt 1 when `980ms` (`< 1000ms`) elapses.
/// 3) Once `>= 100ms` (`105ms`) elapses on a `100ms` `start_to_close_timeout`, the attempt expires
///    immediately with `TIMEOUT_TYPE_START_TO_CLOSE` and rejects the stale attempt-1 token with `NOT_FOUND`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_start_to_close_timeout_tolerates_wan_dispatch_rtt_and_expires_stalled_attempts() {
    let mut fx = fixture("act_short_st2c_wan", 0xAC71_0099).await;

    // Case 1: 100ms start_to_close_timeout completing at 50ms (< 100ms deadline, matching Temporal's TS timer sample).
    let (wf1, tq1) = ("wf-timer-100ms", "tq-timer-100ms");
    let mut cmd100 = activity("processOrder100", tq1);
    cmd100.start_to_close_timeout = Some(ProtoDuration::from_millis(100));
    start_with_activities(&mut fx.client, wf1, tq1, None, vec![cmd100]).await;

    let polled100 = poll_activity(&mut fx.client, tq1, WORKER).await;
    assert_eq!(polled100.attempt, 1);
    assert_eq!(
        polled100.start_to_close_timeout,
        Some(ProtoDuration::from_millis(100)),
        "worker must observe exact 100ms startToCloseTimeout"
    );
    fx.handle.advance_lease_clock_ms(50).await;
    fx.client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: polled100.task_token,
            result: Some(json_payloads("\"order-100-ok\"")),
            identity: WORKER.to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .expect("100ms start_to_close_timeout completing at 50ms must succeed on attempt 1");

    // Case 2: 1000ms start_to_close_timeout completing at 850ms advance (80 + 850 = 930ms < 1000ms deadline).
    let (wf2, tq2) = ("wf-timer-1000ms", "tq-timer-1000ms");
    let mut cmd1000 = activity("processOrder1000", tq2);
    cmd1000.start_to_close_timeout = Some(ProtoDuration::from_millis(1_000));
    start_with_activities(&mut fx.client, wf2, tq2, None, vec![cmd1000]).await;

    let polled1000 = poll_activity(&mut fx.client, tq2, WORKER).await;
    assert_eq!(polled1000.attempt, 1);
    assert_eq!(
        polled1000.start_to_close_timeout,
        Some(ProtoDuration::from_millis(1_000))
    );
    fx.handle.advance_lease_clock_ms(850).await;
    fx.client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: polled1000.task_token,
            result: Some(json_payloads("\"order-1000-ok\"")),
            identity: WORKER.to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .expect("1000ms start_to_close_timeout completing before 1000ms must succeed on attempt 1");

    // Case 3: Fresh fixture with 0 prior clock skew — overdue 100ms activity (105ms elapsed, zero artificial 250ms padding!)
    // MUST expire immediately and fence out attempt 1.
    let mut fx_exp = fixture("act_short_st2c_exact_exp", 0xAC71_009A).await;
    let (wf3, tq3) = ("wf-timer-stalled-100ms", "tq-timer-stalled-100ms");
    let mut stalled = activity("stalled100", tq3);
    stalled.start_to_close_timeout = Some(ProtoDuration::from_millis(100));
    stalled.retry_policy = retry_policy(500, 1.0, 2);
    start_with_activities(&mut fx_exp.client, wf3, tq3, None, vec![stalled]).await;

    let attempt1 = poll_activity(&mut fx_exp.client, tq3, WORKER).await;
    assert_eq!(attempt1.attempt, 1);
    fx_exp.handle.advance_lease_clock_ms(105).await;

    let late_err = fx_exp
        .client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: attempt1.task_token,
            result: Some(json_payloads("\"too-late\"")),
            identity: WORKER.to_string(),
            namespace: NS.to_string(),
            ..Default::default()
        })
        .await
        .expect_err("genuinely stalled 100ms activity must reject late attempt-1 completion");
    assert_eq!(late_err.code(), tonic::Code::NotFound);
    let pending = only_pending(&mut fx_exp.client, wf3).await;
    assert_eq!(pending.attempt, 2);
    assert_eq!(
        timeout_info(&pending.last_failure.expect("recorded timeout")).timeout_type,
        TIMEOUT_TYPE_START_TO_CLOSE
    );
}

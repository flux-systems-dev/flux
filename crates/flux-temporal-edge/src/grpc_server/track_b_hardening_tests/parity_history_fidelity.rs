//! Field fidelity of `DescribeWorkflowExecution` and the event history against Temporal 1.32
//! (differential run of 4 December 2026, findings 1.0 and 2.1 to 2.4).

use super::*;

const NS: &str = "default";

fn tq(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        ..Default::default()
    })
}

fn json_payloads(raw: &str) -> Option<Payloads> {
    let mut metadata = HashMap::new();
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    Some(Payloads {
        payloads: vec![Payload {
            metadata,
            data: raw.as_bytes().to_vec(),
            ..Default::default()
        }],
    })
}

fn start_req(wf_id: &str, queue: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_id: wf_id.to_string(),
        workflow_type: Some(WorkflowType {
            name: "Scripted".to_string(),
        }),
        task_queue: tq(queue),
        identity: "starter".to_string(),
        request_id: format!("start-{wf_id}"),
        ..Default::default()
    }
}

async fn edge(seed: u64, tag: &str) -> FluxTemporalClient {
    let (_handle, _addr, client) =
        spawn_test_edge(seed, PathBuf::from(format!("/{tag}")), ShardConfig::default()).await;
    client
}

async fn poll_wft(client: &mut FluxTemporalClient, queue: &str) -> PollWorkflowTaskQueueResponse {
    client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: tq(queue),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn complete_wft(
    client: &mut FluxTemporalClient,
    task_token: Vec<u8>,
    commands: Vec<Command>,
) -> RespondWorkflowTaskCompletedResponse {
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token,
            commands,
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn poll_activity(
    client: &mut FluxTemporalClient,
    queue: &str,
) -> PollActivityTaskQueueResponse {
    client
        .poll_activity_task(PollActivityTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: tq(queue),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn history_of(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str) -> Vec<HistoryEvent> {
    client
        .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
            namespace: NS.to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: wf_id.to_string(),
                run_id: run_id.to_string(),
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .history
        .unwrap()
        .events
}

async fn describe(
    client: &mut FluxTemporalClient,
    wf_id: &str,
    run_id: &str,
) -> DescribeWorkflowExecutionResponse {
    client
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: NS.to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: wf_id.to_string(),
                run_id: run_id.to_string(),
            }),
        })
        .await
        .unwrap()
}

fn cmd(command_type: i32, attributes: command::Attributes) -> Command {
    Command {
        command_type,
        attributes: Some(attributes),
        ..Default::default()
    }
}

fn complete_cmd(result: &str) -> Command {
    cmd(
        COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        command::Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes {
                result: json_payloads(result),
            },
        ),
    )
}

fn timer_cmd(timer_id: &str, millis: u64) -> Command {
    cmd(
        COMMAND_TYPE_START_TIMER,
        command::Attributes::StartTimerCommandAttributes(StartTimerCommandAttributes {
            timer_id: timer_id.to_string(),
            start_to_fire_timeout: Some(ProtoDuration::from_millis(millis)),
        }),
    )
}

fn activity_cmd(attrs: ScheduleActivityTaskCommandAttributes) -> Command {
    cmd(
        COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        command::Attributes::ScheduleActivityTaskCommandAttributes(attrs),
    )
}

fn events_of(events: &[HistoryEvent], event_type: i32) -> Vec<&HistoryEvent> {
    events.iter().filter(|e| e.event_type == event_type).collect()
}


fn fail_cmd(message: &str, non_retryable: bool) -> Command {
    cmd(
        COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
        command::Attributes::FailWorkflowExecutionCommandAttributes(
            FailWorkflowExecutionCommandAttributes {
                failure: Some(app_failure(message, non_retryable)),
            },
        ),
    )
}

fn app_failure(message: &str, non_retryable: bool) -> Failure {
    Failure {
        message: message.to_string(),
        source: "test".to_string(),
        failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: "Boom".to_string(),
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn start_to_close_activity(activity_id: &str, queue: &str) -> ScheduleActivityTaskCommandAttributes {
    ScheduleActivityTaskCommandAttributes {
        activity_id: activity_id.to_string(),
        activity_type: Some(ActivityType {
            name: "act".to_string(),
        }),
        task_queue: tq(queue),
        start_to_close_timeout: Some(ProtoDuration::from_millis(5_000)),
        ..Default::default()
    }
}

fn started_attrs(events: &[HistoryEvent]) -> &WorkflowExecutionStartedEventAttributes {
    events[0]
        .workflow_execution_started_attrs()
        .expect("first event is WorkflowExecutionStarted")
}

fn activity_scheduled(events: &[HistoryEvent]) -> Vec<&ActivityTaskScheduledEventAttributes> {
    events
        .iter()
        .filter_map(|e| e.activity_task_scheduled_attrs())
        .collect()
}

/// Identities of the workers `WorkflowTaskCompleted` events name, in order.
fn task_completer_identities(events: &[HistoryEvent]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref a)) => {
                Some(a.identity.as_str())
            }
            _ => None,
        })
        .collect()
}

fn millis(d: Option<ProtoDuration>) -> Option<u64> {
    d.map(|d| d.to_millis())
}

/// `history_length` in `Describe` must be the number of events the history call returns,
/// at every point of a run (finding 2.1).
async fn assert_describe_matches_history(client: &mut FluxTemporalClient, wf_id: &str, run_id: &str) {
    let events = history_of(client, wf_id, run_id).await;
    let info = describe(client, wf_id, run_id)
        .await
        .workflow_execution_info
        .unwrap();
    assert_eq!(
        info.history_length,
        events.len() as i64,
        "Describe.history_length disagrees with GetWorkflowExecutionHistory"
    );
    assert_eq!(events.last().unwrap().event_id, events.len() as i64);
}

// Findings 1.0, 2.1 and 2.3. Temporal: `memo`, `search_attributes` and `auto_reset_points` are
// always set (`service/history/api/describeworkflow/api.go`), `history_length` is
// `nextEventID - 1`, and the worker's build id shows up as a reset point, the `BuildIds`
// search attribute and `most_recent_worker_version_stamp`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_reports_what_the_history_holds() {
    let mut client = edge(9811, "parity_hist_describe").await;
    let start = client.start_workflow(start_req("wf-desc", "q-desc")).await.unwrap();
    let run = start.run_id.clone();

    let fresh = describe(&mut client, "wf-desc", &run).await;
    let info = fresh.workflow_execution_info.clone().unwrap();
    assert_eq!(info.memo, Some(Memo::default()));
    assert_eq!(info.search_attributes, Some(SearchAttributes::default()));
    assert_eq!(info.auto_reset_points, Some(ResetPoints::default()));
    assert_eq!(info.most_recent_worker_version_stamp, None);
    assert_eq!(
        info.root_execution,
        Some(WorkflowExecution {
            workflow_id: "wf-desc".to_string(),
            run_id: run.clone(),
        })
    );
    let extended = fresh.workflow_extended_info.expect("workflow_extended_info");
    assert_eq!(extended.original_start_time, info.start_time);
    assert_eq!(
        extended.run_expiration_time.map(|t| t.seconds),
        Some(-62_135_596_800),
        "a run without a run timeout reports the zero time"
    );
    assert_eq!(extended.execution_expiration_time, None);
    assert!(!extended.cancel_requested);
    let request = extended
        .request_id_infos
        .get("start-wf-desc")
        .expect("the start request id");
    assert_eq!(request.event_type, EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
    assert_eq!(request.event_id, 1);
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;

    let t1 = poll_wft(&mut client, "q-desc").await;
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: t1.task_token,
            commands: vec![
                activity_cmd(start_to_close_activity("a1", "q-desc")),
                timer_cmd("t1", 60_000),
            ],
            identity: "worker-1".to_string(),
            binary_checksum: "checksum-1".to_string(),
            worker_version_stamp: Some(WorkerVersionStamp {
                build_id: "build-1".to_string(),
                ..Default::default()
            }),
            metering_metadata: Some(MeteringMetadata::default()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;

    let a1 = poll_activity(&mut client, "q-desc").await;
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: a1.task_token,
            result: json_payloads("1"),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;

    let t2 = poll_wft(&mut client, "q-desc").await;
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: t2.task_token,
            commands: vec![complete_cmd("\"done\"")],
            identity: "worker-2".to_string(),
            worker_version_stamp: Some(WorkerVersionStamp {
                build_id: "build-2".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_describe_matches_history(&mut client, "wf-desc", &run).await;

    let events = history_of(&mut client, "wf-desc", &run).await;
    let completed: Vec<&WorkflowTaskCompletedEventAttributes> = events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(completed.len(), 2);
    assert_eq!(completed[0].identity, "worker-1");
    assert_eq!(completed[0].binary_checksum, "checksum-1");
    assert_eq!(completed[0].worker_version.as_ref().unwrap().build_id, "build-1");
    assert_eq!(completed[0].metering_metadata, Some(MeteringMetadata::default()));
    assert_eq!(completed[1].identity, "worker-2");
    assert_eq!(completed[1].binary_checksum, "");
    assert_eq!(completed[1].worker_version.as_ref().unwrap().build_id, "build-2");
    assert_eq!(completed[1].metering_metadata, None);
    let wft_started: Vec<&WorkflowTaskStartedEventAttributes> = events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(wft_started[0].identity, "worker-1");
    assert_eq!(wft_started[1].worker_version.as_ref().unwrap().build_id, "build-2");

    let closed = describe(&mut client, "wf-desc", &run)
        .await
        .workflow_execution_info
        .unwrap();
    assert_eq!(closed.status, WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert_eq!(
        closed.most_recent_worker_version_stamp.unwrap().build_id,
        "build-2"
    );
    let build_ids = closed
        .search_attributes
        .unwrap()
        .indexed_fields
        .remove("BuildIds")
        .expect("BuildIds search attribute");
    assert_eq!(
        String::from_utf8(build_ids.data).unwrap(),
        r#"["unversioned","unversioned:build-1","unversioned:build-2"]"#
    );
    assert_eq!(build_ids.metadata.get("type").unwrap(), b"KeywordList");
    assert_eq!(build_ids.metadata.get("encoding").unwrap(), b"json/plain");
    let points = closed.auto_reset_points.unwrap().points;
    assert_eq!(points.len(), 2);
    assert_eq!(points[0].build_id, "build-1");
    assert_eq!(points[0].binary_checksum, "checksum-1");
    assert_eq!(points[0].run_id, run);
    assert_eq!(points[0].first_workflow_task_completed_id, 4);
    assert!(points[0].resettable);
    assert!(points[0].create_time.is_some());
    assert_eq!(points[1].build_id, "build-2");
}

// Finding 2.2, `WorkflowExecutionStarted`. Temporal: `workflow_id` is set, a workflow with no
// parent names no root, the run timeout defaults to the execution timeout
// (`common.OverrideWorkflowRunTimeout`), the expiration time is start plus the execution
// timeout, and a retry policy has its unset fields filled (`retrypolicy.EnsureDefaults`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn started_event_carries_what_temporal_records() {
    let mut client = edge(9812, "parity_hist_started").await;
    let plain = client.start_workflow(start_req("wf-plain", "q-started")).await.unwrap();
    let events = history_of(&mut client, "wf-plain", &plain.run_id).await;
    let attrs = started_attrs(&events);
    assert_eq!(attrs.workflow_id, "wf-plain");
    assert_eq!(attrs.root_workflow_execution, None);
    assert_eq!(attrs.workflow_run_timeout, None);
    assert_eq!(attrs.workflow_execution_expiration_time, None);
    assert_eq!(millis(attrs.first_workflow_task_backoff), Some(0));
    assert_eq!(attrs.retry_policy, None);
    assert_eq!(attrs.initiator, 0);
    assert_eq!(attrs.memo, None);

    let mut bounded_req = start_req("wf-bounded", "q-started");
    bounded_req.workflow_execution_timeout = Some(ProtoDuration::from_millis(90_000));
    bounded_req.retry_policy = Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(2_000)),
        maximum_attempts: 3,
        ..Default::default()
    });
    let bounded = client.start_workflow(bounded_req).await.unwrap();
    let events = history_of(&mut client, "wf-bounded", &bounded.run_id).await;
    let attrs = started_attrs(&events);
    assert_eq!(millis(attrs.workflow_execution_timeout), Some(90_000));
    assert_eq!(millis(attrs.workflow_run_timeout), Some(90_000));
    let started_ms = events[0].event_time.unwrap().to_epoch_millis();
    assert_eq!(
        attrs
            .workflow_execution_expiration_time
            .map(|t| t.to_epoch_millis()),
        Some(started_ms + 90_000)
    );
    let policy = attrs.retry_policy.clone().unwrap();
    assert_eq!(millis(policy.initial_interval), Some(2_000));
    assert_eq!(millis(policy.maximum_interval), Some(200_000));
    assert_eq!(policy.backoff_coefficient, 2.0);
    assert_eq!(policy.maximum_attempts, 3);

    let desc = describe(&mut client, "wf-bounded", &bounded.run_id).await;
    let cfg = desc.execution_config.unwrap();
    assert_eq!(millis(cfg.workflow_run_timeout), Some(90_000));
    let extended = desc.workflow_extended_info.unwrap();
    assert_eq!(
        extended.execution_expiration_time.map(|t| t.to_epoch_millis()),
        Some(started_ms + 90_000)
    );
    assert_eq!(
        extended.run_expiration_time.map(|t| t.to_epoch_millis()),
        Some(started_ms + 90_000)
    );
}

// Finding 2.2, `ActivityTaskScheduled`. Temporal (`validateAndNormalizeTimeouts`,
// `EnsureDefaults`): a missing retry policy is the default one (1 s, 2.0, 100 x initial);
// with only schedule-to-close, schedule-to-start and start-to-close take its value; all four
// timeouts are written, zero when unset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_scheduled_carries_effective_timeouts_and_retry_policy() {
    let mut client = edge(9813, "parity_hist_activity").await;
    let start = client.start_workflow(start_req("wf-act", "q-act")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-act").await;
    complete_wft(
        &mut client,
        t1.task_token,
        vec![
            activity_cmd(start_to_close_activity("only-start-to-close", "q-act")),
            activity_cmd(ScheduleActivityTaskCommandAttributes {
                activity_id: "only-schedule-to-close".to_string(),
                activity_type: Some(ActivityType {
                    name: "act".to_string(),
                }),
                task_queue: tq("q-act"),
                schedule_to_close_timeout: Some(ProtoDuration::from_millis(60_000)),
                heartbeat_timeout: Some(ProtoDuration::from_millis(90_000)),
                header: Some(Header::default()),
                use_workflow_build_id: true,
                retry_policy: Some(RetryPolicy {
                    initial_interval: Some(ProtoDuration::from_millis(3_000)),
                    backoff_coefficient: 1.5,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ],
    )
    .await;
    let events = history_of(&mut client, "wf-act", &start.run_id).await;
    let scheduled = activity_scheduled(&events);
    assert_eq!(scheduled.len(), 2);

    let a = scheduled[0];
    assert_eq!(millis(a.start_to_close_timeout), Some(5_000));
    assert_eq!(millis(a.schedule_to_close_timeout), Some(0));
    assert_eq!(millis(a.schedule_to_start_timeout), Some(0));
    assert_eq!(millis(a.heartbeat_timeout), Some(0));
    assert_eq!(a.header, None);
    assert!(!a.use_workflow_build_id);
    let default_policy = a.retry_policy.clone().expect("default retry policy");
    assert_eq!(millis(default_policy.initial_interval), Some(1_000));
    assert_eq!(default_policy.backoff_coefficient, 2.0);
    assert_eq!(millis(default_policy.maximum_interval), Some(100_000));
    assert_eq!(default_policy.maximum_attempts, 0);

    let b = scheduled[1];
    assert_eq!(millis(b.schedule_to_close_timeout), Some(60_000));
    assert_eq!(millis(b.schedule_to_start_timeout), Some(60_000));
    assert_eq!(millis(b.start_to_close_timeout), Some(60_000));
    assert_eq!(
        millis(b.heartbeat_timeout),
        Some(60_000),
        "a heartbeat timeout is capped at start-to-close"
    );
    assert_eq!(b.header, Some(Header::default()));
    assert!(b.use_workflow_build_id);
    let given_policy = b.retry_policy.clone().unwrap();
    assert_eq!(millis(given_policy.initial_interval), Some(3_000));
    assert_eq!(given_policy.backoff_coefficient, 1.5);
    assert_eq!(millis(given_policy.maximum_interval), Some(300_000));

    let task = poll_activity(&mut client, "q-act").await;
    let polled_policy = task.retry_policy.expect("the task carries the policy in force");
    assert!(millis(polled_policy.maximum_interval).unwrap() > 0);
    assert!(polled_policy.backoff_coefficient >= 1.0);
}

// Finding 2.2, `retry_state`. Temporal's `GetRetryBackoffDuration`: no retry policy is
// `RETRY_POLICY_NOT_SET`; with a policy the state is `IN_PROGRESS` while a retry follows,
// `MAXIMUM_ATTEMPTS_REACHED` on the last attempt and `NON_RETRYABLE_FAILURE` for a failure
// marked so. The run a retry starts has `initiator` `RETRY`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_failure_retry_state_follows_the_retry_policy() {
    let mut client = edge(9814, "parity_hist_retry_state").await;

    let no_policy = client.start_workflow(start_req("wf-nopolicy", "q-rs")).await.unwrap();
    let t = poll_wft(&mut client, "q-rs").await;
    complete_wft(&mut client, t.task_token, vec![fail_cmd("boom", false)]).await;
    let events = history_of(&mut client, "wf-nopolicy", &no_policy.run_id).await;
    let failed = events.last().unwrap();
    assert_eq!(failed.event_type, EVENT_TYPE_WORKFLOW_EXECUTION_FAILED);
    let Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(ref attrs)) =
        failed.attributes
    else {
        panic!("WorkflowExecutionFailed attributes");
    };
    assert_eq!(attrs.retry_state, RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert_eq!(task_completer_identities(&events), vec!["worker-1"]);

    let mut retried_req = start_req("wf-retried", "q-rs2");
    retried_req.retry_policy = Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(1)),
        maximum_attempts: 2,
        ..Default::default()
    });
    let first = client.start_workflow(retried_req).await.unwrap();
    let t = poll_wft(&mut client, "q-rs2").await;
    complete_wft(&mut client, t.task_token, vec![fail_cmd("first", false)]).await;
    let first_events = history_of(&mut client, "wf-retried", &first.run_id).await;
    let Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(ref first_failed)) =
        first_events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionFailed attributes");
    };
    assert_eq!(first_failed.retry_state, RETRY_STATE_IN_PROGRESS);
    let second_run = first_failed.new_execution_run_id.clone();
    assert!(!second_run.is_empty());

    let t = poll_wft(&mut client, "q-rs2").await;
    assert_eq!(t.workflow_execution.as_ref().unwrap().run_id, second_run);
    let second_started = t.history.as_ref().unwrap().events[0]
        .workflow_execution_started_attrs()
        .unwrap()
        .clone();
    assert_eq!(second_started.initiator, CONTINUE_AS_NEW_INITIATOR_RETRY);
    assert_eq!(second_started.identity, "", "a retry run is started by no client");
    assert_eq!(second_started.attempt, 2);
    assert_eq!(second_started.continued_execution_run_id, first.run_id);
    assert_eq!(second_started.root_workflow_execution, None);
    complete_wft(&mut client, t.task_token, vec![fail_cmd("second", false)]).await;
    let second_events = history_of(&mut client, "wf-retried", &second_run).await;
    let Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(ref second_failed)) =
        second_events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionFailed attributes");
    };
    assert_eq!(second_failed.retry_state, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED);
    let root = describe(&mut client, "wf-retried", &second_run)
        .await
        .workflow_execution_info
        .unwrap()
        .root_execution
        .unwrap();
    assert_eq!(root.run_id, second_run, "a run with no parent is its own root");

    let mut fatal_req = start_req("wf-fatal", "q-rs3");
    fatal_req.retry_policy = Some(RetryPolicy {
        maximum_attempts: 5,
        ..Default::default()
    });
    let fatal = client.start_workflow(fatal_req).await.unwrap();
    let t = poll_wft(&mut client, "q-rs3").await;
    complete_wft(&mut client, t.task_token, vec![fail_cmd("fatal", true)]).await;
    let fatal_events = history_of(&mut client, "wf-fatal", &fatal.run_id).await;
    let Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(ref fatal_failed)) =
        fatal_events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionFailed attributes");
    };
    assert_eq!(fatal_failed.retry_state, RETRY_STATE_NON_RETRYABLE_FAILURE);
}

// Finding 2.2: `WorkflowExecutionSignaled.request_id`, the requester of a cancellation
// (`CreateWorkflowExecutionCancelRequestedEvent`: cause is the request's reason, identity its
// identity) and the frontend's default terminate reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signal_cancel_and_terminate_events_name_their_request() {
    let mut client = edge(9815, "parity_hist_requests").await;
    let start = client.start_workflow(start_req("wf-req", "q-req")).await.unwrap();
    client
        .signal_workflow_execution(SignalWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-req".to_string(),
                run_id: String::new(),
            }),
            signal_name: "go".to_string(),
            identity: "signaller".to_string(),
            request_id: "signal-request-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-req".to_string(),
                run_id: String::new(),
            }),
            identity: "canceller".to_string(),
            reason: "no longer needed".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let cancel_requested = describe(&mut client, "wf-req", &start.run_id)
        .await
        .workflow_extended_info
        .unwrap()
        .cancel_requested;
    assert!(cancel_requested);
    client
        .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-req".to_string(),
                run_id: String::new(),
            }),
            identity: "operator".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let events = history_of(&mut client, "wf-req", &start.run_id).await;
    let signaled = events_of(&events, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED);
    let Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref sig)) =
        signaled[0].attributes
    else {
        panic!("WorkflowExecutionSignaled attributes");
    };
    assert_eq!(sig.request_id, "signal-request-1");
    assert_eq!(sig.identity, "signaller");
    assert_eq!(sig.external_workflow_execution, None);

    let cancel = events_of(&events, EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
    let Some(history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(ref c)) =
        cancel[0].attributes
    else {
        panic!("WorkflowExecutionCancelRequested attributes");
    };
    assert_eq!(c.cause, "no longer needed");
    assert_eq!(c.identity, "canceller");
    assert_eq!(c.external_workflow_execution, None);
    assert_eq!(c.external_initiated_event_id, 0);

    let Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(ref term)) =
        events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionTerminated attributes");
    };
    assert_eq!(term.reason, "terminated by user via frontend");
    assert_eq!(term.identity, "operator");
    assert_describe_matches_history(&mut client, "wf-req", &start.run_id).await;
}

fn child_cmd(attrs: StartChildWorkflowExecutionCommandAttributes) -> Command {
    cmd(
        COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
        command::Attributes::StartChildWorkflowExecutionCommandAttributes(attrs),
    )
}

/// Polls `queue` until a workflow task arrives whose history ends with an event of
/// `event_type` before the task's own scheduling, which is how a parent learns of its child.
async fn poll_wft_after(
    client: &mut FluxTemporalClient,
    queue: &str,
    event_type: i32,
) -> PollWorkflowTaskQueueResponse {
    let task = poll_wft(client, queue).await;
    let events = &task.history.as_ref().unwrap().events;
    assert!(
        events.iter().any(|e| e.event_type == event_type),
        "expected event type {event_type} in {:?}",
        events.iter().map(|e| e.event_type).collect::<Vec<_>>()
    );
    task
}

// Findings 2.2 to 2.4 for child workflows. Temporal's `ValidateStartChildExecutionAttributes`
// fills the task timeout (10 s), run timeout, parent close policy (`TERMINATE`) and id reuse
// policy (`ALLOW_DUPLICATE`); child and parent events carry the namespace id; the child names
// its parent as root and reports a zero run timeout; `Describe` on the parent lists the child
// while it runs; a parent's close cancels the child on behalf of the parent with no cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_workflow_events_carry_defaults_and_lineage() {
    let mut client = edge(9816, "parity_hist_child").await;
    let parent = client.start_workflow(start_req("wf-parent", "q-parent")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-parent").await;
    complete_wft(
        &mut client,
        t1.task_token,
        vec![child_cmd(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "wf-child".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Child".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "q-child".to_string(),
                ..Default::default()
            }),
            parent_close_policy: PARENT_CLOSE_POLICY_REQUEST_CANCEL,
            memo: Some(Memo::default()),
            inherit_build_id: true,
            ..Default::default()
        })],
    )
    .await;
    let t2 = poll_wft_after(
        &mut client,
        "q-parent",
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
    )
    .await;
    let namespace_id = crate::history_synth::namespace_uuid(NS);
    let parent_events = history_of(&mut client, "wf-parent", &parent.run_id).await;
    let initiated = parent_events
        .iter()
        .find_map(|e| e.start_child_workflow_execution_initiated_attrs())
        .expect("StartChildWorkflowExecutionInitiated");
    assert_eq!(initiated.namespace, NS);
    assert_eq!(initiated.namespace_id, namespace_id);
    assert_eq!(initiated.task_queue.as_ref().unwrap().kind, TASK_QUEUE_KIND_NORMAL);
    assert_eq!(millis(initiated.workflow_run_timeout), Some(0));
    assert_eq!(millis(initiated.workflow_task_timeout), Some(10_000));
    assert_eq!(initiated.parent_close_policy, PARENT_CLOSE_POLICY_REQUEST_CANCEL);
    assert_eq!(
        initiated.workflow_id_reuse_policy,
        WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
    );
    assert_eq!(initiated.memo, None, "an empty memo is not written");
    assert!(initiated.inherit_build_id);
    let initiated_id = parent_events
        .iter()
        .find(|e| e.event_type == EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
        .unwrap()
        .event_id;
    let Some(history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(ref child_started)) =
        events_of(&parent_events, EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED)[0].attributes
    else {
        panic!("ChildWorkflowExecutionStarted attributes");
    };
    assert_eq!(child_started.namespace_id, namespace_id);
    let child_run = child_started.workflow_execution.as_ref().unwrap().run_id.clone();

    let pending = describe(&mut client, "wf-parent", &parent.run_id)
        .await
        .pending_children;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].workflow_id, "wf-child");
    assert_eq!(pending[0].run_id, child_run);
    assert_eq!(pending[0].initiated_id, initiated_id);
    assert_eq!(pending[0].parent_close_policy, PARENT_CLOSE_POLICY_REQUEST_CANCEL);

    let child_events = history_of(&mut client, "wf-child", &child_run).await;
    let child_attrs = started_attrs(&child_events);
    assert_eq!(child_attrs.workflow_id, "wf-child");
    assert_eq!(child_attrs.parent_workflow_namespace, NS);
    assert_eq!(child_attrs.parent_workflow_namespace_id, namespace_id);
    assert_eq!(child_attrs.parent_initiated_event_id, initiated_id);
    assert_eq!(millis(child_attrs.workflow_run_timeout), Some(0));
    let parent_exec = WorkflowExecution {
        workflow_id: "wf-parent".to_string(),
        run_id: parent.run_id.clone(),
    };
    assert_eq!(child_attrs.root_workflow_execution, Some(parent_exec.clone()));
    let child_desc = describe(&mut client, "wf-child", &child_run).await;
    let child_info = child_desc.workflow_execution_info.unwrap();
    assert_eq!(child_info.root_execution, Some(parent_exec.clone()));
    assert_eq!(child_info.parent_namespace_id, namespace_id);
    assert_eq!(
        millis(child_desc.execution_config.unwrap().workflow_run_timeout),
        Some(0)
    );

    complete_wft(&mut client, t2.task_token, vec![complete_cmd("\"parent done\"")]).await;
    let child_task = poll_wft_after(
        &mut client,
        "q-child",
        EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
    )
    .await;
    let cancel_event = child_task
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find(|e| e.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
        .unwrap()
        .clone();
    let Some(history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(ref c)) =
        cancel_event.attributes
    else {
        panic!("WorkflowExecutionCancelRequested attributes");
    };
    assert_eq!(c.cause, "");
    assert_eq!(c.identity, "history-service");
    assert_eq!(c.external_workflow_execution, Some(parent_exec));
    assert_eq!(c.external_initiated_event_id, 0);
}

fn continue_as_new_cmd() -> Command {
    cmd(
        COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
        command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
            ContinueAsNewWorkflowExecutionCommandAttributes {
                workflow_type: Some(WorkflowType {
                    name: "Scripted".to_string(),
                }),
                task_queue: tq("q-can"),
                input: json_payloads("2"),
                inherit_build_id: true,
                ..Default::default()
            },
        ),
    )
}

// Finding 2.2 across continue-as-new. Temporal: the closing event carries the next run's
// timeouts (`ValidateContinueAsNewWorkflowExecutionAttributes`), the next run's start has
// `initiator` `WORKFLOW` and a run timeout even when zero, and a run with no parent is its own
// root in `Describe` (sdk-java `GetRootWorkflowExecutionTest`, sdk-go `TestRootWorkflow`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continue_as_new_run_reports_initiator_and_its_own_root() {
    let mut client = edge(9817, "parity_hist_can").await;
    let first = client.start_workflow(start_req("wf-can", "q-can")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-can").await;
    complete_wft(&mut client, t1.task_token, vec![continue_as_new_cmd()]).await;

    let first_events = history_of(&mut client, "wf-can", &first.run_id).await;
    let Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(ref can)) =
        first_events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionContinuedAsNew attributes");
    };
    assert_eq!(millis(can.workflow_run_timeout), Some(0));
    assert_eq!(millis(can.workflow_task_timeout), Some(10_000));
    assert_eq!(can.initiator, CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
    assert!(can.inherit_build_id);
    assert_eq!(can.memo, None);
    assert_eq!(task_completer_identities(&first_events), vec!["worker-1"]);
    let second_run = can.new_execution_run_id.clone();
    assert_describe_matches_history(&mut client, "wf-can", &first.run_id).await;

    let second_events = history_of(&mut client, "wf-can", &second_run).await;
    let attrs = started_attrs(&second_events);
    assert_eq!(attrs.initiator, CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
    assert_eq!(attrs.identity, "", "a continued run is started by no client");
    assert_eq!(attrs.continued_execution_run_id, first.run_id);
    assert_eq!(attrs.first_execution_run_id, first.run_id);
    assert_eq!(attrs.original_execution_run_id, second_run);
    assert_eq!(millis(attrs.workflow_run_timeout), Some(0));
    assert_eq!(attrs.root_workflow_execution, None);

    let info = describe(&mut client, "wf-can", &second_run)
        .await
        .workflow_execution_info
        .unwrap();
    assert_eq!(info.first_run_id, first.run_id);
    assert_eq!(
        info.root_execution,
        Some(WorkflowExecution {
            workflow_id: "wf-can".to_string(),
            run_id: second_run.clone(),
        })
    );
    assert_describe_matches_history(&mut client, "wf-can", &second_run).await;
}

async fn fail_activity(client: &mut FluxTemporalClient, task_token: Vec<u8>, failure: Failure) {
    let _: RespondActivityTaskFailedResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
            RespondActivityTaskFailedRequest {
                task_token,
                failure: Some(failure),
                identity: "worker-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

// Finding 2.2 for activities. Temporal writes `ActivityTaskStarted` when the activity closes
// and puts the previous attempt's failure in `last_failure`; an activity cancelled before any
// worker took it is closed with the details `"ACTIVITY_ID_NOT_STARTED"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_events_report_the_previous_failure_and_unstarted_cancel() {
    let mut client = edge(9818, "parity_hist_activity_retry").await;
    let start = client.start_workflow(start_req("wf-retry-act", "q-ra")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-ra").await;
    let mut retried = start_to_close_activity("retried", "q-ra");
    retried.retry_policy = Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(1)),
        ..Default::default()
    });
    complete_wft(&mut client, t1.task_token, vec![activity_cmd(retried)]).await;

    let first_attempt = poll_activity(&mut client, "q-ra").await;
    assert_eq!(first_attempt.attempt, 1);
    let first_failure = app_failure("try again", false);
    fail_activity(&mut client, first_attempt.task_token, first_failure.clone()).await;
    let second_attempt = poll_activity(&mut client, "q-ra").await;
    assert_eq!(second_attempt.attempt, 2);
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: second_attempt.task_token,
            result: json_payloads("1"),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let t2 = poll_wft(&mut client, "q-ra").await;
    let Some(history_event::Attributes::ActivityTaskStartedEventAttributes(ref started)) = t2
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_STARTED)
        .unwrap()
        .attributes
    else {
        panic!("ActivityTaskStarted attributes");
    };
    assert_eq!(started.attempt, 2);
    assert_eq!(started.last_failure, Some(first_failure));

    complete_wft(
        &mut client,
        t2.task_token,
        vec![
            activity_cmd(ScheduleActivityTaskCommandAttributes {
                task_queue: tq("q-nobody-polls"),
                ..start_to_close_activity("never-taken", "q-nobody-polls")
            }),
            timer_cmd("wake", 1),
        ],
    )
    .await;
    let t3 = poll_wft(&mut client, "q-ra").await;
    let never_taken_scheduled = t3
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .rfind(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
        .unwrap()
        .event_id;
    complete_wft(
        &mut client,
        t3.task_token,
        vec![cmd(
            COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
            command::Attributes::RequestCancelActivityTaskCommandAttributes(
                RequestCancelActivityTaskCommandAttributes {
                    scheduled_event_id: never_taken_scheduled,
                },
            ),
        )],
    )
    .await;
    let events = history_of(&mut client, "wf-retry-act", &start.run_id).await;
    let canceled = events_of(&events, EVENT_TYPE_ACTIVITY_TASK_CANCELED);
    assert_eq!(canceled.len(), 1, "{:?}", events.iter().map(|e| e.event_type).collect::<Vec<_>>());
    let Some(history_event::Attributes::ActivityTaskCanceledEventAttributes(ref attrs)) =
        canceled[0].attributes
    else {
        panic!("ActivityTaskCanceled attributes");
    };
    assert_eq!(attrs.started_event_id, 0);
    assert_eq!(attrs.details, json_payloads("\"ACTIVITY_ID_NOT_STARTED\""));
    assert_describe_matches_history(&mut client, "wf-retry-act", &start.run_id).await;
}

// Finding 2.2 for workflows that signal and cancel other workflows. Temporal: the target's
// `WorkflowExecutionSignaled` and `WorkflowExecutionCancelRequested` name the sender
// (`external_workflow_execution`), the cancel also the sender's initiating event; the sender's
// events carry the namespace id, and `ExternalWorkflowExecutionCancelRequested` names the
// target as the command did, without a run id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_between_workflows_name_the_sender() {
    let mut client = edge(9819, "parity_hist_external").await;
    let target = client.start_workflow(start_req("wf-target", "q-target")).await.unwrap();
    let sender = client.start_workflow(start_req("wf-sender", "q-sender")).await.unwrap();
    let sender_exec = WorkflowExecution {
        workflow_id: "wf-sender".to_string(),
        run_id: sender.run_id.clone(),
    };
    let t1 = poll_wft(&mut client, "q-sender").await;
    complete_wft(
        &mut client,
        t1.task_token,
        vec![
            cmd(
                COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
                command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    SignalExternalWorkflowExecutionCommandAttributes {
                        namespace: NS.to_string(),
                        execution: Some(WorkflowExecution {
                            workflow_id: "wf-target".to_string(),
                            run_id: String::new(),
                        }),
                        signal_name: "from-a-workflow".to_string(),
                        ..Default::default()
                    },
                ),
            ),
            cmd(
                COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
                command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    RequestCancelExternalWorkflowExecutionCommandAttributes {
                        namespace: NS.to_string(),
                        workflow_id: "wf-target".to_string(),
                        reason: "stop".to_string(),
                        ..Default::default()
                    },
                ),
            ),
        ],
    )
    .await;
    // The sender is woken once the target has taken both requests.
    let t2 = poll_wft_after(
        &mut client,
        "q-sender",
        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
    )
    .await;
    let sender_events = t2.history.unwrap().events;
    let namespace_id = crate::history_synth::namespace_uuid(NS);
    let cancel_initiated = events_of(
        &sender_events,
        EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
    )[0];
    let Some(
        history_event::Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
            ref init,
        ),
    ) = cancel_initiated.attributes
    else {
        panic!("RequestCancelExternalWorkflowExecutionInitiated attributes");
    };
    assert_eq!(init.namespace_id, namespace_id);
    let Some(history_event::Attributes::ExternalWorkflowExecutionCancelRequestedEventAttributes(
        ref ack,
    )) = events_of(
        &sender_events,
        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
    )[0]
    .attributes
    else {
        panic!("ExternalWorkflowExecutionCancelRequested attributes");
    };
    assert_eq!(ack.namespace_id, namespace_id);
    assert_eq!(ack.initiated_event_id, cancel_initiated.event_id);
    assert_eq!(
        ack.workflow_execution,
        Some(WorkflowExecution {
            workflow_id: "wf-target".to_string(),
            run_id: String::new(),
        })
    );
    let Some(history_event::Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
        ref sig_init,
    )) = events_of(
        &sender_events,
        EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
    )[0]
    .attributes
    else {
        panic!("SignalExternalWorkflowExecutionInitiated attributes");
    };
    assert_eq!(sig_init.namespace_id, namespace_id);

    let target_events = history_of(&mut client, "wf-target", &target.run_id).await;
    let Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref signaled)) =
        events_of(&target_events, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)[0].attributes
    else {
        panic!("WorkflowExecutionSignaled attributes");
    };
    assert_eq!(signaled.external_workflow_execution, Some(sender_exec.clone()));
    assert!(!signaled.request_id.is_empty());
    let Some(history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(
        ref cancel,
    )) = events_of(&target_events, EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)[0].attributes
    else {
        panic!("WorkflowExecutionCancelRequested attributes");
    };
    assert_eq!(cancel.external_workflow_execution, Some(sender_exec));
    assert_eq!(cancel.external_initiated_event_id, cancel_initiated.event_id);
    assert_eq!(cancel.cause, "stop");
    assert_eq!(cancel.identity, "worker-1");
}

// Finding 2.2, `accepted_request_sequencing_event_id`. Temporal sequences an update request
// after the scheduling of the workflow task that delivers it (`registry.Send`:
// `workflowTaskStartedEventID - 1`), and the acceptance event records that id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_is_sequenced_after_its_workflow_task_is_scheduled() {
    let mut client = edge(9820, "parity_hist_update").await;
    let start = client.start_workflow(start_req("wf-upd-seq", "q-upd")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-upd").await;
    complete_wft(&mut client, t1.task_token, vec![timer_cmd("t", 600_000)]).await;
    let admitted: UpdateWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution",
            UpdateWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: "wf-upd-seq".to_string(),
                    run_id: start.run_id.clone(),
                }),
                wait_policy: Some(UpdateWaitPolicy {
                    lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
                }),
                request: Some(UpdateRequest {
                    meta: Some(UpdateMeta {
                        update_id: "u1".to_string(),
                        identity: "caller".to_string(),
                    }),
                    input: Some(UpdateInput {
                        header: None,
                        name: "set".to_string(),
                        args: None,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(admitted.update_ref.unwrap().update_id, "u1");

    let t2 = poll_wft(&mut client, "q-upd").await;
    assert_eq!(t2.messages.len(), 1);
    let request_msg = &t2.messages[0];
    let Some(ProtocolSequencingId::EventId(sequencing_id)) = request_msg.sequencing_id else {
        panic!("the update request carries an event sequencing id");
    };
    assert_eq!(sequencing_id, t2.started_event_id - 1);
    let accept_id = "u1/accept".to_string();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: t2.task_token,
            commands: vec![cmd(
                COMMAND_TYPE_PROTOCOL_MESSAGE,
                command::Attributes::ProtocolMessageCommandAttributes(
                    ProtocolMessageCommandAttributes {
                        message_id: accept_id.clone(),
                    },
                ),
            )],
            messages: vec![ProtocolMessage {
                id: accept_id,
                protocol_instance_id: "u1".to_string(),
                sequencing_id: None,
                body: Some(ProtoAny {
                    type_url: TYPE_URL_UPDATE_ACCEPTANCE.to_string(),
                    value: UpdateAcceptance {
                        accepted_request_message_id: request_msg.id.clone(),
                        accepted_request_sequencing_event_id: sequencing_id,
                        accepted_request: None,
                    }
                    .encode_to_vec(),
                }),
            }],
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let events = history_of(&mut client, "wf-upd-seq", &start.run_id).await;
    let accepted = events_of(&events, EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)[0];
    let Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(ref acc)) =
        accepted.attributes
    else {
        panic!("WorkflowExecutionUpdateAccepted attributes");
    };
    let delivering_task_scheduled = events
        .iter()
        .rfind(|e| {
            e.event_type == EVENT_TYPE_WORKFLOW_TASK_SCHEDULED && e.event_id < accepted.event_id
        })
        .unwrap()
        .event_id;
    assert_eq!(
        acc.accepted_request_sequencing_event_id,
        delivering_task_scheduled
    );
    assert_describe_matches_history(&mut client, "wf-upd-seq", &start.run_id).await;
}

// Finding 2.2, `WorkflowExecutionTimedOut.retry_state`: a run timeout on a workflow with no
// retry policy is `RETRY_POLICY_NOT_SET`; an expired execution timeout is `TIMEOUT`
// (`timer_queue_active_task_executor.go`, run and execution timeout tasks).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_timeout_retry_state_tells_run_from_execution_timeout() {
    let mut client = edge(9821, "parity_hist_timeout").await;
    let mut run_req = start_req("wf-run-timeout", "q-to-run");
    run_req.workflow_run_timeout = Some(ProtoDuration::from_millis(1_000));
    let run_bound = client.start_workflow(run_req).await.unwrap();
    let mut exec_req = start_req("wf-exec-timeout", "q-to-exec");
    exec_req.workflow_execution_timeout = Some(ProtoDuration::from_millis(1_000));
    let exec_bound = client.start_workflow(exec_req).await.unwrap();

    let close_event = |events: Vec<HistoryEvent>| events.last().cloned().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let (run_close, exec_close) = loop {
        let a = close_event(history_of(&mut client, "wf-run-timeout", &run_bound.run_id).await);
        let b = close_event(history_of(&mut client, "wf-exec-timeout", &exec_bound.run_id).await);
        if a.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
            && b.event_type == EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
        {
            break (a, b);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "workflows did not time out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let Some(history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(ref run_attrs)) =
        run_close.attributes
    else {
        panic!("WorkflowExecutionTimedOut attributes");
    };
    assert_eq!(run_attrs.retry_state, RETRY_STATE_RETRY_POLICY_NOT_SET);
    let Some(history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(ref exec_attrs)) =
        exec_close.attributes
    else {
        panic!("WorkflowExecutionTimedOut attributes");
    };
    assert_eq!(exec_attrs.retry_state, RETRY_STATE_TIMEOUT);
    assert_describe_matches_history(&mut client, "wf-run-timeout", &run_bound.run_id).await;
}

fn replay_journal(dir: &std::path::Path) -> (MetaJournal, HashMap<u128, WorkflowMeta>, HashMap<String, (u128, u32)>) {
    let mut meta = HashMap::new();
    let mut latest = HashMap::new();
    let mut runs = HashMap::new();
    let journal = MetaJournal::open_and_replay(dir, 0, 0, &mut meta, &mut latest, &mut runs).unwrap();
    (journal, meta, runs)
}

/// The recorded facts of one run that must outlive a restart.
fn fidelity_snapshot(
    meta: &HashMap<u128, WorkflowMeta>,
    runs: &HashMap<String, (u128, u32)>,
    run_id: &str,
) -> (
    i32,
    bool,
    Vec<((u32, u32), crate::history_synth::WftWorkerAttrs)>,
    Vec<(u32, crate::history_synth::SignalOrigin)>,
    Vec<((u32, u32), WorkflowExecutionCancelRequestedEventAttributes)>,
    Vec<((u32, u32), Failure)>,
    Vec<((u32, u32), u8)>,
    Vec<(u32, fidelity_records::ClosedHistoryStats)>,
) {
    let run_meta = meta.get(&runs.get(run_id).unwrap().0).unwrap();
    let f = &run_meta.fidelity;
    let mut signals: Vec<_> = f.signal_origins.iter().map(|(k, v)| (*k, v.clone())).collect();
    signals.sort_by_key(|(k, _)| *k);
    let mut cancels: Vec<_> = f.cancel_requests.iter().map(|(k, v)| (*k, v.clone())).collect();
    cancels.sort_by_key(|(k, _)| *k);
    // The previous attempt's failure is kept with the activity's attempt state.
    let mut failures: Vec<_> = run_meta
        .activity_attempts
        .iter()
        .filter_map(|(k, a)| a.retry_last_failure.clone().map(|f| (*k, f)))
        .collect();
    failures.sort_by_key(|(k, _)| *k);
    let mut flags: Vec<_> = f.activity_cmd_flags.iter().map(|(k, v)| (*k, *v)).collect();
    flags.sort_by_key(|(k, _)| *k);
    let mut closed: Vec<_> = f.closed_history.iter().map(|(k, v)| (*k, *v)).collect();
    closed.sort_by_key(|(k, _)| *k);
    (
        f.initiator,
        f.run_timeout_recorded,
        f.wft_workers.iter().map(|(k, v)| (*k, v.clone())).collect(),
        signals,
        cancels,
        failures,
        flags,
        closed,
    )
}

// The values above that no DAG step carries are recorded in `.flux.meta`. They must survive a
// replay of the journal and its compaction, and the frames that carry signal request ids must
// still yield the request-id set an older build reads from them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recorded_fidelity_state_survives_journal_replay_and_compaction() {
    let tdir = ScopedTestDir::new("parity_hist_journal");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9822, tdir.0.clone(), ShardConfig::default()).await;
    let first = client.start_workflow(start_req("wf-journal", "q-can")).await.unwrap();
    client
        .signal_workflow_execution(SignalWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-journal".to_string(),
                run_id: String::new(),
            }),
            signal_name: "go".to_string(),
            request_id: "journal-signal-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
            namespace: NS.to_string(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "wf-journal".to_string(),
                run_id: String::new(),
            }),
            identity: "canceller".to_string(),
            reason: "why".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let t1 = poll_wft(&mut client, "q-can").await;
    let mut retried = start_to_close_activity("a1", "q-can");
    retried.header = Some(Header::default());
    retried.retry_policy = Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(1)),
        ..Default::default()
    });
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: t1.task_token,
            commands: vec![activity_cmd(retried)],
            identity: "worker-1".to_string(),
            binary_checksum: "sum".to_string(),
            worker_version_stamp: Some(WorkerVersionStamp {
                build_id: "build-1".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let attempt = poll_activity(&mut client, "q-can").await;
    fail_activity(&mut client, attempt.task_token, app_failure("once", false)).await;
    let attempt = poll_activity(&mut client, "q-can").await;
    assert_eq!(attempt.attempt, 2);
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: attempt.task_token,
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let t2 = poll_wft(&mut client, "q-can").await;
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: t2.task_token,
            commands: vec![continue_as_new_cmd()],
            identity: "worker-1".to_string(),
            binary_checksum: "sum".to_string(),
            worker_version_stamp: Some(WorkerVersionStamp {
                build_id: "build-1".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let first_events = history_of(&mut client, "wf-journal", &first.run_id).await;
    let Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(ref can)) =
        first_events.last().unwrap().attributes
    else {
        panic!("WorkflowExecutionContinuedAsNew attributes");
    };
    let second_run = can.new_execution_run_id.clone();

    let (mut journal, replayed, runs) = replay_journal(&tdir.0);
    let first_facts = fidelity_snapshot(&replayed, &runs, &first.run_id);
    let (initiator, _, workers, signals, cancels, failures, flags, closed) = first_facts.clone();
    assert_eq!(initiator, 0);
    assert_eq!(workers.len(), 1, "one worker completed every task: one record");
    assert_eq!(workers[0].1.identity, "worker-1");
    assert_eq!(workers[0].1.binary_checksum, "sum");
    assert_eq!(workers[0].1.worker_version.as_ref().unwrap().build_id, "build-1");
    assert_eq!(signals.len(), 1);
    assert_eq!(signals[0].1.request_id, "journal-signal-1");
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].1.identity, "canceller");
    assert_eq!(cancels[0].1.cause, "why");
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].1.message, "once");
    assert_eq!(
        flags[0].1,
        crate::history_synth::ACTIVITY_CMD_HEADER_PRESENT
    );
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].1.events, first_events.len() as i64);
    let first_root = runs.get(&first.run_id).unwrap().0;
    assert!(
        replayed
            .get(&first_root)
            .unwrap()
            .signal_req_ids
            .contains("journal-signal-1"),
        "the extended frame still feeds signal de-duplication"
    );
    let second_facts = fidelity_snapshot(&replayed, &runs, &second_run);
    assert_eq!(second_facts.0, CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
    assert!(second_facts.1);

    journal.pending_repl_bytes.clear();
    journal.compact_single_node_with_threshold(1, 0, &replayed);
    drop(journal);
    let (_journal, compacted, compacted_runs) = replay_journal(&tdir.0);
    assert_eq!(
        fidelity_snapshot(&compacted, &compacted_runs, &first.run_id),
        first_facts
    );
    assert_eq!(
        fidelity_snapshot(&compacted, &compacted_runs, &second_run),
        second_facts
    );
    assert!(compacted
        .get(&first_root)
        .unwrap()
        .signal_req_ids
        .contains("journal-signal-1"));
}

// Finding 2.1 for listings: a closed workflow is listed with the length of its archived
// history, the number `Describe` and the history call agree on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listed_closed_workflow_reports_its_history_length() {
    let mut client = edge(9823, "parity_hist_list").await;
    let start = client.start_workflow(start_req("wf-listed", "q-list")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-list").await;
    complete_wft(&mut client, t1.task_token, vec![complete_cmd("1")]).await;
    let events = history_of(&mut client, "wf-listed", &start.run_id).await;
    let listed: ListWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: NS.to_string(),
                page_size: 10,
                next_page_token: Vec::new(),
                query: "WorkflowId = 'wf-listed'".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.executions.len(), 1);
    assert_eq!(listed.executions[0].history_length, events.len() as i64);
    assert_eq!(listed.executions[0].memo, Some(Memo::default()));
    assert_describe_matches_history(&mut client, "wf-listed", &start.run_id).await;
}

// Finding 2.2, `ActivityTaskStarted.last_failure` after a timed-out attempt: Temporal reports
// the server's timeout failure, `activity StartToClose timeout` (`failure.NewTimeoutFailure`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activity_started_reports_a_timed_out_previous_attempt() {
    let mut client = edge(9824, "parity_hist_activity_timeout").await;
    client.start_workflow(start_req("wf-act-to", "q-ato")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-ato").await;
    let mut slow = start_to_close_activity("slow", "q-ato");
    slow.start_to_close_timeout = Some(ProtoDuration::from_millis(1_000));
    slow.retry_policy = Some(RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(1)),
        maximum_attempts: 2,
        ..Default::default()
    });
    complete_wft(&mut client, t1.task_token, vec![activity_cmd(slow)]).await;
    let abandoned = poll_activity(&mut client, "q-ato").await;
    assert_eq!(abandoned.attempt, 1);
    let second = poll_activity(&mut client, "q-ato").await;
    assert_eq!(second.attempt, 2);
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: second.task_token,
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let t2 = poll_wft(&mut client, "q-ato").await;
    let Some(history_event::Attributes::ActivityTaskStartedEventAttributes(ref started)) = t2
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_STARTED)
        .unwrap()
        .attributes
    else {
        panic!("ActivityTaskStarted attributes");
    };
    assert_eq!(started.attempt, 2);
    let last_failure = started.last_failure.clone().expect("last_failure");
    assert_eq!(last_failure.message, "activity StartToClose timeout");
    assert_eq!(last_failure.source, "Server");
    let Some(failure::FailureInfo::TimeoutFailureInfo(ref info)) = last_failure.failure_info else {
        panic!("timeout failure info");
    };
    assert_eq!(info.timeout_type, TIMEOUT_TYPE_START_TO_CLOSE);
}

// Finding 2.2, `ChildWorkflowExecutionFailed.retry_state`: the parent is told the state the
// child's own close recorded, `RETRY_POLICY_NOT_SET` for a child started without a policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parent_sees_the_retry_state_of_its_failed_child() {
    let mut client = edge(9825, "parity_hist_child_failed").await;
    client.start_workflow(start_req("wf-cf-parent", "q-cf-parent")).await.unwrap();
    let t1 = poll_wft(&mut client, "q-cf-parent").await;
    complete_wft(
        &mut client,
        t1.task_token,
        vec![child_cmd(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "wf-cf-child".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Child".to_string(),
            }),
            task_queue: tq("q-cf-child"),
            ..Default::default()
        })],
    )
    .await;
    let child_task = poll_wft(&mut client, "q-cf-child").await;
    complete_wft(&mut client, child_task.task_token, vec![fail_cmd("child broke", false)]).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let failed_attrs = loop {
        let task = poll_wft(&mut client, "q-cf-parent").await;
        let found = task.history.as_ref().unwrap().events.iter().find_map(|e| {
            match e.attributes {
                Some(history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(
                    ref a,
                )) => Some(a.clone()),
                _ => None,
            }
        });
        if let Some(attrs) = found {
            break attrs;
        }
        complete_wft(&mut client, task.task_token, Vec::new()).await;
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent never heard of the child's failure"
        );
    };
    assert_eq!(failed_attrs.retry_state, RETRY_STATE_RETRY_POLICY_NOT_SET);
    assert_eq!(
        failed_attrs.namespace_id,
        crate::history_synth::namespace_uuid(NS)
    );
    assert_eq!(failed_attrs.failure.unwrap().message, "child broke");
}

// Unversioned `WorkerVersionStamp` (`worker_version` vs `binary_checksum`), `worker_deployment_name`,
// `ActivityTaskStarted.worker_version`, `GetSystemInfo.capabilities.build_id_based_versioning`,
// `DescribeWorkflowExecution` / `ListWorkflowExecutions`, and `.flux.meta` replay & compaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unversioned_worker_version_stamp_deployment_name_and_legacy_binary_checksum_parity() {
    use flux_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;

    let tdir = ScopedTestDir::new("parity_hist_wv_stamp");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9826, tdir.0.clone(), ShardConfig::default()).await;

    // 1. `GetSystemInfo` advertises `build_id_based_versioning: true` so SDKs send
    //    `WorkerVersionCapabilities` / `WorkerVersionStamp` with empty `binary_checksum`.
    let sys: GetSystemInfoResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
            GetSystemInfoRequest {},
        )
        .await
        .unwrap();
    assert!(sys.capabilities.unwrap().build_id_based_versioning);

    let start = client
        .start_workflow(start_req("wf-wv-unversioned", "q-wv"))
        .await
        .unwrap();
    let run = start.run_id.clone();

    // 2. Poll WFT #1 with unversioned `worker_version_capabilities` + `deployment_options`:
    //    both the polled history AND external `GetWorkflowExecutionHistory` during the active
    //    lease carry `identity` and `worker_version`, while `most_recent_worker_version_stamp`
    //    on `DescribeWorkflowExecution` stays `None` until completion.
    let stamp_1_0 = WorkerVersionStamp {
        build_id: "1.0".to_string(),
        use_versioning: false,
    };
    let stamp_1_1 = WorkerVersionStamp {
        build_id: "1.1".to_string(),
        use_versioning: false,
    };
    let dep_opts_a = WorkerDeploymentOptions {
        deployment_name: "dep-a".to_string(),
        build_id: "1.0".to_string(),
        worker_versioning_mode: 1, // WORKER_VERSIONING_MODE_UNVERSIONED
    };
    let dep_opts_b = WorkerDeploymentOptions {
        deployment_name: "dep-b".to_string(),
        build_id: "1.1".to_string(),
        worker_versioning_mode: 1,
    };
    let poll_1 = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: tq("q-wv"),
            identity: "py-worker-1".to_string(),
            worker_version_capabilities: Some(WorkerVersionCapabilities {
                build_id: "1.0".to_string(),
                use_versioning: false,
                deployment_series_name: String::new(),
            }),
            deployment_options: Some(dep_opts_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let live_polled_started = poll_1
        .history
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref a)) => {
                Some(a.clone())
            }
            _ => None,
        })
        .expect("polled WorkflowTaskStarted");
    assert_eq!(live_polled_started.identity, "py-worker-1");
    assert_eq!(live_polled_started.worker_version, Some(stamp_1_0.clone()));

    let ext_during_lease = history_of(&mut client, "wf-wv-unversioned", &run).await;
    let ext_started = ext_during_lease
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref a)) => {
                Some(a.clone())
            }
            _ => None,
        })
        .expect("external WorkflowTaskStarted during lease");
    assert_eq!(ext_started.identity, "py-worker-1");
    assert_eq!(ext_started.worker_version, Some(stamp_1_0.clone()));
    assert_eq!(
        describe(&mut client, "wf-wv-unversioned", &run)
            .await
            .workflow_execution_info
            .unwrap()
            .most_recent_worker_version_stamp,
        None,
        "most_recent_worker_version_stamp is only set once a WFT completes"
    );

    // 3. Fail the first WFT attempt with `worker_version: Some(1.0)` and empty `binary_checksum`:
    //    `WorkflowTaskStarted` before `WorkflowTaskFailed` preserves `worker_version`, while
    //    `WorkflowTaskFailed.binary_checksum` stays empty.
    let _: RespondWorkflowTaskFailedResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed",
            RespondWorkflowTaskFailedRequest {
                task_token: poll_1.task_token,
                cause: 1,
                failure: Some(app_failure("transient workflow bug", true)),
                identity: "py-worker-1".to_string(),
                binary_checksum: String::new(),
                namespace: NS.to_string(),
                worker_version: Some(stamp_1_0.clone()),
                deployment_options: Some(dep_opts_a.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // 4. Poll retry & complete WFT #1 on `"1.0"` (`dep-a`), scheduling 3 activities:
    //    one that completes via token (`worker_version = Some(1.0)`),
    //    one that fails non-retryably via token (`worker_version = Some(1.0)`),
    //    and one that times out (`worker_version = None`).
    let retry_poll = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: tq("q-wv"),
            identity: "py-worker-1".to_string(),
            worker_version_capabilities: Some(WorkerVersionCapabilities {
                build_id: "1.0".to_string(),
                use_versioning: false,
                deployment_series_name: String::new(),
            }),
            deployment_options: Some(dep_opts_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let act_ok = start_to_close_activity("act-ok", "q-wv-ok");
    let mut act_fail = start_to_close_activity("act-fail", "q-wv-fail");
    act_fail.retry_policy = Some(RetryPolicy {
        maximum_attempts: 1,
        ..Default::default()
    });
    let mut act_to = start_to_close_activity("act-to", "q-wv-to");
    act_to.start_to_close_timeout = Some(ProtoDuration::from_millis(1_000));
    act_to.retry_policy = Some(RetryPolicy {
        maximum_attempts: 1,
        ..Default::default()
    });
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: retry_poll.task_token,
            commands: vec![
                activity_cmd(act_ok),
                activity_cmd(act_fail),
                activity_cmd(act_to),
            ],
            identity: "py-worker-1".to_string(),
            binary_checksum: String::new(),
            worker_version_stamp: Some(stamp_1_0.clone()),
            deployment_options: Some(dep_opts_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

    let polled_ok = poll_activity(&mut client, "q-wv-ok").await;
    client
        .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
            task_token: polled_ok.task_token,
            result: json_payloads("\"ok\""),
            identity: "act-worker-1".to_string(),
            worker_version: Some(stamp_1_0.clone()),
            deployment_options: Some(dep_opts_a.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

    let polled_fail = poll_activity(&mut client, "q-wv-fail").await;
    let _: RespondActivityTaskFailedResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
            RespondActivityTaskFailedRequest {
                task_token: polled_fail.task_token,
                failure: Some(app_failure("non-retryable", true)),
                identity: "act-worker-1".to_string(),
                worker_version: Some(stamp_1_0.clone()),
                deployment_options: Some(dep_opts_a.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Poll `act-to` and let its 1s StartToClose timeout expire without a worker response.
    let _abandoned_to = poll_activity(&mut client, "q-wv-to").await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let evs = history_of(&mut client, "wf-wv-unversioned", &run).await;
        if evs.iter().any(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "act-to did not time out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // 5. Complete final WFT on `"1.1"` (`dep-b`).
    let poll_2 = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: NS.to_string(),
            task_queue: tq("q-wv"),
            identity: "py-worker-2".to_string(),
            worker_version_capabilities: Some(WorkerVersionCapabilities {
                build_id: "1.1".to_string(),
                use_versioning: false,
                deployment_series_name: String::new(),
            }),
            deployment_options: Some(dep_opts_b.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: poll_2.task_token,
            commands: vec![complete_cmd("\"all-done\"")],
            identity: "py-worker-2".to_string(),
            binary_checksum: String::new(),
            worker_version_stamp: Some(stamp_1_1.clone()),
            deployment_options: Some(dep_opts_b.clone()),
            ..Default::default()
        })
        .await
        .unwrap();

    let events = history_of(&mut client, "wf-wv-unversioned", &run).await;
    let wft_started: Vec<&WorkflowTaskStartedEventAttributes> = events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(wft_started.len(), 3, "failed attempt + 2 completed WFTs");
    assert_eq!(wft_started[0].worker_version, Some(stamp_1_0.clone()));
    assert_eq!(wft_started[1].worker_version, Some(stamp_1_0.clone()));
    assert_eq!(wft_started[2].worker_version, Some(stamp_1_1.clone()));

    let wft_failed: Vec<&WorkflowTaskFailedEventAttributes> = events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(wft_failed.len(), 1);
    assert_eq!(wft_failed[0].binary_checksum, "");

    let wft_completed: Vec<&WorkflowTaskCompletedEventAttributes> = events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(wft_completed.len(), 2);
    assert_eq!(wft_completed[0].binary_checksum, "");
    assert_eq!(wft_completed[0].worker_version, Some(stamp_1_0.clone()));
    assert_eq!(wft_completed[0].worker_deployment_name, "dep-a");
    assert_eq!(wft_completed[1].binary_checksum, "");
    assert_eq!(wft_completed[1].worker_version, Some(stamp_1_1.clone()));
    assert_eq!(wft_completed[1].worker_deployment_name, "dep-b");

    // Map scheduled_event_id -> activity_id so we can inspect each ActivityTaskStarted.
    let mut act_id_by_sched: HashMap<i64, String> = HashMap::new();
    for ev in &events {
        if let Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(ref a)) =
            ev.attributes
        {
            act_id_by_sched.insert(ev.event_id, a.activity_id.clone());
        }
    }
    let mut act_started_versions: HashMap<String, Option<WorkerVersionStamp>> = HashMap::new();
    for ev in &events {
        if let Some(history_event::Attributes::ActivityTaskStartedEventAttributes(ref a)) =
            ev.attributes
        {
            let aid = act_id_by_sched.get(&a.scheduled_event_id).unwrap().clone();
            act_started_versions.insert(aid, a.worker_version.clone());
        }
    }
    assert_eq!(act_started_versions.get("act-ok"), Some(&Some(stamp_1_0.clone())));
    assert_eq!(act_started_versions.get("act-fail"), Some(&Some(stamp_1_0.clone())));
    assert_eq!(
        act_started_versions.get("act-to"),
        Some(&None),
        "timed-out unversioned activity must not invent a WorkerVersionStamp"
    );

    let mut desc_info = describe(&mut client, "wf-wv-unversioned", &run)
        .await
        .workflow_execution_info
        .unwrap();
    assert_eq!(
        desc_info.most_recent_worker_version_stamp,
        Some(stamp_1_1.clone())
    );
    assert_eq!(desc_info.worker_deployment_name, "dep-b");
    let sa_fields = &mut desc_info.search_attributes.as_mut().unwrap().indexed_fields;
    assert!(
        !sa_fields.contains_key("BinaryChecksums"),
        "BinaryChecksums must stay absent when binary_checksum was empty"
    );
    let build_ids = sa_fields.remove("BuildIds").expect("BuildIds");
    assert_eq!(
        String::from_utf8(build_ids.data).unwrap(),
        r#"["unversioned","unversioned:1.0","unversioned:1.1"]"#
    );
    let pts = desc_info.auto_reset_points.unwrap().points;
    assert_eq!(pts.len(), 2);
    assert_eq!((pts[0].build_id.as_str(), pts[0].binary_checksum.as_str()), ("1.0", ""));
    assert_eq!((pts[1].build_id.as_str(), pts[1].binary_checksum.as_str()), ("1.1", ""));

    // ListWorkflowExecutions matches `BuildIds = 'unversioned:1.1'` and carries the stamp + deployment.
    let listed: ListWorkflowExecutionsResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: NS.to_string(),
                page_size: 10,
                query: "BuildIds = 'unversioned:1.1'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(listed.executions.len(), 1);
    assert_eq!(
        listed.executions[0].most_recent_worker_version_stamp,
        Some(stamp_1_1.clone())
    );
    assert_eq!(listed.executions[0].worker_deployment_name, "dep-b");

    // 6. Legacy caller sending explicit `binary_checksum` (Java `BinaryChecksumSetWhenTaskCompletedTest`):
    //    `binary_checksum` is preserved on `WorkflowTaskCompleted`, `auto_reset_points`, and `BinaryChecksums`.
    let legacy_start = client
        .start_workflow(start_req("wf-legacy-cs", "q-legacy-cs"))
        .await
        .unwrap();
    let legacy_wft = poll_wft(&mut client, "q-legacy-cs").await;
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: legacy_wft.task_token,
            commands: vec![complete_cmd("\"legacy\"")],
            identity: "java-worker".to_string(),
            binary_checksum: "legacy-java-cs".to_string(),
            worker_version_stamp: None,
            ..Default::default()
        })
        .await
        .unwrap();
    let legacy_events = history_of(&mut client, "wf-legacy-cs", &legacy_start.run_id).await;
    let legacy_wtc = legacy_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(ref a)) => Some(a),
            _ => None,
        })
        .unwrap();
    assert_eq!(legacy_wtc.binary_checksum, "legacy-java-cs");
    assert_eq!(legacy_wtc.worker_version, None);
    let mut legacy_info = describe(&mut client, "wf-legacy-cs", &legacy_start.run_id)
        .await
        .workflow_execution_info
        .unwrap();
    let legacy_pts = legacy_info.auto_reset_points.unwrap().points;
    assert_eq!(legacy_pts.len(), 1);
    assert_eq!(legacy_pts[0].binary_checksum, "legacy-java-cs");
    assert_eq!(legacy_pts[0].build_id, "");
    let legacy_sa = &mut legacy_info.search_attributes.as_mut().unwrap().indexed_fields;
    assert_eq!(
        String::from_utf8(legacy_sa.remove("BuildIds").unwrap().data).unwrap(),
        r#"["unversioned"]"#
    );
    assert_eq!(
        String::from_utf8(legacy_sa.remove("BinaryChecksums").unwrap().data).unwrap(),
        r#"["legacy-java-cs"]"#
    );

    // 7. `.flux.meta` journal replay & compaction preserve `wft_workers`, `recorded_wft_failures`,
    //    and `activity_attempts` `worker_version` stamps.
    let (mut journal, replayed, runs) = replay_journal(&tdir.0);
    let root_id = runs.get(&run).unwrap().0;
    let check_replayed = |m: &WorkflowMeta| {
        let workers: Vec<_> = m.fidelity.wft_workers.values().cloned().collect();
        assert_eq!(workers.len(), 2);
        assert_eq!(workers[0].worker_version, Some(stamp_1_0.clone()));
        assert_eq!(workers[0].worker_deployment_name, "dep-a");
        assert_eq!(workers[1].worker_version, Some(stamp_1_1.clone()));
        assert_eq!(workers[1].worker_deployment_name, "dep-b");
        let rec_fail = &m.recorded_wft_failures.values().next().unwrap()[0];
        assert_eq!(rec_fail.worker_version, Some(stamp_1_0.clone()));
        let stamped_acts = m
            .activity_attempts
            .values()
            .filter(|a| a.worker_version == Some(stamp_1_0.clone()))
            .count();
        assert_eq!(stamped_acts, 2, "act-ok and act-fail keep worker_version on replay");
    };
    check_replayed(replayed.get(&root_id).unwrap());

    journal.pending_repl_bytes.clear();
    journal.compact_single_node_with_threshold(1, 0, &replayed);
    drop(journal);
    let (_j2, compacted, _) = replay_journal(&tdir.0);
    check_replayed(compacted.get(&root_id).unwrap());
}

// OpenTelemetry `_tracer-data` `Header` propagation across:
//   a) `StartChildWorkflowExecutionCommandAttributes.header` -> child `WorkflowExecutionStarted.header`
//   b) `SignalExternalWorkflowExecutionCommandAttributes.header` -> `SignalExternalWorkflowExecutionInitiated.header`
//      AND target `WorkflowExecutionSignaled.header` (both child workflows and cross-shard external workflows,
//      including > 256B CAS-backed command blobs)
//   c) `SignalWithStartWorkflowExecutionRequest.header` -> `WorkflowExecutionStarted.header` + `WorkflowExecutionSignaled.header`
//   d) `ExecuteMultiOperation` (`UpdateWithStart`) -> `WorkflowExecutionStarted.header`,
//      `PollWorkflowTaskQueueResponse.messages` `UpdateRequest.input.header`, and
//      `WorkflowExecutionUpdateAccepted.accepted_request.input.header`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn otel_header_propagates_across_child_external_signal_with_start_and_update_with_start() {
    use flux_proto::temporal::api::workflowservice::v1 as ws_v1;
    use ws_v1::execute_multi_operation_request::{operation::Operation, Operation as Op};

    // Spawn a 2-shard edge so cross-shard `PeerExternalSignal` wire encoding is exercised.
    let tdir_s0 = ScopedTestDir::new("parity_otel_s0");
    let tdir_s1 = ScopedTestDir::new("parity_otel_s1");
    let h0 = ShardEdgeHandle::spawn_pinned_shard(
        0,
        SimDriver::new(9827),
        tdir_s0.0.clone(),
        ShardConfig {
            shard_id: 0,
            ..ShardConfig::default()
        },
    )
    .unwrap();
    let h1 = ShardEdgeHandle::spawn_pinned_shard(
        1,
        SimDriver::new(9828),
        tdir_s1.0.clone(),
        ShardConfig {
            shard_id: 1,
            ..ShardConfig::default()
        },
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = TemporalWorkflowServiceServer::from_shards_with_addr(
        vec![h0, h1],
        format!("http://{addr}"),
    );
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let mut client = FluxTemporalClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let tracer_header = |traceparent: &str| -> Header {
        let mut fields = HashMap::new();
        let mut metadata = HashMap::new();
        metadata.insert("encoding".to_string(), b"json/plain".to_vec());
        fields.insert(
            "_tracer-data".to_string(),
            Payload {
                metadata,
                data: format!("{{\"traceparent\":\"{traceparent}\"}}").into_bytes(),
                ..Default::default()
            },
        );
        Header { fields }
    };

    // Pick `parent_wf_id` on shard 0 and `ext_wf_id` on shard 1 so `SignalExternalWorkflowExecution`
    // crosses shards!
    let parent_wf_id = (0..1000)
        .map(|i| format!("otel-parent-{i}"))
        .find(|id| (hash_ns_workflow_root(NS, id) as usize).is_multiple_of(2))
        .unwrap();
    let ext_wf_id = (0..1000)
        .map(|i| format!("otel-ext-target-{i}"))
        .find(|id| !(hash_ns_workflow_root(NS, id) as usize).is_multiple_of(2))
        .unwrap();
    let child_wf_id = "otel-child-target".to_string();

    // Start the external target workflow on shard 1 and park it on a timer.
    let ext_start = client
        .start_workflow(start_req(&ext_wf_id, "q-otel-ext"))
        .await
        .unwrap();
    let ext_wft1 = poll_wft(&mut client, "q-otel-ext").await;
    complete_wft(&mut client, ext_wft1.task_token, vec![timer_cmd("hold-ext", 600_000)]).await;

    // Start the parent workflow on shard 0 with an initial `_tracer-data` header, spawn the child
    // workflow with `hdr_start_child`, wait for `ChildWorkflowExecutionStarted`, then signal BOTH
    // the child (`child_workflow_only = true`) and the cross-shard external workflow
    // (`child_workflow_only = false`, > 300B header+payload exercising CAS!).
    let hdr_start_parent = tracer_header("00-11111111111111111111111111111111-0000000000000001-01");
    let hdr_start_child = tracer_header("00-11111111111111111111111111111111-0000000000000002-01");
    let hdr_sig_child = tracer_header("00-11111111111111111111111111111111-0000000000000003-01");
    let hdr_sig_ext = tracer_header(&format!(
        "00-11111111111111111111111111111111-0000000000000004-01-{}",
        "x".repeat(320)
    ));

    let mut p_req = start_req(&parent_wf_id, "q-otel-parent");
    p_req.header = Some(hdr_start_parent.clone());
    let parent_start = client.start_workflow(p_req).await.unwrap();

    let p_wft1 = poll_wft(&mut client, "q-otel-parent").await;
    complete_wft(
        &mut client,
        p_wft1.task_token,
        vec![child_cmd(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: child_wf_id.clone(),
            workflow_type: Some(WorkflowType {
                name: "ChildWf".to_string(),
            }),
            task_queue: tq("q-otel-child"),
            header: Some(hdr_start_child.clone()),
            ..Default::default()
        })],
    )
    .await;

    // Child starts and parks on a timer until signaled.
    let c_wft1 = poll_wft(&mut client, "q-otel-child").await;
    complete_wft(&mut client, c_wft1.task_token, vec![timer_cmd("hold-child", 600_000)]).await;

    // Parent receives `ChildWorkflowExecutionStarted` and emits both `SignalExternalWorkflowExecution` commands.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let p_wft2 = loop {
        let task = poll_wft(&mut client, "q-otel-parent").await;
        let saw_child_started = task
            .history
            .as_ref()
            .unwrap()
            .events
            .iter()
            .any(|e| e.event_type == EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED);
        if saw_child_started {
            break task;
        }
        complete_wft(&mut client, task.task_token, Vec::new()).await;
        assert!(
            tokio::time::Instant::now() < deadline,
            "parent never saw ChildWorkflowExecutionStarted"
        );
    };
    complete_wft(
        &mut client,
        p_wft2.task_token,
        vec![
            cmd(
                COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
                command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    SignalExternalWorkflowExecutionCommandAttributes {
                        namespace: String::new(), // intentionally empty to exercise parent_ns fill + CAS prewarm!
                        execution: Some(WorkflowExecution {
                            workflow_id: child_wf_id.clone(),
                            run_id: String::new(),
                        }),
                        signal_name: "unblock-child".to_string(),
                        input: json_payloads("\"go-child\""),
                        child_workflow_only: true,
                        header: Some(hdr_sig_child.clone()),
                        ..Default::default()
                    },
                ),
            ),
            cmd(
                COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
                command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    SignalExternalWorkflowExecutionCommandAttributes {
                        namespace: String::new(),
                        execution: Some(WorkflowExecution {
                            workflow_id: ext_wf_id.clone(),
                            run_id: ext_start.run_id.clone(),
                        }),
                        signal_name: "ping-external".to_string(),
                        input: json_payloads("\"go-ext\""),
                        child_workflow_only: false,
                        header: Some(hdr_sig_ext.clone()),
                        ..Default::default()
                    },
                ),
            ),
        ],
    )
    .await;

    // Child receives `unblock-child` WITH `hdr_sig_child` and completes.
    let c_wft2 = poll_wft(&mut client, "q-otel-child").await;
    complete_wft(&mut client, c_wft2.task_token, vec![complete_cmd("\"child-ok\"")]).await;

    // Cross-shard external workflow receives `ping-external` WITH `hdr_sig_ext` and completes.
    let ext_wft2 = poll_wft(&mut client, "q-otel-ext").await;
    complete_wft(&mut client, ext_wft2.task_token, vec![complete_cmd("\"ext-ok\"")]).await;

    // Verify parent initiated events + child & external signaled/started headers!
    let parent_events = history_of(&mut client, &parent_wf_id, &parent_start.run_id).await;
    assert_eq!(started_attrs(&parent_events).header, Some(hdr_start_parent));
    let child_init_hdr = parent_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                ref a,
            )) => Some(a.header.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(child_init_hdr, Some(hdr_start_child.clone()));
    let sig_init_hdrs: Vec<(String, Option<Header>)> = parent_events
        .iter()
        .filter_map(|e| match e.attributes {
            Some(
                history_event::Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                    ref a,
                ),
            ) => Some((a.signal_name.clone(), a.header.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        sig_init_hdrs,
        vec![
            ("unblock-child".to_string(), Some(hdr_sig_child.clone())),
            ("ping-external".to_string(), Some(hdr_sig_ext.clone())),
        ]
    );

    let child_events = history_of(&mut client, &child_wf_id, "").await;
    assert_eq!(started_attrs(&child_events).header, Some(hdr_start_child));
    let child_sig = child_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref a)) => {
                Some(a.clone())
            }
            _ => None,
        })
        .expect("child WorkflowExecutionSignaled");
    assert_eq!(child_sig.signal_name, "unblock-child");
    assert_eq!(child_sig.header, Some(hdr_sig_child));
    assert_eq!(
        child_sig.external_workflow_execution,
        Some(WorkflowExecution {
            workflow_id: parent_wf_id.clone(),
            run_id: parent_start.run_id.clone(),
        })
    );

    let ext_events = history_of(&mut client, &ext_wf_id, &ext_start.run_id).await;
    let ext_sig = ext_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref a)) => {
                Some(a.clone())
            }
            _ => None,
        })
        .expect("external WorkflowExecutionSignaled");
    assert_eq!(ext_sig.signal_name, "ping-external");
    assert_eq!(ext_sig.header, Some(hdr_sig_ext));
    assert_eq!(
        ext_sig.external_workflow_execution,
        Some(WorkflowExecution {
            workflow_id: parent_wf_id,
            run_id: parent_start.run_id,
        })
    );

    // c) `SignalWithStartWorkflowExecution`: propagates `header` onto BOTH `WorkflowExecutionStarted`
    //    and `WorkflowExecutionSignaled`.
    let hdr_sws = tracer_header("00-22222222222222222222222222222222-0000000000000005-01");
    let sws_resp: SignalWithStartWorkflowExecutionResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution",
            SignalWithStartWorkflowExecutionRequest {
                namespace: NS.to_string(),
                workflow_id: "otel-sws-wf".to_string(),
                workflow_type: Some(WorkflowType {
                    name: "SwsWf".to_string(),
                }),
                task_queue: tq("q-otel-sws"),
                signal_name: "start-signal".to_string(),
                signal_input: json_payloads("\"sws\""),
                request_id: "req-otel-sws".to_string(),
                header: Some(hdr_sws.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let sws_events = history_of(&mut client, "otel-sws-wf", &sws_resp.run_id).await;
    assert_eq!(started_attrs(&sws_events).header, Some(hdr_sws.clone()));
    let sws_sig = sws_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(ref a)) => {
                Some(a.clone())
            }
            _ => None,
        })
        .expect("SignalWithStart WorkflowExecutionSignaled");
    assert_eq!(sws_sig.header, Some(hdr_sws));

    // d) `ExecuteMultiOperation` (`UpdateWithStart`): preserves `start_req.header` on
    //    `WorkflowExecutionStarted` AND `UpdateRequest.input.header` in both the delivered
    //    `ProtocolMessage` and `WorkflowExecutionUpdateAccepted`.
    let hdr_uws_start = tracer_header("00-33333333333333333333333333333333-0000000000000006-01");
    let hdr_uws_upd = tracer_header("00-33333333333333333333333333333333-0000000000000007-01");
    let mut uws_start_req = start_req("otel-uws-wf", "q-otel-uws");
    uws_start_req.workflow_id_conflict_policy = 1; // FAIL
    uws_start_req.header = Some(hdr_uws_start.clone());
    let uws_upd_req = UpdateWorkflowExecutionRequest {
        namespace: NS.to_string(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "otel-uws-wf".to_string(),
            run_id: String::new(),
        }),
        wait_policy: Some(UpdateWaitPolicy {
            lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED,
        }),
        request: Some(UpdateRequest {
            meta: Some(UpdateMeta {
                update_id: "upd-otel-1".to_string(),
                identity: "otel-client".to_string(),
            }),
            input: Some(UpdateInput {
                header: Some(hdr_uws_upd.clone()),
                name: "my-update".to_string(),
                args: json_payloads("\"arg\""),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let multi_resp: ws_v1::ExecuteMultiOperationResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation",
            ws_v1::ExecuteMultiOperationRequest {
                namespace: NS.to_string(),
                operations: vec![
                    Op {
                        operation: Some(Operation::StartWorkflow(uws_start_req)),
                    },
                    Op {
                        operation: Some(Operation::UpdateWorkflow(uws_upd_req)),
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let Some(ws_v1::execute_multi_operation_response::response::Response::StartWorkflow(
        ref started_op,
    )) = multi_resp.responses[0].response
    else {
        panic!("expected StartWorkflow response");
    };
    let uws_run_id = started_op.run_id.clone();

    let uws_wft = poll_wft(&mut client, "q-otel-uws").await;
    assert_eq!(uws_wft.messages.len(), 1);
    let delivered_upd_msg = &uws_wft.messages[0];
    let decoded_upd_req =
        UpdateRequest::decode(delivered_upd_msg.body.as_ref().unwrap().value.as_slice()).unwrap();
    assert_eq!(
        decoded_upd_req.input.as_ref().unwrap().header,
        Some(hdr_uws_upd.clone())
    );
    let Some(ProtocolSequencingId::EventId(seq_eid)) = delivered_upd_msg.sequencing_id else {
        panic!("expected EventId sequencing_id");
    };
    let accept_msg_id = "upd-otel-1/accept".to_string();
    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: uws_wft.task_token,
            identity: "worker-1".to_string(),
            commands: vec![
                cmd(
                    COMMAND_TYPE_PROTOCOL_MESSAGE,
                    command::Attributes::ProtocolMessageCommandAttributes(
                        ProtocolMessageCommandAttributes {
                            message_id: accept_msg_id.clone(),
                        },
                    ),
                ),
                complete_cmd("\"uws-done\""),
            ],
            messages: vec![ProtocolMessage {
                id: accept_msg_id,
                protocol_instance_id: "upd-otel-1".to_string(),
                sequencing_id: None,
                body: Some(ProtoAny {
                    type_url: TYPE_URL_UPDATE_ACCEPTANCE.to_string(),
                    value: UpdateAcceptance {
                        accepted_request_message_id: delivered_upd_msg.id.clone(),
                        accepted_request_sequencing_event_id: seq_eid,
                        accepted_request: Some(decoded_upd_req),
                    }
                    .encode_to_vec(),
                }),
            }],
            ..Default::default()
        })
        .await
        .unwrap();

    let uws_events = history_of(&mut client, "otel-uws-wf", &uws_run_id).await;
    assert_eq!(started_attrs(&uws_events).header, Some(hdr_uws_start));
    let accepted_hdr = uws_events
        .iter()
        .find_map(|e| match e.attributes {
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
                ref a,
            )) => a
                .accepted_request
                .as_ref()
                .and_then(|r| r.input.as_ref())
                .and_then(|i| i.header.clone()),
            _ => None,
        })
        .expect("WorkflowExecutionUpdateAccepted header");
    assert_eq!(accepted_hdr, hdr_uws_upd);
}

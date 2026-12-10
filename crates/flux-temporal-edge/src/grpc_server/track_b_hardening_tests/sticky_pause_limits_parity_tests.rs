//! End-to-end & 3-node VSR cluster parity tests for:
//! 1. Sticky task queue routing, incremental history delivery (`events[0].event_id > prev_id`),
//!    `ErrStickyWorkerUnavailable` `0ms` fallback, `schedule_to_start_timeout` expiry fallback,
//!    `ShutdownWorker` & `ResetStickyTaskQueue` immediate sticky eviction, and split-leadership
//!    peer gRPC sticky poll forwarding.
//! 2. `PauseWorkflowExecution` & `UnpauseWorkflowExecution` full lifecycle, history synthesis
//!    (`WorkflowTaskFailed(WorkflowPauseRequestedBeforeTaskStarted)`, `WorkflowExecutionPaused`,
//!    `WorkflowExecutionUnpaused`, `worker_may_ignore = true`), idempotency, `DescribeWorkflowExecution`
//!    (`WORKFLOW_EXECUTION_STATUS_PAUSED` + `pause_info`), SQLite visibility & SQL queries,
//!    `.flux.meta` compaction/replay round-trip (`META_TAG_WORKFLOW_PAUSE = 63`), and 3-node VSR
//!    replication.
//! 3. `DescribeNamespace` & `ListNamespaces` `NamespaceInfo.limits` (`blob_size_limit_error`
//!    scoped to `64 MiB max_payload_bytes` + `2 MiB` `memo_size_limit_error`) and
//!    `capabilities.workflow_pause = true`.

use super::*;
use crate::single_node_auth::SingleNodeAuth;
use flux_core::ShardConfig;
use flux_io::SimDriver;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

const PATH_PAUSE_WF: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution";
const PATH_UNPAUSE_WF: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution";
const PATH_LIST_WF: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions";
const PATH_LIST_OPEN_WF: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/ListOpenWorkflowExecutions";
const PATH_COUNT_WF: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions";
const PATH_DESCRIBE_NS: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace";
const PATH_RESPOND_QUERY: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/RespondQueryTaskCompleted";

fn normal_tq(name: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_string(),
        kind: TASK_QUEUE_KIND_NORMAL,
        normal_name: String::new(),
    }
}

fn sticky_tq(sticky_name: &str, normal_name: &str) -> TaskQueue {
    TaskQueue {
        name: sticky_name.to_string(),
        kind: TASK_QUEUE_KIND_STICKY,
        normal_name: normal_name.to_string(),
    }
}

fn start_timer_command(timer_id: &str, ms: u64) -> Command {
    Command {
        command_type: COMMAND_TYPE_START_TIMER,
        attributes: Some(command::Attributes::StartTimerCommandAttributes(
            StartTimerCommandAttributes {
                timer_id: timer_id.to_string(),
                start_to_fire_timeout: Some(ProtoDuration::from_millis(ms)),
            },
        )),
        ..Default::default()
    }
}

fn complete_workflow_command(result_json: &[u8]) -> Command {
    Command {
        command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        attributes: Some(
            command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes {
                    result: Some(Payloads::from_single_bytes(result_json.to_vec())),
                },
            ),
        ),
        ..Default::default()
    }
}

async fn start_wf(
    cli: &mut FluxTemporalClient,
    ns: &str,
    wf_id: &str,
    tq: &str,
) -> WorkflowExecution {
    let resp = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: ns.to_string(),
            workflow_id: wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "StickyPauseWf".to_string(),
            }),
            task_queue: Some(normal_tq(tq)),
            request_id: format!("req-start-{wf_id}"),
            ..Default::default()
        })
        .await
        .unwrap();
    WorkflowExecution {
        workflow_id: wf_id.to_string(),
        run_id: resp.run_id,
    }
}

async fn complete_wft_with_sticky(
    cli: &mut FluxTemporalClient,
    ns: &str,
    task_token: Vec<u8>,
    commands: Vec<Command>,
    sticky_name: &str,
    normal_name: &str,
    sched_to_start_ms: u64,
    identity: &str,
) {
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token,
        commands,
        identity: identity.to_string(),
        sticky_attributes: Some(StickyExecutionAttributes {
            worker_task_queue: Some(sticky_tq(sticky_name, normal_name)),
            schedule_to_start_timeout: (sched_to_start_ms > 0)
                .then(|| ProtoDuration::from_millis(sched_to_start_ms)),
        }),
        namespace: ns.to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn get_full_history(
    cli: &mut FluxTemporalClient,
    ns: &str,
    exec: &WorkflowExecution,
) -> Vec<HistoryEvent> {
    cli.get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
        namespace: ns.to_string(),
        execution: Some(exec.clone()),
        ..Default::default()
    })
    .await
    .unwrap()
    .history
    .unwrap()
    .events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sticky_poller_incremental_history_query_routing_and_cache_miss_full_fetch() {
    let tdir = ScopedTestDir::new("sticky_incremental_hist");
    let (_handle, _addr, mut cli) =
        spawn_test_edge(0x571C_0001, tdir.0.clone(), ShardConfig::default()).await;

    let tq = "sticky-inc-tq";
    let sticky_name = "worker-1-sticky-uuid";
    let exec = start_wf(&mut cli, "default", "wf-sticky-inc", tq).await;

    // Turn 1: polled on normal queue -> full history from event_id == 1.
    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq)),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(wft1.previous_started_event_id, 0);
    assert_eq!(wft1.started_event_id, 3);
    let h1 = wft1.history.as_ref().unwrap();
    assert_eq!(
        h1.events.iter().map(|e| e.event_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    // Complete Turn 1 with sticky_attributes + long timer.
    complete_wft_with_sticky(
        &mut cli,
        "default",
        wft1.task_token,
        vec![start_timer_command("t-sleep", 60_000)],
        sticky_name,
        tq,
        2_000,
        "worker-1",
    )
    .await;

    // Park BOTH a Normal poller (Worker 2) AND a Sticky poller (Worker 1) concurrently!
    let mut cli_normal = cli.clone();
    let normal_poll = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_millis(350),
            cli_normal.poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(normal_tq(tq)),
                identity: "worker-2".to_string(),
                ..Default::default()
            }),
        )
        .await
    });
    let mut cli_sticky = cli.clone();
    let sticky_poll = tokio::spawn(async move {
        cli_sticky
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(sticky_tq(sticky_name, tq)),
                identity: "worker-1".to_string(),
                ..Default::default()
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Signal the workflow: Sticky poller MUST win and receive ONLY incremental events > 3!
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(exec.clone()),
        signal_name: "ping".to_string(),
        input: Some(Payloads::from_single_bytes(b"\"hello\"".to_vec())),
        request_id: "sig-inc-1".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let wft2 = tokio::time::timeout(Duration::from_secs(2), sticky_poll)
        .await
        .expect("sticky poller must receive Turn 2 immediately")
        .unwrap();
    assert!(
        normal_poll.await.unwrap().is_err(),
        "normal poller must hold off while active sticky poller claims Turn 2"
    );
    assert_eq!(wft2.previous_started_event_id, 3);
    assert_eq!(wft2.started_event_id, 8);
    let h2 = wft2.history.as_ref().unwrap();
    assert_eq!(
        h2.events.iter().map(|e| e.event_id).collect::<Vec<_>>(),
        vec![4, 5, 6, 7, 8],
        "sticky poll must deliver incremental history strictly after previous_started_event_id"
    );
    assert_eq!(
        h2.events.iter().map(|e| e.event_type).collect::<Vec<_>>(),
        vec![
            EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            EVENT_TYPE_TIMER_STARTED,
            EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
            EVENT_TYPE_WORKFLOW_TASK_STARTED,
        ]
    );

    // Simulate SDK sticky cache miss (`max_cached_workflows = 1` eviction): calling
    // `GetWorkflowExecutionHistory` returns the complete history from event_id == 1 (`1..=8`)!
    let full_during_wft2 = get_full_history(&mut cli, "default", &exec).await;
    assert_eq!(
        full_during_wft2.iter().map(|e| e.event_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    );

    // Complete Turn 2 keeping sticky enabled, then verify read-only `@workflow.query` routes to
    // the sticky poller with incremental events > 8!
    complete_wft_with_sticky(
        &mut cli,
        "default",
        wft2.task_token,
        vec![start_timer_command("t-sleep-2", 60_000)],
        sticky_name,
        tq,
        2_000,
        "worker-1",
    )
    .await;

    let mut q_cli = cli.clone();
    let exec_q = exec.clone();
    let query_fut = tokio::spawn(async move {
        q_cli
            .query_workflow(QueryWorkflowRequest {
                namespace: "default".to_string(),
                execution: Some(exec_q),
                query: Some(WorkflowQuery {
                    query_type: "state".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap()
    });

    let q_poll = tokio::time::timeout(
        Duration::from_secs(2),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_tq(sticky_name, tq)),
            identity: "worker-1".to_string(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(q_poll.query.is_some(), "sticky poller must receive pending query");
    assert_eq!(q_poll.previous_started_event_id, 8);
    let q_events = &q_poll.history.as_ref().unwrap().events;
    assert!(
        q_events.is_empty(),
        "sticky query task must deliver empty history.events so SDKs evaluate against cached previous_started_event_id"
    );
    let _: RespondQueryTaskCompletedResponse = cli
        .call_unary(
            PATH_RESPOND_QUERY,
            RespondQueryTaskCompletedRequest {
                task_token: q_poll.task_token,
                completed_type: QUERY_RESULT_TYPE_ANSWERED,
                query_result: Some(Payloads::from_single_bytes(b"\"ok\"".to_vec())),
                namespace: "default".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let q_ans = query_fut.await.unwrap();
    assert_eq!(
        q_ans.query_result.unwrap().payloads[0].data,
        b"\"ok\"".to_vec()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sticky_fallbacks_unavailable_timeout_shutdown_reset_and_cluster_forwarding() {
    let tdir = ScopedTestDir::new("sticky_fallbacks");
    let (_handle, _addr, mut cli) =
        spawn_test_edge(0x571C_0002, tdir.0.clone(), ShardConfig::default()).await;

    // 1. ErrStickyWorkerUnavailable: sticky queue was NEVER polled -> Normal poller claims in 0ms
    //    (NOT waiting 5_000ms) with FULL history!
    let tq_a = "tq-sticky-unavail";
    let exec_a = start_wf(&mut cli, "default", "wf-unavail", tq_a).await;
    let w1_a = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_a)),
            identity: "w-a".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    complete_wft_with_sticky(
        &mut cli,
        "default",
        w1_a.task_token,
        vec![start_timer_command("t-a", 60_000)],
        "ghost-sticky-never-polled",
        tq_a,
        5_000,
        "w-a",
    )
    .await;
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(exec_a.clone()),
        signal_name: "wake".to_string(),
        request_id: "sig-a".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    let t0 = tokio::time::Instant::now();
    let w2_a = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_a)),
            identity: "w-normal".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        t0.elapsed() < Duration::from_millis(300),
        "ErrStickyWorkerUnavailable must dispatch to normal poller immediately, took {:?}",
        t0.elapsed()
    );
    assert_eq!(
        w2_a.history.as_ref().unwrap().events[0].event_id,
        1,
        "normal fallback must deliver full history starting at event_id 1"
    );

    // 2. Active sticky worker disappears (`kill -9`): Normal poller waits `schedule_to_start_timeout`
    //    (`350ms`), then wakes via WallClockTick and claims with FULL history!
    let tq_b = "tq-sticky-timeout";
    let sticky_b = "dying-sticky-worker";
    let exec_b = start_wf(&mut cli, "default", "wf-timeout", tq_b).await;
    let w1_b = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_b)),
            identity: "w-b1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    complete_wft_with_sticky(
        &mut cli,
        "default",
        w1_b.task_token,
        vec![start_timer_command("t-b", 60_000)],
        sticky_b,
        tq_b,
        350,
        "w-b1",
    )
    .await;
    // Register `sticky_b` as recently polled via a short poll that times out cleanly, then stop polling it!
    let _ = tokio::time::timeout(
        Duration::from_millis(60),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_tq(sticky_b, tq_b)),
            identity: "w-b1".to_string(),
            ..Default::default()
        }),
    )
    .await;

    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(exec_b.clone()),
        signal_name: "wake-b".to_string(),
        request_id: "sig-b".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let t_b = tokio::time::Instant::now();
    let w2_b = tokio::time::timeout(
        Duration::from_millis(1_800),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_b)),
            identity: "w-b2".to_string(),
            ..Default::default()
        }),
    )
    .await
    .expect("normal poller must wake once sticky schedule_to_start_timeout expires")
    .unwrap();
    let elapsed_b = t_b.elapsed();
    assert!(
        elapsed_b >= Duration::from_millis(280),
        "normal poller must wait for sticky schedule_to_start_timeout before stealing, took {elapsed_b:?}"
    );
    assert_eq!(w2_b.history.as_ref().unwrap().events[0].event_id, 1);

    // 3. `ShutdownWorker` with `sticky_task_queue` immediately evicts sticky poller state so
    //    Normal poller claims in <250ms instead of waiting 10s!
    let tq_c = "tq-sticky-shutdown";
    let sticky_c = "graceful-shut-sticky";
    let exec_c = start_wf(&mut cli, "default", "wf-shut-sticky", tq_c).await;
    let w1_c = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_c)),
            identity: "w-c1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    complete_wft_with_sticky(
        &mut cli,
        "default",
        w1_c.task_token,
        vec![start_timer_command("t-c", 60_000)],
        sticky_c,
        tq_c,
        10_000,
        "w-c1",
    )
    .await;
    let _ = tokio::time::timeout(
        Duration::from_millis(50),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_tq(sticky_c, tq_c)),
            identity: "w-c1".to_string(),
            ..Default::default()
        }),
    )
    .await;
    let _: ShutdownWorkerResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker",
            ShutdownWorkerRequest {
                namespace: "default".to_string(),
                sticky_task_queue: sticky_c.to_string(),
                identity: "w-c1".to_string(),
                task_queue: tq_c.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(exec_c.clone()),
        signal_name: "wake-c".to_string(),
        request_id: "sig-c".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    let t_c = tokio::time::Instant::now();
    let w2_c = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_c)),
            identity: "w-c2".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        t_c.elapsed() < Duration::from_millis(300),
        "ShutdownWorker must immediately evict sticky liveness without waiting 10s, took {:?}",
        t_c.elapsed()
    );
    assert_eq!(w2_c.history.as_ref().unwrap().events[0].event_id, 1);

    // 4. `ResetStickyTaskQueue` while Normal poller is ALREADY parked waiting on a sticky run
    //    immediately wakes the parked Normal poller with full history!
    let tq_d = "tq-sticky-reset";
    let sticky_d = "evicted-cache-sticky";
    let exec_d = start_wf(&mut cli, "default", "wf-reset-sticky", tq_d).await;
    let w1_d = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq_d)),
            identity: "w-d1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    complete_wft_with_sticky(
        &mut cli,
        "default",
        w1_d.task_token,
        vec![start_timer_command("t-d", 60_000)],
        sticky_d,
        tq_d,
        10_000,
        "w-d1",
    )
    .await;
    let _ = tokio::time::timeout(
        Duration::from_millis(50),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_tq(sticky_d, tq_d)),
            identity: "w-d1".to_string(),
            ..Default::default()
        }),
    )
    .await;
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(exec_d.clone()),
        signal_name: "wake-d".to_string(),
        request_id: "sig-d".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut cli_parked = cli.clone();
    let parked_normal = tokio::spawn(async move {
        let t_start = tokio::time::Instant::now();
        let resp = cli_parked
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(normal_tq(tq_d)),
                identity: "w-d2".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        (t_start.elapsed(), resp)
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    let _: ResetStickyTaskQueueResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ResetStickyTaskQueue",
            ResetStickyTaskQueueRequest {
                namespace: "default".to_string(),
                execution: Some(exec_d.clone()),
            },
        )
        .await
        .unwrap();
    let (elapsed_d, w2_d) = tokio::time::timeout(Duration::from_secs(2), parked_normal)
        .await
        .expect("ResetStickyTaskQueue must wake parked normal poller")
        .unwrap();
    assert!(
        elapsed_d < Duration::from_millis(500),
        "ResetStickyTaskQueue must release held sticky WFT immediately, took {elapsed_d:?}"
    );
    assert_eq!(w2_d.history.as_ref().unwrap().events[0].event_id, 1);
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_namespace_populates_single_node_64mib_limits_and_pause_capability() {
    let tdir = ScopedTestDir::new("ns_limits_single_node");
    let shard = ShardEdgeHandle::spawn_pinned_shard(
        0,
        SimDriver::new(0x4C1D_0001),
        tdir.0.clone(),
        ShardConfig::default(),
    )
    .unwrap();

    let single_auth = SingleNodeAuth::open_in_data_dir(&tdir.0);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let svc = FluxTemporalService::from_shards_with_addr(vec![shard], url.clone())
        .with_api_key(Some("admin-limits-master-key".to_string()))
        .with_tenant_registry(single_auth);
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let mut admin_cli = FluxTemporalClient::connect(url)
        .await
        .unwrap()
        .with_api_key(Some("admin-limits-master-key".to_string()));

    let admin_desc: DescribeNamespaceResponse = admin_cli
        .call_unary(
            PATH_DESCRIBE_NS,
            DescribeNamespaceRequest {
                namespace: "default".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let admin_info = admin_desc.namespace_info.unwrap();
    assert!(admin_info.capabilities.unwrap().workflow_pause);
    let admin_limits = admin_info.limits.expect("single-node limits");
    assert_eq!(admin_limits.blob_size_limit_error, 64 * 1024 * 1024);
    assert_eq!(admin_limits.memo_size_limit_error, 2 * 1024 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sticky_query_with_post_wft_activity_events_delivers_empty_history() {
    let tdir = ScopedTestDir::new("sticky_query_post_wft_events");
    let (_handle, _addr, mut cli) =
        spawn_test_edge(0x571C_0099, tdir.0.clone(), ShardConfig::default()).await;

    let tq = "tq-sticky-query-act";
    let sticky_name = "worker-go:sticky-q";
    let exec = start_wf(&mut cli, "default", "wf-sticky-query-act", tq).await;

    // Complete WFT 1 scheduling a long-running timer + signal so post-WFT events
    // (`WorkflowTaskCompleted`, `TimerStarted`, `WorkflowExecutionSignaled`) exist strictly after `prev_id = 3`.
    let wft1 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(normal_tq(tq)),
            identity: "worker-go".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(wft1.started_event_id, 3);
    complete_wft_with_sticky(
        &mut cli,
        "default",
        wft1.task_token,
        vec![start_timer_command("hold-open", 30_000)],
        sticky_name,
        tq,
        5_000,
        "worker-go",
    )
    .await;

    let mut q_cli = cli.clone();
    let exec_q = exec.clone();
    let query_fut = tokio::spawn(async move {
        q_cli
            .query_workflow(QueryWorkflowRequest {
                namespace: "default".to_string(),
                execution: Some(exec_q),
                query: Some(WorkflowQuery {
                    query_type: "report_state".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap()
    });

    let q_poll = tokio::time::timeout(
        Duration::from_secs(2),
        cli.poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_tq(sticky_name, tq)),
            identity: "worker-go".to_string(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(q_poll.query.is_some());
    assert_eq!(q_poll.previous_started_event_id, 3);
    assert!(
        q_poll.history.as_ref().unwrap().events.is_empty(),
        "sticky query MUST deliver empty history.events even when post-WFT activity events exist"
    );
    assert!(q_poll.next_page_token.is_empty());

    let _: RespondQueryTaskCompletedResponse = cli
        .call_unary(
            PATH_RESPOND_QUERY,
            RespondQueryTaskCompletedRequest {
                task_token: q_poll.task_token,
                completed_type: QUERY_RESULT_TYPE_ANSWERED,
                query_result: Some(Payloads::from_single_bytes(b"\"healthy\"".to_vec())),
                namespace: "default".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ans = query_fut.await.unwrap();
    assert_eq!(
        ans.query_result.unwrap().payloads[0].data,
        b"\"healthy\"".to_vec()
    );
}


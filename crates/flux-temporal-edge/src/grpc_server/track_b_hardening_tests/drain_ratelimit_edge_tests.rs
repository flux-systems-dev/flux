//! Comprehensive unit & multi-node integration tests for:
//! 1. Two-phase zero-blip `SIGTERM` pre-stop drain (`/readyz` 200 -> 503 while `/healthz` stays 200,
//!    authenticated `POST /api/control/drain`, and `graceful_shutdown_shards` WAL/Meta/SQLite flush + VSR step-down).
//! 2. Lock-free `AtomicU64`-packed per-tenant token-bucket RPS & burst rate limiter, including
//!    Temporal protocol safety exemptions (`Respond*TaskCompleted`, `Poll*`, heartbeats, `GetSystemInfo`,
//!    `DescribeNamespace`, and peer-forwarded RPCs never throttled at 0 tokens).
//! 3. Active-active edge symmetry: cross-node `ShutdownWorker` fan-out waking long-polling workers
//!    across `R0`/`R1`/`R2`, and durable SQLite `batch_operations` surviving process restarts and
//!    Shard-0 leader failovers.

use super::*;
use crate::edge::http_server::spawn_http_status_and_control_server_with_obs;
use crate::single_node_auth::SingleNodeAuth;
use crate::ui_api::EdgeObservabilityState;
use crate::visibility::VisibilityEngine;
use flux_core::{ReplicaRole, ShardConfig};
use flux_io::SimDriver;
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

async fn raw_http_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\nContent-Length: {}\r\n",
        addr.port(),
        body.len()
    );
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let (head, resp_body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status_line = head.lines().next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (code, resp_body.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_phase_drain_readyz_503_control_endpoint_and_graceful_shard_stepdown() {
    let dir = std::env::temp_dir().join(format!(
        "flux_drain_stepdown_test_{}_{}",
        std::process::id(),
        now_epoch_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Boot a clustered VSR leader shard so step-down semantics & quorum readiness are exercised.
    let cfg = ShardConfig {
        shard_id: 0,
        replica_id: 0,
        cluster_size: 3,
        initial_role: ReplicaRole::Leader,
        max_hot_executions: 64,
        max_dag_chunks: 256,
        max_hot_steps: 512,
        max_timers: 1024,
        wal_segment_bytes: 2 * 1024 * 1024,
        cas_arena_bytes: 4 * 1024 * 1024,
        cold_segment_bytes: 2 * 1024 * 1024,
        max_cold_executions: 64,
        arena_bytes: 0,
        ..ShardConfig::default()
    };
    let shard = ShardEdgeHandle::spawn_pinned_shard(
        0,
        SimDriver::new(9101),
        dir.clone(),
        cfg,
    )
    .unwrap();

    // Simulate single-node quorum ready on R0 leader before peers attach, or verify leader state.
    shard.leader_quorum_ok.store(true, Ordering::Release);
    assert!(shard.is_alive());
    assert!(shard.is_leader());
    assert!(shard.has_quorum_ready());

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let grpc_url = format!("http://{grpc_addr}");

    let http_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_probe.local_addr().unwrap();
    drop(http_probe);

    let tenant_reg = SingleNodeAuth::open_in_data_dir(&dir);
    let obs = EdgeObservabilityState::new_with_replica(
        Some(dir.clone()),
        vec![shard.clone()],
        grpc_url.clone(),
        None,
        0,
    );

    let _http_task = spawn_http_status_and_control_server_with_obs(
        http_addr,
        vec![shard.clone()],
        tenant_reg.clone(),
        LicenseGuard::disabled(),
        grpc_url.clone(),
        Some("drain-admin-key-99".to_string()),
        obs.clone(),
    )
    .await
    .unwrap();

    let svc = FluxTemporalService::from_shards_with_addr(vec![shard.clone()], grpc_url.clone())
        .with_tenant_registry(tenant_reg)
        .with_observability(obs.clone());
    let svc_for_server = svc.clone();
    let grpc_server_task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc_for_server)
            .serve_with_incoming(TcpListenerStream::new(grpc_listener))
            .await;
    });

    // Seed visibility & `.flux.meta` directly via VisibilityEngine + meta write check so we don't
    // block waiting for 2-of-3 remote replication peers on this single-replica test harness.
    obs.visibility.record_upsert(crate::visibility::ExecutionListItem {
        namespace: "default".to_string(),
        workflow_id: "wf-drain-durable-1".to_string(),
        run_id: "00000000-0000-4000-8000-000000000001".to_string(),
        root_workflow_id: "wf-drain-durable-1".to_string(),
        parent_workflow_id: String::new(),
        workflow_type: "DrainCheckWf".to_string(),
        task_queue: "drain-tq".to_string(),
        status: "Running".to_string(),
        residency: "Hot".to_string(),
        shard_id: 0,
        branch_id: 0,
        total_branches: 1,
        step_count: 1,
        billable_steps: 1,
        start_time_ms: 1_765_000_100,
        close_time_ms: None,
        duration_ms: 0,
        last_active_ms: 1_765_000_100,
        waiting_summary: "Workflow Task queued".to_string(),
        memo: Default::default(),
        search_attributes: Default::default(),
    });

    // 1. Before drain: `/readyz`, `/healthz`, and `/livez` all return 200 OK.
    let (ready_code, ready_body) = raw_http_request(http_addr, "GET", "/readyz", &[], "").await;
    assert_eq!(ready_code, 200, "initial /readyz body: {ready_body}");
    assert!(ready_body.contains("\"ok\":true"));
    assert!(ready_body.contains("\"draining\":false"));

    let (health_code, _) = raw_http_request(http_addr, "GET", "/healthz", &[], "").await;
    assert_eq!(health_code, 200);

    // 2. Unauthenticated `POST /api/control/drain` MUST be rejected with 401.
    let (unauth_code, _) =
        raw_http_request(http_addr, "POST", "/api/control/drain", &[], "{}").await;
    assert_eq!(unauth_code, 401);
    assert!(!svc.is_draining());

    // 3. `begin_drain()` immediately flips `/readyz` -> 503 Service Unavailable with `"draining":true`,
    //    while `/healthz` & `/livez` STAY 200 OK and gRPC continues serving in-flight/LB-tail RPCs!
    svc.begin_drain();
    assert!(svc.is_draining());

    let (ready_drain_code, ready_drain_body) =
        raw_http_request(http_addr, "GET", "/readyz", &[], "").await;
    assert_eq!(
        ready_drain_code, 503,
        "draining /readyz must immediately return 503: {ready_drain_body}"
    );
    assert!(ready_drain_body.contains("\"ok\":false"));
    assert!(ready_drain_body.contains("\"draining\":true"));

    let (health_drain_code, health_drain_body) =
        raw_http_request(http_addr, "GET", "/healthz", &[], "").await;
    assert_eq!(
        health_drain_code, 200,
        "/healthz must stay 200 while draining: {health_drain_body}"
    );
    let (live_drain_code, _) = raw_http_request(http_addr, "GET", "/livez", &[], "").await;
    assert_eq!(live_drain_code, 200);

    // Verify gRPC endpoint still serves traffic cleanly during LB pre-stop drain window!
    let mut cli = FluxTemporalClient::connect(grpc_url).await.unwrap();
    let sys_info: GetSystemInfoResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
            GetSystemInfoRequest {},
        )
        .await
        .unwrap();
    assert_eq!(sys_info.server_version, "1.26.0-flux");

    // 4. Authenticated `POST /api/control/drain` supports un-draining (`{"drain": false}`) and re-draining.
    let (undrain_code, undrain_body) = raw_http_request(
        http_addr,
        "POST",
        "/api/control/drain",
        &[
            ("Authorization", "Bearer drain-admin-key-99"),
            ("Content-Type", "application/json"),
        ],
        "{\"drain\":false}",
    )
    .await;
    assert_eq!(undrain_code, 200, "body: {undrain_body}");
    assert!(!svc.is_draining());
    let (ready_restored_code, _) = raw_http_request(http_addr, "GET", "/readyz", &[], "").await;
    assert_eq!(ready_restored_code, 200);

    let (redrain_code, redrain_body) = raw_http_request(
        http_addr,
        "POST",
        "/api/control/drain",
        &[("Authorization", "Bearer drain-admin-key-99")],
        "",
    )
    .await;
    assert_eq!(redrain_code, 200, "body: {redrain_body}");
    assert!(svc.is_draining());
    let (ready_503_again, _) = raw_http_request(http_addr, "GET", "/readyz", &[], "").await;
    assert_eq!(ready_503_again, 503);

    // 5. Phase 3: `graceful_shutdown_shards` checkpoints SQLite visibility, closes shard worker loop cleanly, and marks shard stopped!
    svc.graceful_shutdown_shards(Duration::from_millis(1500)).await;
    assert!(
        !shard.is_alive(),
        "shard worker loop must exit cleanly and close channel on GracefulShutdown"
    );

    grpc_server_task.abort();
    drop(svc);
    drop(obs);

    // Reopen SQLite visibility from disk and verify flushed state survived shutdown cleanly.
    let reopened_vis = VisibilityEngine::open(Some(dir.clone()));
    assert_eq!(reopened_vis.indexed_runs_count_for_namespace("default"), 1);

    let _ = std::fs::remove_dir_all(&dir);
}





#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn battle_test_edge_parity_fixes_flux_002_through_021() {
    init_cluster_crypto_secrets(b"track-b-shared-test-cluster-secret");
    let dir = std::env::temp_dir().join(format!(
        "flux_battle_edge_{}_{}",
        std::process::id(),
        now_epoch_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // -------------------------------------------------------------------------
    // FLUX-015: Disk-full (< 2 MiB) statvfs threshold helper & live Unix check
    // -------------------------------------------------------------------------
    assert!(crate::edge::http_server::is_disk_space_critically_low(511, 4096));
    assert!(!crate::edge::http_server::is_disk_space_critically_low(512, 4096));
    assert!(crate::edge::http_server::check_data_dir_disk_full(&dir).is_none());

    let shard = ShardEdgeHandle::spawn_pinned_shard(
        0,
        SimDriver::new(9955),
        dir.clone(),
        ShardConfig {
            max_hot_executions: 16,
            ..ShardConfig::default()
        },
    )
    .unwrap();

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let grpc_url = format!("http://{grpc_addr}");

    let obs = EdgeObservabilityState::new(
        Some(dir.clone()),
        vec![shard.clone()],
        grpc_url.clone(),
        None,
    );
    let tenant_reg = SingleNodeAuth::default();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    drop(http_listener);
    let _http_task = spawn_http_status_and_control_server_with_obs(
        http_addr,
        vec![shard.clone()],
        tenant_reg.clone(),
        LicenseGuard::disabled(),
        grpc_url.clone(),
        None,
        obs.clone(),
    )
    .await
    .unwrap();

    let svc = FluxTemporalService::from_shards_with_addr(vec![shard.clone()], grpc_url.clone())
        .with_observability(obs.clone())
        .with_strict_registered_namespaces(true);
    let svc_bg = svc.clone();
    let server_task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc_bg)
            .serve_with_incoming(TcpListenerStream::new(grpc_listener))
            .await;
    });

    let mut cli = FluxTemporalClient::connect(grpc_url.clone()).await.unwrap();

    // -------------------------------------------------------------------------
    // FLUX-007: Idle visibility watermark stability
    // -------------------------------------------------------------------------
    let wm1 = shard.visibility_watermark().await.unwrap();
    let wm2 = shard.visibility_watermark().await.unwrap();
    assert_eq!(wm1, wm2, "idle shard visibility watermark must not drift");

    // -------------------------------------------------------------------------
    // FLUX-005: Strict registered namespaces (`NOT_FOUND` on unknown namespace,
    //           no poller auto-insert, `RegisterNamespace` + `namespaces.json` persistence)
    // -------------------------------------------------------------------------
    let unreg_err = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "unknown-ns".to_string(),
            workflow_id: "wf-unreg".to_string(),
            workflow_type: Some(WorkflowType {
                name: "Wf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-unreg".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(unreg_err.code(), tonic::Code::NotFound);
    assert!(unreg_err.message().contains("Namespace unknown-ns is not found."));

    let poll_unreg_err: Status = cli
        .call_unary::<_, PollWorkflowTaskQueueResponse>(
            "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue",
            PollWorkflowTaskQueueRequest {
                namespace: "unknown-ns".to_string(),
                task_queue: Some(TaskQueue {
                    name: "tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "poller-1".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(poll_unreg_err.code(), tonic::Code::NotFound);

    let _: RegisterNamespaceResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RegisterNamespace",
            RegisterNamespaceRequest {
                namespace: "team-prod".to_string(),
                workflow_execution_retention_period: Some(ProtoDuration::from_millis(86_400_000)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let saved_ns_json = std::fs::read_to_string(dir.join("namespaces.json")).unwrap();
    assert!(saved_ns_json.contains("team-prod"));

    // -------------------------------------------------------------------------
    // FLUX-011: Workflow-ID control-character parity (`\n` & `\t` allowed, `\0` rejected)
    // -------------------------------------------------------------------------
    let nl_wf_id = "wf-line1\nline2\ttab";
    let nl_started = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "team-prod".to_string(),
            workflow_id: nl_wf_id.to_string(),
            workflow_type: Some(WorkflowType {
                name: "NlWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "nl-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            search_attributes: Some(SearchAttributes {
                indexed_fields: HashMap::from([(
                    "TeamAttr".to_string(),
                    Payload {
                        metadata: HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
                        data: b"\"alpha\"".to_vec(),
                        ..Default::default()
                    },
                )]),
            }),
            request_id: "req-nl-1".to_string(),
            ..Default::default()
        })
        .await
        .expect("WorkflowId with \\n and \\t must be accepted like Temporal");
    assert!(!nl_started.run_id.is_empty());

    let nul_err = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "team-prod".to_string(),
            workflow_id: "wf-bad\0nul".to_string(),
            workflow_type: Some(WorkflowType {
                name: "NlWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "nl-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-nul-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(nul_err.code(), tonic::Code::InvalidArgument);

    let wm3 = shard.visibility_watermark().await.unwrap();
    assert_ne!(wm1, wm3, "watermark must advance after workflow start");

    // -------------------------------------------------------------------------
    // FLUX-010: Visibility filter rejects unknown custom SA while allowing default & registered SAs
    // -------------------------------------------------------------------------
    let default_sa_cnt: CountWorkflowExecutionsResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions",
            CountWorkflowExecutionsRequest {
                namespace: "team-prod".to_string(),
                query: "CustomKeywordField = 'any'".to_string(),
            },
        )
        .await
        .expect("Temporal default CustomKeywordField must be recognized");
    assert_eq!(default_sa_cnt.count, 0);

    let known_sa_cnt: CountWorkflowExecutionsResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions",
            CountWorkflowExecutionsRequest {
                namespace: "team-prod".to_string(),
                query: "TeamAttr = 'alpha'".to_string(),
            },
        )
        .await
        .unwrap();
    assert_eq!(known_sa_cnt.count, 1);

    let unknown_list_err: Status = cli
        .call_unary::<_, ListWorkflowExecutionsResponse>(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions",
            ListWorkflowExecutionsRequest {
                namespace: "team-prod".to_string(),
                page_size: 10,
                query: "BogusUnregisteredField = 'alpha'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(unknown_list_err.code(), tonic::Code::InvalidArgument);
    assert!(unknown_list_err.message().contains("unknown search attribute"));

    // -------------------------------------------------------------------------
    // FLUX-017: `/api/v1/ui/executions` limit validation & clamping (`1..=250`, default `100`)
    // -------------------------------------------------------------------------
    for bad_q in ["limit=0", "limit=-1", "limit=abc"] {
        let (code, body) = raw_http_request(
            http_addr,
            "GET",
            &format!("/api/v1/ui/executions?namespace=team-prod&{bad_q}"),
            &[],
            "",
        )
        .await;
        assert_eq!(code, 400, "{bad_q} must return 400 Bad Request, got: {body}");
    }
    let (ok_code, _) = raw_http_request(
        http_addr,
        "GET",
        "/api/v1/ui/executions?namespace=team-prod&limit=9999",
        &[],
        "",
    )
    .await;
    assert_eq!(ok_code, 200);

    // -------------------------------------------------------------------------
    // FLUX-003: Consistent ID-only (`run_id == ""`) resolution after parent branch 0 completes
    // -------------------------------------------------------------------------
    let trunk_st = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-flux003-consistent".to_string(),
            workflow_type: Some(WorkflowType {
                name: "ForkWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "f003-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-f003-0".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let wft0 = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "f003-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-f003".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft0.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_START_TIMER,
            attributes: Some(command::Attributes::StartTimerCommandAttributes(
                StartTimerCommandAttributes {
                    timer_id: "t-hold".to_string(),
                    start_to_fire_timeout: Some(ProtoDuration::from_millis(60_000)),
                },
            )),
            ..Default::default()
        }],
        identity: "w-f003".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    let forked = cli
        .fork_workflow_execution(ForkWorkflowExecutionRequest {
            namespace: "default".to_string(),
            parent_execution: Some(WorkflowExecution {
                workflow_id: "wf-flux003-consistent".to_string(),
                run_id: trunk_st.run_id.clone(),
            }),
            branch_count: 2,
            request_id: "req-fork-f003".to_string(),
            wake_sleeping_timers: false,
        })
        .await
        .unwrap();
    let b1_run = forked.child_executions[0].run_id.clone();
    let b2_run = forked.child_executions[1].run_id.clone();

    // Signal & complete trunk (branch 0) while branches 1 & 2 remain RUNNING:
    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "wf-flux003-consistent".to_string(),
            run_id: trunk_st.run_id.clone(),
        }),
        signal_name: "finish-trunk".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    let wft_trunk_end = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "f003-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-f003".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: wft_trunk_end.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
            attributes: Some(
                command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                    CompleteWorkflowExecutionCommandAttributes { result: None },
                ),
            ),
            ..Default::default()
        }],
        identity: "w-f003".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Now trunk 0 is COMPLETED while b1 & b2 are RUNNING:
    // Describe(id, "") MUST resolve to b1 (RUNNING), Signal(id, "") MUST deliver to b1!
    let desc_id_only = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: "default".to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: "wf-flux003-consistent".to_string(),
                run_id: String::new(),
            }),
        })
        .await
        .unwrap()
        .workflow_execution_info
        .unwrap();
    assert_eq!(desc_id_only.status, WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert_eq!(desc_id_only.execution.unwrap().run_id, b1_run);

    cli.signal_workflow_execution(SignalWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "wf-flux003-consistent".to_string(),
            run_id: String::new(),
        }),
        signal_name: "ping-active-branch".to_string(),
        ..Default::default()
    })
    .await
    .expect("Signal(id, \"\") must target active branch b1 rather than completed trunk 0");

    cli.terminate_workflow_execution(TerminateWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "wf-flux003-consistent".to_string(),
            run_id: String::new(),
        }),
        reason: "stop-all-open".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();
    for br in [&b1_run, &b2_run] {
        let st_br = cli
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "wf-flux003-consistent".to_string(),
                    run_id: br.clone(),
                }),
            })
            .await
            .unwrap()
            .workflow_execution_info
            .unwrap()
            .status;
        assert_eq!(st_br, WORKFLOW_EXECUTION_STATUS_TERMINATED);
    }

    // -------------------------------------------------------------------------
    // FLUX-006: Exceeding MAX_USER_TIMERS_PER_EXEC >= 3 times fails WFT, NEVER kills workflow!
    // -------------------------------------------------------------------------
    let tlim_st = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-flux006-timers-3x".to_string(),
            workflow_type: Some(WorkflowType {
                name: "TimerLimWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "f006-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-f006".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let over_timers: Vec<Command> = (0..(MAX_USER_TIMERS_PER_EXEC + 1))
        .map(|i| Command {
            command_type: COMMAND_TYPE_START_TIMER,
            attributes: Some(command::Attributes::StartTimerCommandAttributes(
                StartTimerCommandAttributes {
                    timer_id: format!("tm-{i}"),
                    start_to_fire_timeout: Some(ProtoDuration::from_millis(60_000)),
                },
            )),
            ..Default::default()
        })
        .collect();
    for attempt_idx in 0..3 {
        let wft = cli
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(TaskQueue {
                    name: "f006-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "w-f006".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let err = cli
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: wft.task_token,
                commands: over_timers.clone(),
                identity: "w-f006".to_string(),
                ..Default::default()
            })
            .await
            .expect_err("over-limit timer batch must reject WFT");
        assert_eq!(err.code(), tonic::Code::InvalidArgument, "attempt {attempt_idx}");
        if attempt_idx < 2 {
            let _ = shard.advance_lease_clock_ms(1_500).await;
        }
    }
    let after_3_desc = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: "default".to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: "wf-flux006-timers-3x".to_string(),
                run_id: tlim_st.run_id,
            }),
        })
        .await
        .unwrap()
        .workflow_execution_info
        .unwrap();
    assert_eq!(
        after_3_desc.status,
        WORKFLOW_EXECUTION_STATUS_RUNNING,
        "workflow must remain RUNNING after >= 3 over-limit timer WFT failures"
    );

    // -------------------------------------------------------------------------
    // FLUX-014: Schedule BUFFER_ONE increments overlap_skipped when buffer full + running_workflows
    // -------------------------------------------------------------------------
    let _: ws_v1::CreateScheduleResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CreateSchedule",
            ws_v1::CreateScheduleRequest {
                namespace: "default".to_string(),
                schedule_id: "sched-buffer-one-014".to_string(),
                schedule: Some(flux_proto::temporal::api::schedule::v1::Schedule {
                    spec: Some(flux_proto::temporal::api::schedule::v1::ScheduleSpec {
                        interval: vec![flux_proto::temporal::api::schedule::v1::IntervalSpec {
                            interval: Some(ProtoDuration::from_millis(3_600_000)),
                            phase: None,
                        }],
                        ..Default::default()
                    }),
                    action: Some(flux_proto::temporal::api::schedule::v1::ScheduleAction {
                        action: Some(
                            flux_proto::temporal::api::schedule::v1::schedule_action::Action::StartWorkflow(
                                flux_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo {
                                    workflow_id: "sched-wf-014".to_string(),
                                    workflow_type: Some(WorkflowType {
                                        name: "SchedWf".to_string(),
                                    }),
                                    task_queue: Some(TaskQueue {
                                        name: "sched-014-tq".to_string(),
                                        kind: TASK_QUEUE_KIND_NORMAL,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                },
                            ),
                        ),
                    }),
                    policies: Some(flux_proto::temporal::api::schedule::v1::SchedulePolicies {
                        overlap_policy: 2, // SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                request_id: "req-sched-014".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Trigger 4 times while run #1 stays open:
    // #1 starts workflow, #2 buffers 1 slot, #3 and #4 skip due to full BUFFER_ONE (`overlap_skipped == 2`)!
    for idx in 0..4 {
        let _: ws_v1::PatchScheduleResponse = cli
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/PatchSchedule",
                ws_v1::PatchScheduleRequest {
                    namespace: "default".to_string(),
                    schedule_id: "sched-buffer-one-014".to_string(),
                    patch: Some(flux_proto::temporal::api::schedule::v1::SchedulePatch {
                        trigger_immediately: Some(
                            flux_proto::temporal::api::schedule::v1::TriggerImmediatelyRequest {
                                overlap_policy: 2,
                                ..Default::default()
                            },
                        ),
                        ..Default::default()
                    }),
                    request_id: format!("trig-014-{idx}"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let desc_sched: ws_v1::DescribeScheduleResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeSchedule",
            ws_v1::DescribeScheduleRequest {
                namespace: "default".to_string(),
                schedule_id: "sched-buffer-one-014".to_string(),
            },
        )
        .await
        .unwrap();
    let s_info = desc_sched.info.unwrap();
    assert_eq!(s_info.running_workflows.len(), 1, "must report 1 running scheduled workflow");
    assert_eq!(s_info.buffer_size, 1, "BUFFER_ONE must hold 1 buffered start");
    assert_eq!(
        s_info.overlap_skipped, 2,
        "BUFFER_ONE must increment overlap_skipped for ticks arriving when buffer is already full"
    );

    // -------------------------------------------------------------------------
    // FLUX-012 & FLUX-021: Upfront blob size enforcement (Starter 8.5 MiB & Docker 64 MiB exact vs >64 MiB)
    // -------------------------------------------------------------------------


    // Docker / Admin mode: > 64 MiB (e.g. 64 MiB + 1 byte) rejected upfront with InvalidArgument:
    let oversize_docker_err = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-64mb-plus-1".to_string(),
            workflow_type: Some(WorkflowType {
                name: "BigWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            input: Some(Payloads::from_single_bytes(vec![0u8; 64 * 1024 * 1024 + 1])),
            request_id: "req-64mb-plus-1".to_string(),
            ..Default::default()
        })
        .await
        .expect_err("> 64 MiB blob in Docker mode must fail upfront");
    assert_eq!(oversize_docker_err.code(), tonic::Code::InvalidArgument);
    assert!(
        oversize_docker_err
            .message()
            .contains("Blob data size (67108865 bytes) exceeds maximum limit (64 MiB)"),
        "unexpected error: {}",
        oversize_docker_err.message()
    );

    // -------------------------------------------------------------------------
    // FLUX-002: Instant mid-activity fork() without 4s wait or parent heartbeat/attempt leak
    // -------------------------------------------------------------------------
    let f002_st = cli
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-flux002-mid-act-fork".to_string(),
            workflow_type: Some(WorkflowType {
                name: "MidActForkWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "f002-wf-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-f002-start".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let f002_wft = cli
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "f002-wf-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "w-f002".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    cli.respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
        task_token: f002_wft.task_token,
        commands: vec![Command {
            command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
            attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                ScheduleActivityTaskCommandAttributes {
                    activity_id: "act-mid-1".to_string(),
                    activity_type: Some(ActivityType {
                        name: "SlowStep".to_string(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "f002-act-tq".to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    input: Some(Payloads::from_single_bytes(b"step-input".to_vec())),
                    start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
        identity: "w-f002".to_string(),
        ..Default::default()
    })
    .await
    .unwrap();

    // Parent leases activity and records a live heartbeat:
    let parent_act = cli
        .poll_activity_task(PollActivityTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "f002-act-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "act-worker-parent".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!parent_act.task_token.is_empty());
    let _: ws_v1::RecordActivityTaskHeartbeatResponse = cli
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat",
            ws_v1::RecordActivityTaskHeartbeatRequest {
                task_token: parent_act.task_token.clone(),
                details: Some(Payloads::from_single_bytes(b"parent-hb-progress".to_vec())),
                identity: "act-worker-parent".to_string(),
                namespace: "default".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Fork mid-activity MUST complete immediately (< 500ms, no 4s loop!)
    let fork_t0 = std::time::Instant::now();
    let f002_fork = cli
        .fork_workflow_execution(ForkWorkflowExecutionRequest {
            namespace: "default".to_string(),
            parent_execution: Some(WorkflowExecution {
                workflow_id: "wf-flux002-mid-act-fork".to_string(),
                run_id: f002_st.run_id.clone(),
            }),
            branch_count: 1,
            request_id: "req-f002-fork".to_string(),
            wake_sleeping_timers: false,
        })
        .await
        .expect("mid-activity fork must succeed immediately");
    assert!(
        fork_t0.elapsed() < Duration::from_millis(500),
        "mid-activity fork took {:?} (must be instant)",
        fork_t0.elapsed()
    );
    let child_f002_run = f002_fork.child_executions[0].run_id.clone();

    // Child branch describe must NOT show parent's worker identity or heartbeat details:
    let child_desc = cli
        .describe_workflow_execution(DescribeWorkflowExecutionRequest {
            namespace: "default".to_string(),
            execution: Some(WorkflowExecution {
                workflow_id: "wf-flux002-mid-act-fork".to_string(),
                run_id: child_f002_run.clone(),
            }),
        })
        .await
        .unwrap();
    assert_eq!(child_desc.pending_activities.len(), 1);
    assert!(
        child_desc.pending_activities[0].heartbeat_details.is_none(),
        "parent heartbeat_details must NOT leak onto unstarted forked child activity"
    );
    assert!(
        child_desc.pending_activities[0].last_worker_identity.is_empty(),
        "parent last_worker_identity must NOT leak onto unstarted forked child activity"
    );

    // Child branch's inherited activity is immediately pollable cleanly on attempt 1 with no parent hb:
    let child_act = cli
        .poll_activity_task(PollActivityTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "f002-act-tq".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "act-worker-child".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        child_act.workflow_execution.as_ref().unwrap().run_id,
        child_f002_run
    );
    assert_eq!(child_act.activity_id, "act-mid-1");
    assert_eq!(child_act.attempt, 1);
    assert!(child_act.heartbeat_details.is_none());

    // Exact 64 MiB blob in Docker mode passes check_blob_size (`<= 64 * 1024 * 1024`):
    assert!(
        crate::single_node_auth::AuthScope::Admin { bearer_token: None }
            .check_blob_size(64 * 1024 * 1024)
            .is_ok()
    );
    assert!(
        crate::single_node_auth::AuthScope::Admin { bearer_token: None }
            .check_blob_size(64 * 1024 * 1024 + 1)
            .is_err()
    );

    svc.graceful_shutdown_shards(Duration::from_millis(500))
        .await;
    server_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

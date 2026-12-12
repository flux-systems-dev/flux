//! End-to-end & 3-node VSR cluster parity tests for `RecordWorkerHeartbeat`, `ShutdownWorker`
//! final heartbeats, `DescribeWorker`, `ListWorkers`, `CountWorkers`, and `DescribeNamespace`
//! `worker_heartbeats` capability (`sdk-go` `TestWorkerHeartbeatSuite` + `sdk-rust` parity).

use super::*;
use flux_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
use flux_proto::temporal::api::enums::v1::WorkerStatus;
use flux_proto::temporal::api::worker::v1::{
    self as worker_v1,
    environment_info::{
        hosting_environment::HostingEnvironmentType, platform::Variant, runtime::RuntimeType,
        Architecture, HostingEnvironment, LinuxPlatform, Platform, Runtime,
    },
    EnvironmentInfo, PluginInfo, StorageDriverInfo, WorkerHeartbeat, WorkerHostInfo,
    WorkerPollerInfo, WorkerSlotsInfo,
};
use flux_proto::temporal::api::workflowservice::v1 as ws_v1;

const WF_SVC: &str = "/temporal.api.workflowservice.v1.WorkflowService/";

#[allow(clippy::too_many_arguments)]
fn build_full_sdk_heartbeat(
    worker_instance_key: &str,
    worker_identity: &str,
    task_queue: &str,
    grouping_key: &str,
    deployment_name: &str,
    build_id: &str,
    status: WorkerStatus,
    hb_seconds: i64,
    include_env: bool,
) -> WorkerHeartbeat {
    WorkerHeartbeat {
        worker_instance_key: worker_instance_key.to_string(),
        worker_identity: worker_identity.to_string(),
        host_info: Some(WorkerHostInfo {
            host_name: format!("node-{worker_instance_key}"),
            worker_grouping_key: grouping_key.to_string(),
            process_id: "9876".to_string(),
            current_host_cpu_usage: 0.42,
            current_host_mem_usage: 0.61,
        }),
        task_queue: task_queue.to_string(),
        deployment_version: if deployment_name.is_empty() && build_id.is_empty() {
            None
        } else {
            Some(WorkerDeploymentVersion {
                deployment_name: deployment_name.to_string(),
                build_id: build_id.to_string(),
            })
        },
        sdk_name: "temporal-core".to_string(),
        sdk_version: "1.3.0".to_string(),
        status: status as i32,
        start_time: Some(ProtoTimestamp {
            seconds: 1_765_000_000,
            nanos: 123_000_000,
        }),
        heartbeat_time: Some(ProtoTimestamp {
            seconds: hb_seconds,
            nanos: 456_000_000,
        }),
        elapsed_since_last_heartbeat: Some(ProtoDuration {
            seconds: 1,
            nanos: 0,
        }),
        workflow_task_slots_info: Some(WorkerSlotsInfo {
            current_available_slots: 4,
            current_used_slots: 1,
            slot_supplier_kind: "ResourceBased".to_string(),
            total_processed_tasks: 7,
            total_failed_tasks: 1,
            last_interval_processed_tasks: 2,
            last_interval_failure_tasks: 0,
        }),
        activity_task_slots_info: Some(WorkerSlotsInfo {
            current_available_slots: 9,
            current_used_slots: 1,
            slot_supplier_kind: "ResourceBased".to_string(),
            total_processed_tasks: 12,
            total_failed_tasks: 2,
            last_interval_processed_tasks: 3,
            last_interval_failure_tasks: 1,
        }),
        nexus_task_slots_info: Some(WorkerSlotsInfo {
            current_available_slots: 100,
            current_used_slots: 0,
            slot_supplier_kind: "Fixed".to_string(),
            total_processed_tasks: 0,
            total_failed_tasks: 0,
            last_interval_processed_tasks: 0,
            last_interval_failure_tasks: 0,
        }),
        local_activity_slots_info: Some(WorkerSlotsInfo {
            current_available_slots: 50,
            current_used_slots: 0,
            slot_supplier_kind: "ResourceBased".to_string(),
            total_processed_tasks: 4,
            total_failed_tasks: 0,
            last_interval_processed_tasks: 1,
            last_interval_failure_tasks: 0,
        }),
        workflow_poller_info: Some(WorkerPollerInfo {
            current_pollers: 5,
            last_successful_poll_time: Some(ProtoTimestamp {
                seconds: hb_seconds,
                nanos: 0,
            }),
            is_autoscaling: true,
            target_pollers: 8,
        }),
        workflow_sticky_poller_info: Some(WorkerPollerInfo {
            current_pollers: 3,
            last_successful_poll_time: Some(ProtoTimestamp {
                seconds: hb_seconds,
                nanos: 0,
            }),
            is_autoscaling: true,
            target_pollers: 5,
        }),
        activity_poller_info: Some(WorkerPollerInfo {
            current_pollers: 4,
            last_successful_poll_time: Some(ProtoTimestamp {
                seconds: hb_seconds,
                nanos: 0,
            }),
            is_autoscaling: false,
            target_pollers: 0,
        }),
        nexus_poller_info: Some(WorkerPollerInfo {
            current_pollers: 1,
            last_successful_poll_time: None,
            is_autoscaling: true,
            target_pollers: 2,
        }),
        total_sticky_cache_hit: 11,
        total_sticky_cache_miss: 2,
        current_sticky_cache_size: 4,
        plugins: vec![
            PluginInfo {
                name: "plugin-alpha".to_string(),
                version: "1.0.0".to_string(),
            },
            PluginInfo {
                name: "plugin-beta".to_string(),
                version: "2.0.0".to_string(),
            },
        ],
        drivers: vec![
            StorageDriverInfo {
                r#type: "aws.s3driver".to_string(),
            },
            StorageDriverInfo {
                r#type: "gcp.gcsdriver".to_string(),
            },
        ],
        environment: include_env.then(|| EnvironmentInfo {
            runtimes: vec![Runtime {
                r#type: RuntimeType::Native as i32,
                version: String::new(),
            }],
            hosting_environments: vec![HostingEnvironment {
                r#type: HostingEnvironmentType::Docker as i32,
                version: String::new(),
            }],
            platform: Some(Platform {
                variant: Some(Variant::Linux(LinuxPlatform {
                    version: "6.8.0".to_string(),
                    architecture: Architecture::Arm64 as i32,
                    libc: worker_v1::environment_info::linux_platform::Libc::Glibc as i32,
                })),
            }),
        }),
        session_options: None,
    }
}

#[tokio::test]
async fn worker_heartbeat_single_node_lossless_parity_queries_pagination_and_shutdown() {
    let tdir = ScopedTestDir::new("worker_hb_single_parity");
    let (_handle, _addr, mut client) =
        spawn_test_edge(9910, tdir.0.clone(), ShardConfig::default()).await;

    // 1. DescribeNamespace advertises `capabilities.worker_heartbeats == true` for Go & Rust SDKs.
    let ns_desc: DescribeNamespaceResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
            DescribeNamespaceRequest {
                namespace: "default".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ns_caps = ns_desc.namespace_info.unwrap().capabilities.unwrap();
    assert!(
        ns_caps.worker_heartbeats,
        "DescribeNamespace must advertise worker_heartbeats=true"
    );

    // 2. Empty namespace is rejected with `Namespace is empty.` (matching Temporal frontend).
    let empty_ns_err = client
        .call_unary::<_, ws_v1::RecordWorkerHeartbeatResponse>(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
            ws_v1::RecordWorkerHeartbeatRequest::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(empty_ns_err.code(), Code::InvalidArgument);
    assert_eq!(empty_ns_err.message(), "Namespace is empty.");

    // 3. Non-heartbeating poller (`TestWorkerHeartbeatDisabled` / `worker_heartbeat_no_runtime_heartbeat`):
    //    polling without heartbeating must NEVER appear in `ListWorkersResponse.workers_info`.
    client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wf-no-hb".to_string(),
            workflow_type: Some(WorkflowType {
                name: "NoHbWf".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: "tq-no-heartbeat".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            request_id: "req-no-hb".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(TaskQueue {
                name: "tq-no-heartbeat".to_string(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "no-hb-worker".to_string(),
            worker_instance_key: "uuid-no-hb-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    #[allow(deprecated)]
    let no_hb_list: ws_v1::ListWorkersResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
            ws_v1::ListWorkersRequest {
                namespace: "default".to_string(),
                query: "TaskQueue=\"tq-no-heartbeat\"".to_string(),
                page_size: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    #[allow(deprecated)]
    {
        assert!(
            no_hb_list.workers_info.is_empty(),
            "worker with heartbeating disabled must not appear in workers_info"
        );
    }

    // 4. Record full lossless SDK heartbeats for two workers in one batch, then update Worker 1
    //    via `ShutdownWorker` (with `environment: None` and `WORKER_STATUS_SHUTTING_DOWN`).
    let hb1 = build_full_sdk_heartbeat(
        "wik-001",
        "ident-shared",
        "tq-alpha",
        "grp-1",
        "deploy-alpha",
        "build-101",
        WorkerStatus::Running,
        1_765_000_010,
        true,
    );
    let hb2 = build_full_sdk_heartbeat(
        "wik-002",
        "ident-shared",
        "tq-beta",
        "grp-1",
        "",
        "",
        WorkerStatus::Running,
        1_765_000_011,
        false,
    );

    let _: ws_v1::RecordWorkerHeartbeatResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
            ws_v1::RecordWorkerHeartbeatRequest {
                namespace: "default".to_string(),
                identity: "ident-shared".to_string(),
                worker_heartbeat: vec![hb1.clone(), hb2.clone()],
                resource_id: "worker:grp-1".to_string(),
            },
        )
        .await
        .unwrap();

    // Verify 1:1 lossless `DescribeWorker` equality with `hb1`.
    let desc1: ws_v1::DescribeWorkerResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
            ws_v1::DescribeWorkerRequest {
                namespace: "default".to_string(),
                worker_instance_key: "wik-001".to_string(),
            },
        )
        .await
        .unwrap();
    let got_hb1 = desc1.worker_info.unwrap().worker_heartbeat.unwrap();
    assert_eq!(got_hb1, hb1);

    // Verify `hb2` (which never reported `environment`) keeps `environment == None`.
    let desc2: ws_v1::DescribeWorkerResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
            ws_v1::DescribeWorkerRequest {
                namespace: "default".to_string(),
                worker_instance_key: "wik-002".to_string(),
            },
        )
        .await
        .unwrap();
    let got_hb2 = desc2.worker_info.unwrap().worker_heartbeat.unwrap();
    assert_eq!(got_hb2, hb2);
    assert!(got_hb2.environment.is_none());

    // 5. Final `ShutdownWorker` heartbeat updates status to `WORKER_STATUS_SHUTTING_DOWN` while
    //    preserving initial `EnvironmentInfo` from `hb1`.
    let hb1_shutdown = build_full_sdk_heartbeat(
        "wik-001",
        "ident-shared",
        "tq-alpha",
        "grp-1",
        "deploy-alpha",
        "build-101",
        WorkerStatus::ShuttingDown,
        1_765_000_025,
        false,
    );
    let _: ShutdownWorkerResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker",
            ShutdownWorkerRequest {
                namespace: "default".to_string(),
                sticky_task_queue: "sticky-wik-001".to_string(),
                identity: "ident-shared".to_string(),
                reason: "graceful shutdown".to_string(),
                worker_heartbeat: Some(hb1_shutdown),
                worker_instance_key: "wik-001".to_string(),
                task_queue: "tq-alpha".to_string(),
                task_queue_types: vec![1, 2],
            },
        )
        .await
        .unwrap();

    let desc1_after: ws_v1::DescribeWorkerResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
            ws_v1::DescribeWorkerRequest {
                namespace: "default".to_string(),
                worker_instance_key: "wik-001".to_string(),
            },
        )
        .await
        .unwrap();
    let got_hb1_after = desc1_after.worker_info.unwrap().worker_heartbeat.unwrap();
    assert_eq!(got_hb1_after.status, WorkerStatus::ShuttingDown as i32);
    assert_eq!(got_hb1_after.heartbeat_time.unwrap().seconds, 1_765_000_025);
    assert_eq!(
        got_hb1_after.environment, hb1.environment,
        "ShutdownWorker heartbeat must retain initial EnvironmentInfo"
    );

    // 6. Query filters & pagination across `ListWorkers` and `CountWorkers`.
    let count_shutting_down: ws_v1::CountWorkersResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers",
            ws_v1::CountWorkersRequest {
                namespace: "default".to_string(),
                query: "Status = 'ShuttingDown' AND DeploymentName = 'deploy-alpha' AND BuildId = 'build-101'".to_string(),
                include_system_workers: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(count_shutting_down.count, 1);

    // Paginate heartbeating workers (exclude synthetic `tq-no-heartbeat` via `SdkName = 'temporal-core'`).
    let page1: ws_v1::ListWorkersResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
            ws_v1::ListWorkersRequest {
                namespace: "default".to_string(),
                page_size: 1,
                query: "SdkName = 'temporal-core'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page1.workers.len(), 1);
    assert_eq!(page1.workers[0].worker_instance_key, "wik-001");
    assert_eq!(page1.workers[0].host_name, "node-wik-001");
    assert_eq!(page1.workers[0].worker_grouping_key, "grp-1");
    assert_eq!(page1.workers[0].plugins.len(), 2);
    assert_eq!(page1.workers[0].drivers.len(), 2);
    assert!(!page1.next_page_token.is_empty());
    #[allow(deprecated)]
    {
        assert_eq!(page1.workers_info.len(), 1);
        assert_eq!(
            page1.workers_info[0].worker_heartbeat.as_ref().unwrap(),
            &got_hb1_after
        );
    }

    let page2: ws_v1::ListWorkersResponse = client
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
            ws_v1::ListWorkersRequest {
                namespace: "default".to_string(),
                page_size: 1,
                next_page_token: page1.next_page_token,
                query: "SdkName = 'temporal-core'".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page2.workers.len(), 1);
    assert_eq!(page2.workers[0].worker_instance_key, "wik-002");
    assert!(page2.next_page_token.is_empty());

    // Invalid query on ListWorkers / CountWorkers fails with INVALID_ARGUMENT.
    for method in ["ListWorkers", "CountWorkers"] {
        let path: &'static str = Box::leak(format!("{WF_SVC}{method}").into_boxed_str());
        let err = if method == "ListWorkers" {
            client
                .call_unary::<_, ws_v1::ListWorkersResponse>(
                    path,
                    ws_v1::ListWorkersRequest {
                        namespace: "default".to_string(),
                        query: "BogusColumn = 'nope'".to_string(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err()
        } else {
            client
                .call_unary::<_, ws_v1::CountWorkersResponse>(
                    path,
                    ws_v1::CountWorkersRequest {
                        namespace: "default".to_string(),
                        query: "BogusColumn = 'nope'".to_string(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err()
        };
        assert_eq!(err.code(), Code::InvalidArgument);
    }
}

#[tokio::test]
async fn worker_heartbeat_three_node_cluster_round_robin_consistency() {
    init_cluster_crypto_secrets(b"track-b-shared-test-cluster-secret");

    let g0_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let g1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let g2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let g0_url = format!("http://{}", g0_listener.local_addr().unwrap());
    let g1_url = format!("http://{}", g1_listener.local_addr().unwrap());
    let g2_url = format!("http://{}", g2_listener.local_addr().unwrap());

    // R0 leads Shard 0; R1 and R2 are 3-node cluster followers pointing to Leader R0 (`g0_url`),
    // using kept-open TcpListeners and lightweight ShardEdgeHandles (`_rx` retained for test scope).
    let (tx0, _rx0) = create_priority_shard_channel();
    let h0 = ShardEdgeHandle {
        tx: tx0,
        workflow_ready_notify: Arc::new(Notify::new()),
        activity_ready_notify: Arc::new(Notify::new()),
        workflow_completed_notify: Arc::new(Notify::new()),
        cluster_wf_notify: Arc::new(RwLock::new(None)),
        cluster_act_notify: Arc::new(RwLock::new(None)),
        cluster_size: 3,
        role_flag: Arc::new(AtomicU8::new(role_to_u8(ReplicaRole::Leader))),
        leader_quorum_ok: Arc::new(AtomicBool::new(true)),
        leader_addr: Arc::new(RwLock::new(Some(g0_url.clone()))),
        schedule_engine_slot: Arc::new(RwLock::new(None)),
        visibility_index: Arc::new(RwLock::new(
            crate::shard_visibility::ShardVisibilityIndex::new(),
        )),
    };

    let (tx1, _rx1) = create_priority_shard_channel();
    let h1 = ShardEdgeHandle {
        tx: tx1,
        workflow_ready_notify: Arc::new(Notify::new()),
        activity_ready_notify: Arc::new(Notify::new()),
        workflow_completed_notify: Arc::new(Notify::new()),
        cluster_wf_notify: Arc::new(RwLock::new(None)),
        cluster_act_notify: Arc::new(RwLock::new(None)),
        cluster_size: 3,
        role_flag: Arc::new(AtomicU8::new(role_to_u8(ReplicaRole::Follower))),
        leader_quorum_ok: Arc::new(AtomicBool::new(false)),
        leader_addr: Arc::new(RwLock::new(Some(g0_url.clone()))),
        schedule_engine_slot: Arc::new(RwLock::new(None)),
        visibility_index: Arc::new(RwLock::new(
            crate::shard_visibility::ShardVisibilityIndex::new(),
        )),
    };

    let (tx2, _rx2) = create_priority_shard_channel();
    let h2 = ShardEdgeHandle {
        tx: tx2,
        workflow_ready_notify: Arc::new(Notify::new()),
        activity_ready_notify: Arc::new(Notify::new()),
        workflow_completed_notify: Arc::new(Notify::new()),
        cluster_wf_notify: Arc::new(RwLock::new(None)),
        cluster_act_notify: Arc::new(RwLock::new(None)),
        cluster_size: 3,
        role_flag: Arc::new(AtomicU8::new(role_to_u8(ReplicaRole::Follower))),
        leader_quorum_ok: Arc::new(AtomicBool::new(false)),
        leader_addr: Arc::new(RwLock::new(Some(g0_url.clone()))),
        schedule_engine_slot: Arc::new(RwLock::new(None)),
        visibility_index: Arc::new(RwLock::new(
            crate::shard_visibility::ShardVisibilityIndex::new(),
        )),
    };

    for (svc_h, url, listener) in [
        (h0.clone(), g0_url.clone(), g0_listener),
        (h1.clone(), g1_url.clone(), g1_listener),
        (h2.clone(), g2_url.clone(), g2_listener),
    ] {
        let svc = TemporalWorkflowServiceServer::from_shards_with_addr(vec![svc_h], url);
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(svc)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
    }

    assert_eq!(h1.known_leader_addr().as_deref(), Some(g0_url.as_str()));
    assert_eq!(h2.known_leader_addr().as_deref(), Some(g0_url.as_str()));

    let mut c0 = FluxTemporalClient::connect(g0_url).await.unwrap();
    let mut c1 = FluxTemporalClient::connect(g1_url).await.unwrap();
    let mut c2 = FluxTemporalClient::connect(g2_url).await.unwrap();

    // Worker A sends `RecordWorkerHeartbeat` to Follower R1; Worker B sends to Follower R2.
    let hb_a = build_full_sdk_heartbeat(
        "cluster-wik-a",
        "worker-a",
        "cluster-tq-a",
        "grp-cluster",
        "cluster-deploy",
        "v1",
        WorkerStatus::Running,
        1_765_001_000,
        true,
    );
    let hb_b = build_full_sdk_heartbeat(
        "cluster-wik-b",
        "worker-b",
        "cluster-tq-b",
        "grp-cluster",
        "cluster-deploy",
        "v2",
        WorkerStatus::Running,
        1_765_001_005,
        true,
    );

    let _: ws_v1::RecordWorkerHeartbeatResponse = c1
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
            ws_v1::RecordWorkerHeartbeatRequest {
                namespace: "default".to_string(),
                identity: "worker-a".to_string(),
                worker_heartbeat: vec![hb_a.clone()],
                resource_id: "worker:grp-cluster".to_string(),
            },
        )
        .await
        .unwrap();

    let _: ws_v1::RecordWorkerHeartbeatResponse = c2
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
            ws_v1::RecordWorkerHeartbeatRequest {
                namespace: "default".to_string(),
                identity: "worker-b".to_string(),
                worker_heartbeat: vec![hb_b.clone()],
                resource_id: "worker:grp-cluster".to_string(),
            },
        )
        .await
        .unwrap();

    // Immediate read-after-write check across ALL 3 replicas (`R0`, `R1`, `R2`)!
    for (idx, cli) in [&mut c0, &mut c1, &mut c2].into_iter().enumerate() {
        let cnt: ws_v1::CountWorkersResponse = cli
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/CountWorkers",
                ws_v1::CountWorkersRequest {
                    namespace: "default".to_string(),
                    query: "DeploymentName = 'cluster-deploy'".to_string(),
                    include_system_workers: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(cnt.count, 2, "replica R{idx} must see both cluster workers");

        let desc_a: ws_v1::DescribeWorkerResponse = cli
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
                ws_v1::DescribeWorkerRequest {
                    namespace: "default".to_string(),
                    worker_instance_key: "cluster-wik-a".to_string(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            desc_a.worker_info.unwrap().worker_heartbeat.unwrap(),
            hb_a,
            "replica R{idx} DescribeWorker(cluster-wik-a) mismatch"
        );

        #[allow(deprecated)]
        let listed: ws_v1::ListWorkersResponse = cli
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/ListWorkers",
                ws_v1::ListWorkersRequest {
                    namespace: "default".to_string(),
                    query: "TaskQueue = 'cluster-tq-b'".to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(listed.workers.len(), 1, "replica R{idx} ListWorkers mismatch");
        assert_eq!(listed.workers[0].worker_instance_key, "cluster-wik-b");
        #[allow(deprecated)]
        {
            assert_eq!(listed.workers_info.len(), 1);
            assert_eq!(
                listed.workers_info[0].worker_heartbeat.as_ref().unwrap(),
                &hb_b
            );
        }
    }

    // Worker A sends `ShutdownWorker` (with final `WORKER_STATUS_SHUTTING_DOWN` heartbeat, omitting
    // `environment`) to Follower R2, and clients immediately read from Follower R1 and Leader R0!
    let hb_a_shutting_down = build_full_sdk_heartbeat(
        "cluster-wik-a",
        "worker-a",
        "cluster-tq-a",
        "grp-cluster",
        "cluster-deploy",
        "v1",
        WorkerStatus::ShuttingDown,
        1_765_001_020,
        false,
    );
    let _: ShutdownWorkerResponse = c2
        .call_unary(
            "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker",
            ShutdownWorkerRequest {
                namespace: "default".to_string(),
                sticky_task_queue: String::new(),
                identity: "worker-a".to_string(),
                reason: "graceful shutdown".to_string(),
                worker_heartbeat: Some(hb_a_shutting_down),
                worker_instance_key: "cluster-wik-a".to_string(),
                task_queue: "cluster-tq-a".to_string(),
                task_queue_types: vec![1],
            },
        )
        .await
        .unwrap();

    for (idx, cli) in [(0, &mut c0), (1, &mut c1), (2, &mut c2)] {
        let desc_a: ws_v1::DescribeWorkerResponse = cli
            .call_unary(
                "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorker",
                ws_v1::DescribeWorkerRequest {
                    namespace: "default".to_string(),
                    worker_instance_key: "cluster-wik-a".to_string(),
                },
            )
            .await
            .unwrap();
        let got = desc_a.worker_info.unwrap().worker_heartbeat.unwrap();
        assert_eq!(
            got.status,
            WorkerStatus::ShuttingDown as i32,
            "replica R{idx} must immediately observe WORKER_STATUS_SHUTTING_DOWN"
        );
        assert!(
            got.environment.is_some(),
            "replica R{idx} must preserve initial EnvironmentInfo across cluster shutdown merge"
        );
    }
}

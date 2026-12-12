//! `flux-temporal-edge`: Drop-in Temporal `WorkflowService` gRPC edge (`:7233`),
//! 7-event history synthesizer, and lock-free SPSC shared-memory Turbo ring.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod activity_parity;
pub mod edge;
pub mod grpc_server;
pub mod history_synth;
pub mod proto_compat_gate;
pub(crate) mod request_validation;
pub mod schedule_spec;
pub mod schedules;
pub mod shard_visibility;
pub mod shm_ring;
pub mod telemetry;
pub mod temporal_proto;
pub mod single_node_auth;
pub mod ui_api;
#[allow(clippy::large_enum_variant, clippy::cmp_owned)]
pub mod visibility;
pub mod web_ui;
mod wft_lifecycle;
pub mod worker_registry;

pub use edge::{LicenseGuard, PeerNetBroadcaster};
pub use grpc_server::{
    format_run_id, format_run_id_for_root, init_cluster_crypto_secrets,
    init_cluster_crypto_secrets_from_roster, set_internal_grpc_tls_ca_pem,
    spawn_http_status_and_control_server,
    spawn_http_status_and_control_server_with_license,
    spawn_http_status_and_control_server_with_obs, spawn_http_status_server, FluxTemporalClient,
    FluxTemporalService, RecentWorkflowSummary, ShardEdgeHandle, ShardTelemetrySnapshot,
    TemporalOperatorServiceServer, TemporalWorkflowServiceServer, DEFAULT_WFT_LEASE_MS,
};
pub use schedules::{CreateScheduleInput, CronSpec, ScheduleEngine, ScheduleItem, ScheduleRunRecord};
pub use ui_api::EdgeObservabilityState;
pub use telemetry::{
    CrashForensicsRecord, EdgeTelemetry, FlightRecorder, GrpcErrorRecord, GrpcTraceSpan,
    InFlightRpcSnapshot, ProcessResourceSnapshot, RpcMethodStatSnapshot,
};
pub use visibility::{
    BatchJobRecord, ExecutionListItem, ExecutionsListResponse, VisibilityEngine, VisibilityQuery,
    VisibilityStore,
};
pub use single_node_auth::{AuthScope, BillableActionGuard, SingleNodeAuth};
pub use history_synth::{
    synthesize_temporal_history, synthesize_temporal_history_full, HistoryTailMode,
};
pub use shm_ring::{ShmSpscRing, TurboCommandFrame, TurboCompletionFrame};
pub use temporal_proto::*;

#[cfg(test)]
mod tests {
    use super::*;
    use flux_core::ShardConfig;
    use flux_io::SimDriver;
    use std::path::PathBuf;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    fn deterministic_worker_decide_from_history(history: &History, total_steps: usize) -> Command {
        let completed_activities = history
            .events
            .iter()
            .filter(|e| e.event_type == EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
            .count();

        if completed_activities < total_steps {
            let next_act = completed_activities + 1;
            Command {
                command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                    ScheduleActivityTaskCommandAttributes {
                        activity_id: next_act.to_string(),
                        activity_type: Some(ActivityType {
                            name: format!("agent_tool_step_{next_act}"),
                        }),
                        task_queue: Some(TaskQueue {
                            name: "agent-tq".to_string(),
                            kind: TASK_QUEUE_KIND_NORMAL,
                            ..Default::default()
                        }),
                        input: Some(Payloads::from_single_bytes(
                            format!("{{\"step\":{next_act}}}").into_bytes(),
                        )),
                        schedule_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                        start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                        retry_policy: None,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }
        } else {
            Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(Payloads::from_single_bytes(
                                b"{\"status\":\"15_step_goal_achieved\"}".to_vec(),
                            )),
                        },
                    ),
                ),
                ..Default::default()
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn gate4_temporal_grpc_15_step_workflow_crash_replay_and_fork16() {
        let sim = SimDriver::new(4004);
        let handle = ShardEdgeHandle::spawn_pinned_shard(
            0,
            sim,
            PathBuf::from("/gate4_sim"),
            ShardConfig::default(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = TemporalWorkflowServiceServer::new(handle.clone());

        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(svc)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        let endpoint = format!("http://{addr}");
        let mut client = FluxTemporalClient::connect(endpoint.clone()).await.unwrap();

        let sys_info = client.get_system_info().await.unwrap();
        assert_eq!(sys_info.server_version, "1.26.0-flux");

        let start_resp = client
            .start_workflow(StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "agent-run-001".to_string(),
                workflow_type: Some(WorkflowType {
                    name: "CodingAgentLoop".to_string(),
                }),
                task_queue: Some(TaskQueue {
                    name: "agent-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                input: Some(Payloads::from_single_bytes(b"{\"repo\":\"flux\"}".to_vec())),
                identity: "starter-1".to_string(),
                request_id: "req-1".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let trunk_run_id = start_resp.run_id.clone();
        assert_eq!(trunk_run_id.len(), 36);

        for step in 1..=8usize {
            let wft = client
                .poll_workflow_task(PollWorkflowTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(TaskQueue {
                        name: "agent-tq".to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    identity: "worker-1".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let cmd = deterministic_worker_decide_from_history(wft.history.as_ref().unwrap(), 15);
            client
                .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                    task_token: wft.task_token,
                    commands: vec![cmd],
                    identity: "worker-1".to_string(),
                    return_new_workflow_task: false,
                    namespace: "default".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();

            let act = client
                .poll_activity_task(PollActivityTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(TaskQueue {
                        name: "agent-tq".to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    identity: "worker-1".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(act.activity_id, step.to_string());
            client
                .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
                    task_token: act.task_token,
                    result: Some(Payloads::from_single_bytes(b"{\"ok\":true}".to_vec())),
                    identity: "worker-1".to_string(),
                    namespace: "default".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        let _abandoned_wft = client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(TaskQueue {
                    name: "agent-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "dying-worker-1".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        drop(client);

        let reclaimed = handle
            .advance_lease_clock_ms(DEFAULT_WFT_LEASE_MS + 500)
            .await;
        assert_eq!(reclaimed, 1);

        let mut worker2 = FluxTemporalClient::connect(endpoint).await.unwrap();
        for step in 9..=15usize {
            let wft = worker2
                .poll_workflow_task(PollWorkflowTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(TaskQueue {
                        name: "agent-tq".to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    identity: "worker-2".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let history = wft.history.as_ref().unwrap();
            // The abandoned task left `WorkflowTaskScheduled`, `WorkflowTaskStarted` and
            // `WorkflowTaskTimedOut` behind, as it does on Temporal.
            assert_eq!(history.events.len(), 1 + (step - 1) * 6 + 2 + 3);

            let cmd = deterministic_worker_decide_from_history(history, 15);
            worker2
                .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                    task_token: wft.task_token,
                    commands: vec![cmd],
                    identity: "worker-2".to_string(),
                    return_new_workflow_task: false,
                    namespace: "default".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();

            let act = worker2
                .poll_activity_task(PollActivityTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(TaskQueue {
                        name: "agent-tq".to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    identity: "worker-2".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(act.activity_id, step.to_string());
            worker2
                .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
                    task_token: act.task_token,
                    result: Some(Payloads::from_single_bytes(b"{\"ok\":true}".to_vec())),
                    identity: "worker-2".to_string(),
                    namespace: "default".to_string(),
                    ..Default::default()
                })
                .await
                .unwrap();

            if step == 10 {
                let fork_resp = worker2
                    .fork_workflow_execution(ForkWorkflowExecutionRequest {
                        namespace: "default".to_string(),
                        parent_execution: Some(WorkflowExecution {
                            workflow_id: "agent-run-001".to_string(),
                            run_id: trunk_run_id.clone(),
                        }),
                        branch_count: 16,
                        request_id: String::new(),
                        wake_sleeping_timers: false,
                    })
                    .await
                    .unwrap();
                assert_eq!(fork_resp.child_executions.len(), 16);
                let prune_resp = worker2
                    .prune_workflow_branches(PruneWorkflowBranchesRequest {
                        namespace: "default".to_string(),
                        executions_to_prune: fork_resp.child_executions,
                    })
                    .await
                    .unwrap();
                assert_eq!(prune_resp.pruned_count, 16);
            }
        }

        let final_wft = worker2
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(TaskQueue {
                    name: "agent-tq".to_string(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "worker-2".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let final_cmd =
            deterministic_worker_decide_from_history(final_wft.history.as_ref().unwrap(), 15);
        worker2
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: final_wft.task_token,
                commands: vec![final_cmd],
                identity: "worker-2".to_string(),
                return_new_workflow_task: false,
                namespace: "default".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();

        let full_hist = worker2
            .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                namespace: "default".to_string(),
                execution: Some(WorkflowExecution {
                    workflow_id: "agent-run-001".to_string(),
                    run_id: trunk_run_id,
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .history
            .unwrap();
        // 95 events of the run itself, and the `WorkflowTaskScheduled` / `Started` / `TimedOut`
        // of the task the dying worker abandoned.
        assert_eq!(full_hist.events.len(), 98);
        assert_eq!(
            full_hist.events.last().unwrap().event_type,
            EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
        );

        server_task.abort();
    }

    #[test]
    fn shm_spsc_turbo_ring_roundtrip() {
        let ring = ShmSpscRing::<TurboCommandFrame, 1024>::new_boxed();
        let frame = TurboCommandFrame {
            request_id: 99,
            op_code: 5,
            branch_count: 32,
            namespace_id: 1,
            root_exec_id: 0x1234,
            branch_id: 0,
            aux_id: 0,
            inline_len: 4,
            flags: 0,
            _reserved: 0,
            inline_payload: [0xAB; 72],
        };
        assert!(ring.try_push(frame));
        let popped = ring.try_pop().unwrap();
        assert_eq!(popped.request_id, 99);
        assert_eq!(popped.branch_count, 32);
        assert!(ring.try_pop().is_none());
    }

    #[test]
    fn issue17_legacy_zero_start_sector_cas_tickets_recover_and_preserve_tail() {
        use flux_io::{DmaBufferPool, HugeArena};
        use flux_wal::{
            compute_segment_genesis_mac, Blake3CasArena, CasTicket, SegmentedWal, SuperBlockData,
            SuperBlockStore, SUPERBLOCK_FILE_BYTES,
        };
        use flux_core::WAL_REC_WORKFLOW_STARTED;
        use flux_io::IoDriver;

        let mut sim = SimDriver::new(1717);
        let cfg = ShardConfig::default();
        let dir = PathBuf::from("/sim_legacy_cas");

        // Phase 1: Construct an on-disk store with 4 distinct 4 KiB CAS blobs at sectors 0, 1, 2, 3,
        // whose 40-byte WAL `CasTicket`s all have `start_sector == 0` (exact pre-fix layout where
        // `[32..40]` stored `u64` length `4096`, making upper 32 bits == 0!).
        let expected_blobs: Vec<Vec<u8>> = (0..4u8)
            .map(|i| vec![0xA0u8.wrapping_add(i * 7); 4096])
            .collect();
        {
            let mut arena = HugeArena::new(16 * 1024 * 1024).unwrap();
            let mut pool = DmaBufferPool::from_arena(&mut arena, 64);
            let sb_file = sim
                .open_segment(&dir.join("shard_0_r0.flux.sb"), SUPERBLOCK_FILE_BYTES)
                .unwrap();
            let wal_file_0 = sim
                .open_segment(&dir.join("shard_0_r0.flux.wal"), cfg.wal_segment_bytes)
                .unwrap();
            let wal_file_1 = sim
                .open_segment(&dir.join("shard_0_r0.flux.wal.1"), cfg.wal_segment_bytes)
                .unwrap();
            let cas_file = sim
                .open_segment(&dir.join("shard_0_r0.flux.cas"), cfg.cas_arena_bytes)
                .unwrap();
            sim.register_dma_pool(&pool).unwrap();

            let genesis = compute_segment_genesis_mac(cfg.cluster_id, 0, 0, 1);
            let sb = SuperBlockStore::open_or_init(
                &mut sim,
                &mut pool,
                sb_file,
                SuperBlockData {
                    sequence: 0,
                    cluster_id: cfg.cluster_id,
                    shard_id: 0,
                    voted_for: u32::MAX,
                    consensus_term: 1,
                    active_segment_id: 0,
                    _pad: 0,
                    segment_epoch: 1,
                    base_lsn: 0,
                    anchor_prev_mac: genesis,
                    last_log_term: 0,
                },
            )
            .unwrap();
            let mut cas =
                Blake3CasArena::new(&mut pool, cas_file, cfg.cas_arena_bytes, 256).unwrap();
            let (mut wal, _) = SegmentedWal::open_and_recover_dual(
                &mut sim,
                &mut pool,
                &sb,
                [wal_file_0, wal_file_1],
                cfg.wal_segment_bytes,
                |_, _, _| {},
            )
            .unwrap();

            for (idx, blob) in expected_blobs.iter().enumerate() {
                let real_ticket = cas.put_blob(&mut sim, &mut pool, blob).unwrap();
                assert_eq!(real_ticket.start_sector, idx as u32);
                // Force legacy `start_sector = 0` on ALL 4 tickets!
                let legacy_ticket = CasTicket {
                    blake3_256: real_ticket.blake3_256,
                    byte_len: 4096,
                    start_sector: 0,
                };
                let mut rec = [0u8; 72];
                rec[0..4].copy_from_slice(&1u32.to_le_bytes());
                rec[4..20].copy_from_slice(&((1000 + idx) as u128).to_le_bytes());
                rec[20..28].copy_from_slice(&99u64.to_le_bytes());
                rec[28..32].copy_from_slice(&40u32.to_le_bytes());
                rec[32..72].copy_from_slice(&legacy_ticket.to_bytes());
                wal.append_record_at_time(&mut pool, WAL_REC_WORKFLOW_STARTED, 1 | 4, 1_000, &rec)
                    .unwrap();
            }
            wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
            let mut cqes = [flux_io::IoCompletion {
                user_data: 0,
                result: 0,
            }; 4];
            let n = sim.flush_and_reap(1, &mut cqes).unwrap();
            for cqe in &cqes[..n] {
                let _ = wal.on_completion(*cqe, &mut sim, &mut pool).unwrap();
            }
        }

        // Phase 2: Reboot `ShardCore` on the legacy store, verify all 4 nonzero-offset legacy blobs
        // resolve bit-exact AND write 4 NEW 4 KiB blobs without overwriting sectors 0..3!
        sim.simulate_power_loss_reset();
        let new_blobs: Vec<Vec<u8>> = (0..4u8)
            .map(|i| vec![0x55u8.wrapping_add(i * 11); 4096])
            .collect();
        {
            let mut core = flux_core::ShardCore::boot(&mut sim, &dir, cfg, 2_000).unwrap();
            for (idx, exp) in expected_blobs.iter().enumerate() {
                let key = flux_core::ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: (1000 + idx) as u128,
                    branch_id: 0,
                };
                let slot = core.get_execution(&key).unwrap().clone();
                let mut ticket_opt = None;
                core.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                    if st.is_cas_ticket {
                        ticket_opt = CasTicket::from_bytes(st.payload_slice());
                    }
                });
                let ticket = ticket_opt.expect("legacy CAS ticket");
                assert_eq!(ticket.start_sector, 0);
                let got = core.read_cas_blob(&mut sim, &ticket).unwrap();
                assert_eq!(&got, exp, "legacy blob {idx} mismatch on first upgrade boot");
            }
            for (idx, nb) in new_blobs.iter().enumerate() {
                core.start_workflow(&mut sim, 1, (2000 + idx) as u128, 99, nb, 2_100)
                    .unwrap();
            }
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }

        // Phase 3: Reboot a SECOND time and verify ALL 8 (`4` legacy + `4` new) 4 KiB blobs match!
        sim.simulate_power_loss_reset();
        let mut core2 = flux_core::ShardCore::boot(&mut sim, &dir, cfg, 3_000).unwrap();
        for (idx, exp) in expected_blobs.iter().enumerate() {
            let key = flux_core::ExecutionKey {
                namespace_id: 1,
                root_exec_id: (1000 + idx) as u128,
                branch_id: 0,
            };
            let slot = core2.get_execution(&key).unwrap().clone();
            let mut ticket_opt = None;
            core2.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                if st.is_cas_ticket {
                    ticket_opt = CasTicket::from_bytes(st.payload_slice());
                }
            });
            let got = core2.read_cas_blob(&mut sim, &ticket_opt.unwrap()).unwrap();
            assert_eq!(&got, exp, "legacy blob {idx} overwritten after new writes!");
        }
        for (idx, exp) in new_blobs.iter().enumerate() {
            let key = flux_core::ExecutionKey {
                namespace_id: 1,
                root_exec_id: (2000 + idx) as u128,
                branch_id: 0,
            };
            let slot = core2.get_execution(&key).unwrap().clone();
            let mut ticket_opt = None;
            core2.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                if st.is_cas_ticket {
                    ticket_opt = CasTicket::from_bytes(st.payload_slice());
                }
            });
            let got = core2.read_cas_blob(&mut sim, &ticket_opt.unwrap()).unwrap();
            assert_eq!(&got, exp, "new blob {idx} mismatch after second reboot!");
        }
    }
}

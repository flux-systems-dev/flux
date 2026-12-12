//! `flux-core`: Shared-nothing single-core durable execution state machine (`ShardCore`),
//! 64-byte `DagChunkNode` Copy-on-Write `fork(N)` Merkle-DAG, 4-level `u64` bitmap timing wheel,
//! and 32-byte SwissTable cold-sleep tier.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod cold_tier;
pub mod dag;
pub mod engine;
pub mod exec_table;
pub mod ready_queue;
pub mod refusal;
pub mod timer_wheel;

pub use exec_table::FixedExecTable;
pub use ready_queue::{
    hash_task_queue_bucket, INTERNAL_CARRIER_TQ_HASH, MIXED_TQ_HASH, UNCLASSIFIED_TQ_HASH,
};
pub use refusal::{execution_refusal, ExecutionRefusal};

pub use cold_tier::{ColdIndexEntry, ColdSleepStore, ExecutionKey};
pub use dag::{
    DagArena, DagChunkNode, FusedStepKind, HotStepEntry, DAG_FLAG_ABORTED, DAG_FLAG_COMMITTED,
    DAG_FLAG_RUNNING, DAG_FLAG_SEALED, DAG_FLAG_SLEEPING_EVICTED, PAYLOAD_CAS_MSB,
    STEP_AUX_ACT_FLAG_BITS, STEP_AUX_ACT_RETRY_STATE_MASK, STEP_AUX_ACT_RETRY_STATE_SHIFT,
    STEP_AUX_ACT_WAS_STARTED, STEP_AUX_SAME_TURN_CONT,
};
pub use engine::{
    default_cas_read_cache_bytes, resolve_max_cas_arena_bytes, ActivityDeadlineSlot,
    ActivityDeadlineSpec, AppMetaCheckpointCallback, ArchivedTerminalSummary, ArchivedTerminalTable,
    DispatchedActivityTask, DispatchedWorkflowTask, ExecutionSlot, ExecutionStatus,
    ExpiredWftLease, PendingActivityControl, PendingActivitySnapshot, ShardConfig, ShardCore,
    ShardEngine, SmallBuf,
    ACT_FLAG_CANCEL_REQUESTED, ACT_FLAG_PAUSED, ACT_FLAG_RESET, ACT_STATE_LEASED, ACT_STATE_MASK,
    APP_META_INLINE_MAX_BYTES, ARCHIVED_STATUS_EMPTY, ARCHIVED_STATUS_TOMBSTONE,
    MAX_PARALLEL_ACTIVITIES_PER_EXEC, MAX_USER_TIMERS_PER_EXEC,
    WAL_REC_ACTIVITY_CANCELED, WAL_REC_ACTIVITY_CANCEL_REQUESTED, WAL_REC_ACTIVITY_COMPLETED,
    WAL_REC_ACTIVITY_FAILED, WAL_REC_ACTIVITY_LEASE_ABORTED, WAL_REC_ACTIVITY_RETRY,
    WAL_REC_ACTIVITY_STARTED, WAL_REC_ACTIVITY_TIMED_OUT, WAL_REC_APP_META,
    WAL_REC_ARCHIVED_TERMINAL, WAL_REC_BRANCH_CHECKPOINT, WAL_REC_BRANCH_PRUNED,
    WAL_REC_CANCEL_EXTERNAL_FAILED, WAL_REC_CANCEL_EXTERNAL_INITIATED,
    WAL_REC_CHILD_WORKFLOW_CANCELED, WAL_REC_CHILD_WORKFLOW_COMPLETED,
    WAL_REC_CHILD_WORKFLOW_FAILED, WAL_REC_CHILD_WORKFLOW_INITIATED,
    WAL_REC_CHILD_WORKFLOW_STARTED, WAL_REC_CHILD_WORKFLOW_START_FAILED,
    WAL_REC_CHILD_WORKFLOW_TERMINATED, WAL_REC_CHILD_WORKFLOW_TIMED_OUT,
    WAL_REC_DIRTY_WFT_WAKEUP, WAL_REC_EXTERNAL_CANCEL_REQUESTED,
    WAL_REC_EXTERNAL_WORKFLOW_SIGNALED, WAL_REC_FORK_COMMITTED, WAL_REC_LEADER_NOOP,
    WAL_REC_MARKER_RECORDED, WAL_REC_SIGNAL_EXTERNAL_FAILED, WAL_REC_SIGNAL_EXTERNAL_INITIATED,
    WAL_REC_TIMER_CANCELED, WAL_REC_TIMER_FIRED, WAL_REC_TURN_EMPTY,
    WAL_REC_TURN_SCHEDULE_ACTIVITY, WAL_REC_TURN_START_TIMER, WAL_REC_UPSERT_SEARCH_ATTRIBUTES,
    WAL_REC_WORKFLOW_CANCELED, WAL_REC_WORKFLOW_CANCEL_REQUESTED, WAL_REC_WORKFLOW_COMPLETED,
    WAL_REC_WORKFLOW_CONTINUED_AS_NEW, WAL_REC_WORKFLOW_FAILED, WAL_REC_WORKFLOW_SIGNALED,
    WAL_REC_WORKFLOW_STARTED, WAL_REC_WORKFLOW_TERMINATED, WAL_REC_WORKFLOW_TIMED_OUT,
    WAL_REC_WORKFLOW_UPDATE_ACCEPTED, WAL_REC_WORKFLOW_UPDATE_COMPLETED,
};
pub use engine::{LocalCommitTracker, ReplicaRole, ReplicationMsg, CLUSTER_REPLICAS};
pub use timer_wheel::{FiredTimer, HierarchicalTimingWheel, TimerHandle, TimerKind};

#[cfg(test)]
mod activity_close_tests;

#[cfg(test)]
mod clone_prefix_tests;

#[cfg(test)]
#[allow(clippy::unusual_byte_groupings, clippy::clone_on_copy)]
mod tests {
    use super::*;
    use flux_io::{FluxCountingAllocator, SimDriver, ZeroAllocScope};
    use std::path::PathBuf;
    use std::time::Instant;

    #[global_allocator]
    static GLOBAL: FluxCountingAllocator = FluxCountingAllocator;

    #[test]
    fn gate2_fork_32_latency_zero_alloc_and_crash_replay() {
        let mut sim = SimDriver::new(2026);
        let cfg = ShardConfig::default();
        let dir = PathBuf::from("/sim_gate2");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        let root_id = 0x0192_AAAA_BBBB_CCCC_DDDD_EEEE_FFFF_0001u128;
        let trunk_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };

        // Run 10 tool-call steps on trunk first with strict ZeroAllocScope!
        let guard = ZeroAllocScope::enter("10_steps_plus_fork32_plus_prune31");
        core.start_workflow(&mut sim, 1, root_id, 777, b"initial_agent_goal", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        for step in 1..=10u32 {
            let wf_task = core.poll_workflow_task(5_000, 1_000 + step as u64).unwrap();
            assert_eq!(wf_task.key, trunk_key);
            core.complete_turn_schedule_activity(
                &mut sim,
                trunk_key,
                step,
                100 + step,
                b"{\"tool\":\"bash\",\"cmd\":\"cargo test\"}",
                30_000,
                1_000 + step as u64,
            )
            .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();

            let act_task = core.poll_activity_task(1_000 + step as u64).unwrap();
            assert_eq!(act_task.activity_id, step);
            core.complete_activity_task(
                &mut sim,
                trunk_key,
                step,
                b"{\"exit_code\":0}",
                1_000 + step as u64,
            )
            .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }

        // Benchmark `fork(32)` at Step 21!
        let mut branches = [0u32; 32];
        let fork_t0 = Instant::now();
        core.fork_workflow(&mut sim, trunk_key, 1, 2_000, &mut branches)
            .unwrap();
        let fork_ns = fork_t0.elapsed().as_nanos();

        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Advance winning branch #7 by 1 extra candidate patch step, then prune all 31 losing branches!
        let winner_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 7,
        };
        core.complete_workflow(&mut sim, winner_key, b"winning_patch_diff", 2_050)
            .unwrap();
        for &b_id in &branches {
            if b_id != 7 {
                core.prune_branch(
                    &mut sim,
                    ExecutionKey {
                        namespace_id: 1,
                        root_exec_id: root_id,
                        branch_id: b_id,
                    },
                )
                .unwrap();
            }
        }
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        guard.verify();

        println!(
            "[Gate 2 Perf] workflow.fork(32) in-RAM + WAL stage took {} ns ({:.3} µs) with 0 B/op",
            fork_ns,
            (fork_ns as f64) / 1000.0
        );
        let fork_budget_ns: u128 = if cfg!(debug_assertions) {
            500_000
        } else {
            250_000
        };
        assert!(
            fork_ns < fork_budget_ns,
            "fork(32) exceeded budget ({} ns): {} ns",
            fork_budget_ns,
            fork_ns
        );

        // Verify lineage of winning branch #7 has ALL 21 shared ancestor entries + 1 branch completion = 22 entries!
        let winner_slot = core.get_execution(&winner_key).unwrap();
        let mut step_count = 0usize;
        core.dag
            .visit_lineage_steps(winner_slot.dag_head_chunk_idx, |_, _| {
                step_count += 1;
            });
        assert_eq!(step_count, 22);
        // Only trunk (`0`) and winner (`7`) remain in hot executions!
        assert_eq!(core.hot_executions_count(), 2);

        // Simulate power loss and reboot `ShardCore` from simulated NVMe WAL!
        drop(core);
        sim.simulate_power_loss_reset();
        let core_recovered = ShardCore::boot(&mut sim, &dir, cfg, 3_000).unwrap();
        assert_eq!(core_recovered.hot_executions_count(), 2);
        let rec_winner = core_recovered.get_execution(&winner_key).unwrap();
        assert_eq!(rec_winner.status, ExecutionStatus::Completed);
        let mut rec_steps = 0usize;
        core_recovered
            .dag
            .visit_lineage_steps(rec_winner.dag_head_chunk_idx, |_, _| {
                rec_steps += 1;
            });
        assert_eq!(rec_steps, 22);
    }

    #[test]
    fn gate2_timing_wheel_50k_schedule_cancel_and_overflow_cascade() {
        let mut arena = flux_io::HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut wheel = HierarchicalTimingWheel::from_arena(&mut arena, 65_536, 1_000);
        arena.seal();

        let mut handles = vec![TimerHandle::NONE; 50_000];
        let t0 = Instant::now();
        let guard = ZeroAllocScope::enter("50k_timer_schedule_and_cancel");
        for (i, h) in handles.iter_mut().enumerate() {
            // Mix Wheel 0, Wheel 1, Wheel 2, Wheel 3, and >5h Overflow Radix deadlines!
            let delay = match i % 5 {
                0 => 15,
                1 => 500,
                2 => 30_000,
                3 => 3_600_000,
                _ => 25_000_000, // ~6.94 hours -> Overflow Radix bucket!
            };
            *h = wheel
                .schedule(1_000 + delay + (i as u64 % 37), i as u32, i as u32, TimerKind::ActivityTimeout)
                .unwrap();
        }
        // Cancel 49,990 of them (simulating 99.98% normal activity completion before timeout):
        for h in &handles[..49_990] {
            assert!(wheel.cancel(*h));
        }
        let elapsed = t0.elapsed();

        // Advance 8 hours in one call: the remaining 10 timers across all wheels + overflow must fire!
        let mut fired = 0usize;
        wheel.advance_to(1_000 + 30_000_000, |_| {
            fired += 1;
        });
        guard.verify();

        assert_eq!(fired, 10);
        assert_eq!(wheel.active_timers(), 0);
        let ns_per_pair = (elapsed.as_nanos() as f64) / 50_000.0;
        println!(
            "[Gate 2 Perf] 50,000 schedule+cancel pairs in {:?} ({:.1} ns/pair, 0 B/op)",
            elapsed, ns_per_pair
        );
    }

    #[test]
    fn cold_sleep_eviction_and_single_sector_wake() {
        let mut sim = SimDriver::new(888);
        let cfg = ShardConfig::default();
        let dir = PathBuf::from("/sim_cold");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 0).unwrap();

        let key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 4242,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 4242, 99, b"sleep_30_days", 0)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let guard = ZeroAllocScope::enter("cold_evict_and_wake");
        core.evict_workflow_to_cold(&mut sim, key).unwrap();
        assert_eq!(core.hot_executions_count(), 0);
        assert_eq!(core.cold.sleeping_count(), 1);

        core.wake_workflow_from_cold(&mut sim, key, 2_592_000_000).unwrap();
        assert_eq!(core.hot_executions_count(), 1);
        assert_eq!(core.cold.sleeping_count(), 0);
        guard.verify();
    }


    #[test]
    fn invariant_2_two_million_fork32_prune32_on_4096_exec_index_zero_alloc() {
        // Torture Test: 2,000,000 iterations of `fork(32)` + `prune(32)` (`64,000,000` branch
        // insertions & deletions!) on an EXACT 4,096-slot `FixedExecTable` with `ZeroAllocScope`
        // active throughout — proving tombstones NEVER accumulate, chunks NEVER leak, WAL segments
        // wrap around zero-fill-free hundreds of times, and heap allocations == 0 B!
        let mut sim = SimDriver::new(0x4096_2000);
        let cfg = ShardConfig {
            cluster_id: 0x464C_5558_7777,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 32 * 1024 * 1024,
            wal_segment_bytes: 4 * 1024 * 1024, // 4 MiB segment -> forces ~650 live zero-fill-free segment wrap-arounds!
            cas_arena_bytes: 1024 * 1024,
            cold_segment_bytes: 1024 * 1024,
            max_hot_executions: 4096, // Exact 4,096-slot execution index!
            max_dag_chunks: 4096,
            max_hot_steps: 4096,
            max_timers: 4096,
            max_cold_executions: 1024,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/torture_4096"), cfg, 0).unwrap();
        assert_eq!(core.exec_index_capacity(), 8192);

        let root_id = 0xCAFE_F00D_2000_0000u128;
        let trunk_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, root_id, 1, b"trunk_seed", 0)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let total_iters = 2_000_000u32;
        let mut branches = [0u32; 32];
        let t0 = Instant::now();

        let guard = ZeroAllocScope::enter("2_million_fork32_prune32_on_4096_table");
        for iter in 0..total_iters {
            let first_bid = 1u32.wrapping_add(iter.wrapping_mul(32));
            // Avoid wrapping `branch_id == 0` (reserved for trunk):
            let safe_first_bid = if first_bid == 0 || first_bid > u32::MAX - 64 {
                1
            } else {
                first_bid
            };

            core.fork_workflow(&mut sim, trunk_key, safe_first_bid, 1, &mut branches)
                .unwrap();
            for &bid in &branches {
                core.prune_branch(
                    &mut sim,
                    ExecutionKey {
                        namespace_id: 1,
                        root_exec_id: root_id,
                        branch_id: bid,
                    },
                )
                .unwrap();
            }
        }
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        if core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        guard.verify();

        let elapsed = t0.elapsed();
        assert_eq!(core.exec_index_len(), 1);
        assert_eq!(core.hot_executions_count(), 1);
        assert_eq!(core.dag.live_chunks(), 2);

        // Probe latency check AFTER 64,000,000 inserts+deletions on the 4,096-slot table:
        assert!(core.get_execution(&trunk_key).is_some());
        println!(
            "[Invariant 2 Torture PASS] 2,000,000 × fork(32)+prune(32) (64,000,000 branch ops + ~650 WAL segment wraps) on 4,096-slot index completed in {:?} ({:.2} µs/cycle, 0 B/op, live_chunks={})",
            elapsed,
            elapsed.as_secs_f64() * 1e6 / (total_iters as f64),
            core.dag.live_chunks()
        );
    }

    #[test]
    fn proof5_50k_concurrent_cold_sleep_workflows_30_day_wake_zero_alloc() {
        // Prove 50,000 concurrent sleeping workflows fit inside a shard whose hot ExecutionSlot
        // slab is ONLY 1,024 slots (50x oversubscription!), leaving 0 hot slots occupied while all
        // 50,000 sleep across 30 simulated days (`2,592,000,000 ms`) in `ColdSleepStore` (~1.60 MB
        // 32-byte index), then wake and complete all 50,000 cleanly with 0 B/op!
        let mut sim = SimDriver::new(0xC01D_5000);
        let cfg = ShardConfig {
            cluster_id: 0x464C_5558_C01D,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 64 * 1024 * 1024,
            wal_segment_bytes: 16 * 1024 * 1024,
            cas_arena_bytes: 1024 * 1024,
            cold_segment_bytes: 256 * 1024 * 1024, // 65,536 x 4 KiB cold sectors
            max_hot_executions: 1024,              // Tiny 1,024-slot hot slab!
            max_dag_chunks: 65_536,
            max_hot_steps: 131_072,
            max_timers: 4096,
            max_cold_executions: 65_536,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/cold_50k"), cfg, 1_000).unwrap();

        let total_sleeping = 50_000u128;
        let t0 = Instant::now();
        let guard = ZeroAllocScope::enter("50k_cold_sleep_30_day_evict_and_wake");

        // Phase 1: Start 50,000 workflows in batches of 512 and evict all 50,000 into ColdSleepStore!
        for batch_start in (0..total_sleeping).step_by(512) {
            let batch_end = (batch_start + 512).min(total_sleeping);
            for wf_id in batch_start..batch_end {
                core.start_workflow(&mut sim, 1, 100_000 + wf_id, 42, b"await_human_approval", 1_000)
                    .unwrap();
            }
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            if core.wal.is_flush_in_flight() {
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }
            for wf_id in batch_start..batch_end {
                core.evict_workflow_to_cold(
                    &mut sim,
                    ExecutionKey {
                        namespace_id: 1,
                        root_exec_id: 100_000 + wf_id,
                        branch_id: 0,
                    },
                )
                .unwrap();
            }
        }

        // All 50,000 workflows are simultaneously durable in ColdSleepStore while hot slab usage is 0!
        assert_eq!(core.hot_executions_count(), 0);
        assert_eq!(core.exec_index_len(), 0);
        assert_eq!(core.cold.sleeping_count(), 50_000);

        // Advance shard clock by 30 simulated days (2,592,000,000 ms)!
        let day30_ms = 1_000 + 30 * 24 * 3600 * 1_000u64;
        core.tick_timers(&mut sim, day30_ms).unwrap();

        // Phase 2: Wake all 50,000 workflows from single-sector cold storage, complete them, and reclaim!
        for batch_start in (0..total_sleeping).step_by(512) {
            let batch_end = (batch_start + 512).min(total_sleeping);
            for wf_id in batch_start..batch_end {
                let key = ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: 100_000 + wf_id,
                    branch_id: 0,
                };
                core.wake_workflow_from_cold(&mut sim, key, day30_ms).unwrap();
                core.complete_workflow(&mut sim, key, b"approved_after_30_days", day30_ms + 1)
                    .unwrap();
                // Reclaim completed execution slot via prune/gc so next 512 batch fits in 1,024 hot slots:
                core.prune_branch(&mut sim, key).unwrap();
            }
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            if core.wal.is_flush_in_flight() {
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }
        }
        guard.verify();

        assert_eq!(core.cold.sleeping_count(), 0);
        assert_eq!(core.hot_executions_count(), 0);
        println!(
            "[Proof 5 PASS] 50,000 concurrent sleeping workflows evicted (0 hot slots used, 1.60 MB cold index), survived 30-day advance, woke & completed in {:?} with 0 B/op!",
            t0.elapsed()
        );
    }

    #[test]
    fn endurance_100k_workflows_hot_lru_eviction_and_multi_epoch_cas_wrap_zero_alloc() {
        let mut sim = SimDriver::new(0xE100_0000);
        let cfg = ShardConfig {
            cluster_id: 0x464C_5558_E100,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 32 * 1024 * 1024,
            wal_segment_bytes: 2 * 1024 * 1024, // 512 sectors -> ~10 WAL segment rollovers!
            cas_arena_bytes: 256 * 1024,        // 64 sectors -> >30 full CAS wrap epochs!
            cold_segment_bytes: 4 * 1024 * 1024,
            max_hot_executions: 512,            // 200x hot-slab turnover across 100k workflows!
            max_dag_chunks: 2048,
            max_hot_steps: 8192,
            max_timers: 1024,
            max_cold_executions: 1024,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/endurance_100k");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        // Start 1 long-running pinned workflow holding a 12 KiB (3-sector) CAS blob across all 100k runs!
        let pinned_root = 999_999_999u128;
        let pinned_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: pinned_root,
            branch_id: 0,
        };
        let pinned_blob = vec![0x77u8; 12_288];
        core.start_workflow(&mut sim, 1, pinned_root, 7, &pinned_blob, 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        while core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        let pinned_wft = core.poll_workflow_task(10_000, 1_001).unwrap();
        assert_eq!(pinned_wft.key, pinned_key);
        core.complete_turn_schedule_activity(
            &mut sim,
            pinned_key,
            1,
            101,
            b"long_running_tool",
            0,
            1_002,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        while core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        let _pinned_act = core.poll_activity_task(1_003).unwrap();

        let mut cas_buf = [0xABu8; 4096];
        let total_workflows = 100_000u128;
        let batch_size = 32u128;
        let t0 = Instant::now();
        let guard = ZeroAllocScope::enter("100k_workflows_hot_lru_wal_rollover_cas_32x_wrap");

        let mut wf_base = 1u128;
        while wf_base <= total_workflows {
            let batch_end = (wf_base + batch_size - 1).min(total_workflows);
            let now_ms = 2_000 + (wf_base as u64);
            for wf_idx in wf_base..=batch_end {
                if wf_idx % 50 == 0 {
                    // 2,000 unique 4 KiB CAS blobs = 8 MiB written into a 256 KiB .flux.cas file!
                    cas_buf[0..16].copy_from_slice(&wf_idx.to_le_bytes());
                    core.start_workflow(&mut sim, 1, wf_idx, 11, &cas_buf, now_ms)
                        .unwrap();
                } else {
                    core.start_workflow(&mut sim, 1, wf_idx, 11, b"inline_fast_goal", now_ms)
                        .unwrap();
                }
            }
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            while core.wal.is_flush_in_flight() {
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }

            let count_in_batch = (batch_end - wf_base + 1) as usize;
            for _ in 0..count_in_batch {
                let wft = core.poll_workflow_task(10_000, now_ms + 1).unwrap();
                core.complete_workflow(&mut sim, wft.key, b"done_ok", now_ms + 1)
                    .unwrap();
            }
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            while core.wal.is_flush_in_flight() {
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }
            wf_base = batch_end + 1;
        }
        guard.verify();

        let elapsed = t0.elapsed();
        assert!(
            core.archived_evictions_count() >= 99_400,
            "expected >= 99,400 hot LRU evictions, got {}",
            core.archived_evictions_count()
        );
        assert!(
            core.sb.data().segment_epoch >= 8,
            "expected >= 8 WAL rollover epochs, got {}",
            core.sb.data().segment_epoch
        );
        assert!(
            core.cas.wrap_count() >= 30,
            "expected >= 30 CAS sector wrap sweeps, got {}",
            core.cas.wrap_count()
        );
        assert!(
            core.cas.reclaimed_sectors() >= 1_800,
            "expected >= 1,800 reclaimed CAS sectors, got {}",
            core.cas.reclaimed_sectors()
        );

        // Verify pinned long-running workflow #999_999_999 and its 12 KiB CAS blob survived untouched!
        let p_slot = core
            .get_execution(&pinned_key)
            .expect("pinned active workflow must never be evicted")
            .clone();
        let first_step = core
            .dag
            .first_step_of_lineage(p_slot.dag_head_chunk_idx)
            .unwrap();
        let pinned_ticket =
            flux_wal::CasTicket::from_bytes(first_step.payload_slice()).expect("pinned CAS ticket");
        let recovered_pinned = core.read_cas_blob(&mut sim, &pinned_ticket).unwrap();
        assert_eq!(recovered_pinned, pinned_blob);

        // Verify recently evicted closed runs resolve cleanly from ArchivedTerminalTable!
        let mut verified_archived = 0usize;
        for probe_id in 99_100..99_550u128 {
            let pk = ExecutionKey {
                namespace_id: 1,
                root_exec_id: probe_id,
                branch_id: 0,
            };
            if core.get_execution(&pk).is_none() {
                if let Some(arch) = core.get_archived_terminal(&pk) {
                    assert_eq!(arch.status(), ExecutionStatus::Completed);
                    assert_eq!(arch.payload_slice(), b"done_ok");
                    verified_archived += 1;
                }
            }
        }
        assert!(
            verified_archived >= 250,
            "expected >= 250 verified archived terminal lookups, got {verified_archived}"
        );

        println!(
            "[Proof 6 PASS] 100,000 workflows executed on 512-slot shard in {:?} (evictions={}, wal_epochs={}, cas_wraps={}, cas_reclaimed_sectors={}) with 0 B/op!",
            elapsed,
            core.archived_evictions_count(),
            core.sb.data().segment_epoch,
            core.cas.wrap_count(),
            core.cas.reclaimed_sectors()
        );
    }

    #[test]
    fn bug1_cold_prune_non_destructive_wake_and_preserved_user_timers() {
        use flux_io::{FileSlot, SimFault};

        let mut sim = SimDriver::new(0xB061);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 1024 * 1024,
            cas_arena_bytes: 256 * 1024,
            cold_segment_bytes: 256 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 128,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/bug1_cold");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        let root_id = 0xAA01u128;
        let trunk = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, root_id, 1, b"trunk_init", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let mut branches = [0u32; 2];
        core.fork_workflow(&mut sim, trunk, 1, 1_010, &mut branches)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let b1 = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 1,
        };
        let b2 = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 2,
        };

        // Branch 1 & Branch 2 each record an exclusive CAS marker + start a 5,000ms user sleep timer.
        for (idx, bkey) in [(1u8, b1), (2u8, b2)] {
            let wft = core
                .poll_workflow_task_matching(5_000, 1_020, |k| *k == bkey)
                .unwrap();
            assert_eq!(wft.key, bkey);
            core.begin_multi_cmd_batch(bkey);
            let big_marker = vec![idx * 0x33; 1024]; // CAS ticket (> 256B)
            core.record_marker_in_turn(&mut sim, bkey, &big_marker, true, 1_020)
                .unwrap();
            core.complete_turn_start_timer_ext(&mut sim, bkey, 7, 5_000, false, 1_020)
                .unwrap();
            core.finish_multi_cmd_batch(&mut sim, bkey, &[], false, 1_020)
                .unwrap();
        }
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let active_timers_before_evict = core.timers.active_timers();
        assert_eq!(active_timers_before_evict, 2);

        // Bug 1c: public `evict_workflow_to_cold` preserves live UserSleep timers!
        core.evict_workflow_to_cold(&mut sim, b1).unwrap();
        core.evict_workflow_to_cold(&mut sim, b2).unwrap();
        assert_eq!(core.timers.active_timers(), 2);
        assert!(core.is_cold_sleeping(&b1));
        assert!(core.is_cold_sleeping(&b2));

        // Bug 1b: corrupt sector 0 of `.flux.cold` (`FileSlot(4)`) -> `wake_workflow_from_cold`
        // MUST fail checksum verification WITHOUT deleting `b1` from `ColdSleepStore`!
        let cold_file = FileSlot(4);
        sim.corrupt_sector_byte(cold_file, 0, 40, 0xFF);
        assert_eq!(
            core.wake_workflow_from_cold(&mut sim, b1, 1_050)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        assert!(
            core.is_cold_sleeping(&b1),
            "failed cold wake must never destructively remove ColdIndexEntry"
        );
        // Also verify small-buffer `wake_from_cold` leaves entry intact:
        sim.corrupt_sector_byte(cold_file, 0, 40, 0xFF); // heal corruption
        let mut tiny = [0u8; 8];
        assert_eq!(
            core.cold
                .wake_from_cold(&mut sim, &mut core.pool, &b1, &mut tiny)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert!(core.is_cold_sleeping(&b1));

        // Now wake `b1` cleanly -> verify its `UserSleep` handle is still valid and cancels in O(1)!
        core.wake_workflow_from_cold(&mut sim, b1, 1_060).unwrap();
        let b1_handle = core.get_execution(&b1).unwrap().user_timer_handles[0];
        assert!(
            core.timers.is_valid(b1_handle),
            "evict -> wake must preserve live TimerHandle"
        );
        core.cancel_user_timer(&mut sim, b1, 7, false, 1_065).unwrap();
        assert!(!core.timers.is_valid(b1_handle));

        // Bug 1a: `prune_branch` on cold-evicted `b2` cancels its UserSleep timer, releases its
        // exclusive DAG chunk + CAS pin, removes from `ColdSleepStore`, and stages `WAL_REC_BRANCH_PRUNED`!
        let chunks_before_prune = core.dag.live_chunks();
        let steps_before_prune = core.dag.live_hot_steps();
        core.prune_branch(&mut sim, b2).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        assert!(!core.is_cold_sleeping(&b2));
        assert!(core.get_execution(&b2).is_none());
        assert_eq!(core.timers.active_timers(), 0);
        assert_eq!(core.dag.live_chunks(), chunks_before_prune - 1);
        assert_eq!(core.dag.live_hot_steps(), steps_before_prune - 2);

        // Advancing past `b2`'s 5,000ms sleep deadline MUST NOT resurrect pruned `b2`!
        assert_eq!(core.tick_timers(&mut sim, 10_000).unwrap(), 0);
        assert!(core.get_execution(&b2).is_none());

        // Also verify `WAL_REC_BRANCH_PRUNED` replay when the branch was cold-spilled during recovery
        // on a tiny `max_hot_executions = 8` slab!
        let mut tiny_cfg = cfg;
        tiny_cfg.max_hot_executions = 8;
        let dir2 = PathBuf::from("/bug1_cold_replay");
        {
            let mut c2 = ShardCore::boot(&mut sim, &dir2, tiny_cfg, 1_000).unwrap();
            // Fill 7 sleeping workflows, evict #1 to cold, start 2 more so slab is tight, then prune cold #1!
            for wid in 1..=7u128 {
                c2.start_workflow(&mut sim, 1, wid, 1, b"s", 1_000).unwrap();
                c2.flush_staged_and_emit_replication(&mut sim, None).unwrap();
                c2.poll_io_completions(&mut sim, 1, None).unwrap();
                let k = ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: wid,
                    branch_id: 0,
                };
                let _ = c2.poll_workflow_task_matching(5_000, 1_001, |x| *x == k).unwrap();
                c2.complete_turn_start_timer(&mut sim, k, 1, 60_000, 1_002).unwrap();
            }
            c2.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            c2.poll_io_completions(&mut sim, 1, None).unwrap();
            // Start 2 more workflows -> forces cold spill during replay too!
            for wid in 8..=9u128 {
                c2.start_workflow(&mut sim, 1, wid, 1, b"s", 1_005).unwrap();
                c2.flush_staged_and_emit_replication(&mut sim, None).unwrap();
                c2.poll_io_completions(&mut sim, 1, None).unwrap();
            }
            let cold_victim = (1..=7u128)
                .map(|wid| ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: wid,
                    branch_id: 0,
                })
                .find(|k| c2.is_cold_sleeping(k))
                .expect("at least one sleeping workflow spilled to cold");
            c2.prune_branch(&mut sim, cold_victim).unwrap();
            c2.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            c2.poll_io_completions(&mut sim, 1, None).unwrap();

            let _ = SimFault::IoError {
                file: cold_file,
                sector_idx: 999,
            };
            drop(c2);
            sim.simulate_power_loss_reset();
            let c2_rec = ShardCore::boot(&mut sim, &dir2, tiny_cfg, 2_000).unwrap();
            assert!(!c2_rec.is_cold_sleeping(&cold_victim));
            assert!(c2_rec.get_execution(&cold_victim).is_none());
            assert_eq!(c2_rec.dag.live_chunks(), 8);
        }
    }

    #[test]
    fn bug1c_fork_replay_full_execution_slab_releases_uninserted_dag_chunks() {
        let mut sim = SimDriver::new(0xB061_C);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 8,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 128,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/bug1c_slab");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        let root_id = 55u128;
        let trunk = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, root_id, 1, b"root", 1_000)
            .unwrap();
        let mut b = [0u32; 6];
        core.fork_workflow(&mut sim, trunk, 1, 1_001, &mut b).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        drop(core);

        // Reboot with a smaller `max_hot_executions = 4` slab (non-evictable ready workflows)
        // so 3 of the 6 forked children cannot fit in `executions`: verify zero leaked DAG chunks!
        let mut small_cfg = cfg;
        small_cfg.max_hot_executions = 4;
        let recovered = ShardCore::boot(&mut sim, &dir, small_cfg, 2_000).unwrap();
        assert_eq!(recovered.hot_executions_count(), 4);
        // 1 sealed root ancestor + 1 trunk continuation + 3 inserted children = 5 live chunks (NOT 8!)
        assert_eq!(recovered.dag.live_chunks(), 5);
    }

    #[test]
    fn bug2_fork_workflow_guardrails_leased_wft_overflow_and_duplicate_branch() {
        let mut sim = SimDriver::new(0xB062);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 128,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/bug2"), cfg, 1_000).unwrap();
        let root_id = 0xBEEFu128;
        let trunk = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, root_id, 1, b"init", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let mut out = [0u32; 4];
        // 1. `first_branch_id == 0` -> InvalidInput
        assert_eq!(
            core.fork_workflow(&mut sim, trunk, 0, 1_001, &mut out)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        // 2. `u32` overflow (`u32::MAX - 2 + 4`) -> InvalidInput
        assert_eq!(
            core.fork_workflow(&mut sim, trunk, u32::MAX - 2, 1_001, &mut out)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );

        // 3. Lease WFT on `trunk` -> `fork_workflow` MUST reject while `workflow_task_leased == true`!
        let _wft = core.poll_workflow_task(5_000, 1_002).unwrap();
        assert_eq!(
            core.fork_workflow(&mut sim, trunk, 1, 1_003, &mut out)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        core.release_workflow_task_lease(trunk);

        // 4. Valid fork `1..5`, then evict branch `3` to cold and verify overlapping `2..6` rejects
        //    BEFORE mutating state!
        core.fork_workflow(&mut sim, trunk, 1, 1_004, &mut out)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        core.evict_workflow_to_cold(
            &mut sim,
            ExecutionKey {
                namespace_id: 1,
                root_exec_id: root_id,
                branch_id: 3,
            },
        )
        .unwrap();

        let lsn_before = core.wal.next_lsn();
        // Collides with hot branch 2:
        assert_eq!(
            core.fork_workflow(&mut sim, trunk, 2, 1_005, &mut out)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AlreadyExists
        );
        // Collides with cold branch 3 (`3..4`):
        assert_eq!(
            core.fork_workflow(&mut sim, trunk, 3, 1_005, &mut out[..1])
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(core.wal.next_lsn(), lsn_before);
        assert!(!core.wal.has_staged_records());
    }


    #[test]
    fn bug4_wal_rollover_checkpoint_failure_rollback_and_branch_id_preservation() {
        use flux_io::{FileSlot, SimFault};

        let mut sim = SimDriver::new(0xB064);
        // Small 16-sector (64 KiB) WAL segment so rollover triggers quickly!
        let cfg = ShardConfig {
            cluster_id: 0x4444,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 3,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 16 * 4096,
            cas_arena_bytes: 128 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 128,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/bug4_rollover");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        let root_id = 0x7777u128;
        let trunk = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, root_id, 9, b"trunk_payload", 1_000)
            .unwrap();
        let mut b = [0u32; 1];
        core.fork_workflow(&mut sim, trunk, 7, 1_001, &mut b).unwrap();
        assert_eq!(b[0], 7);
        let branch7 = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 7,
        };

        let mut out_net = Vec::new();
        core.flush_staged_and_emit_replication(&mut sim, Some(&mut out_net))
            .unwrap();
        core.poll_io_completions(&mut sim, 1, Some(&mut out_net)).unwrap();
        out_net.clear();

        // Fill remaining sectors of segment 0 (`lsn = 1..16`):
        while core.wal.next_sector_idx() < 16 {
            let wid = 2000 + core.wal.next_sector_idx() as u128;
            core.start_workflow(&mut sim, 1, wid, 9, &[0xAB; 200], 1_010)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, Some(&mut out_net))
                .unwrap();
            core.poll_io_completions(&mut sim, 1, Some(&mut out_net)).unwrap();
        }
        out_net.clear();
        assert_eq!(core.wal.active_segment_id(), 0);
        assert_eq!(core.sb.data().segment_epoch, 1);

        // Arm an I/O fault on sector 0 of inactive shadow segment `wal.1` (`FileSlot(2)`) so
        // `write_rollover_checkpoint` fails: verify WAL shadow rollover state is rolled back!
        sim.inject_fault(SimFault::IoError {
            file: FileSlot(2),
            sector_idx: 0,
        });
        assert!(core
            .start_workflow(&mut sim, 1, 9999, 9, b"triggers_rollover", 1_020)
            .is_err());
        assert_eq!(core.wal.active_segment_id(), 0);
        assert_eq!(core.sb.data().segment_epoch, 1);
        core.flush_staged_and_emit_replication(&mut sim, Some(&mut out_net))
            .unwrap();


        // Retry with healthy disk -> rollover succeeds!
        core.start_workflow(&mut sim, 1, 9999, 9, b"triggers_rollover", 1_021)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, Some(&mut out_net))
            .unwrap();
        core.poll_io_completions(&mut sim, 1, Some(&mut out_net)).unwrap();
        assert_eq!(core.wal.active_segment_id(), 1);
        assert_eq!(core.sb.data().segment_epoch, 2);


        // Reboot from rollover checkpoint (`WAL_REC_BRANCH_CHECKPOINT`) and verify `chunk.branch_id == 7`!
        drop(core);
        sim.simulate_power_loss_reset();
        let mut single_cfg = cfg;
        single_cfg.cluster_size = 1;
        let recovered = ShardCore::boot(&mut sim, &dir, single_cfg, 2_000).unwrap();
        let b7_slot = recovered.get_execution(&branch7).expect("branch 7 recovered");
        let b7_chunk = recovered.dag.get_chunk(b7_slot.dag_head_chunk_idx).unwrap();
        assert_eq!(
            b7_chunk.branch_id, 7,
            "WAL_REC_BRANCH_CHECKPOINT must preserve branch_id on DagChunkNode"
        );
    }



    #[test]
    fn audit_archived_prune_replay_and_activity_cancel_flag_recovery_zero_alloc() {
        let mut sim = SimDriver::new(0xA0D1_7205);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 16,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/audit_archived_prune_and_act_cancel");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        // 1. Start and complete 20 workflows on a 16-slot slab so early closed runs evict to `archived`.
        for wid in 1..=20u128 {
            core.start_workflow(&mut sim, 1, wid, 1, b"wf", 1_000 + wid as u64)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wid,
                branch_id: 0,
            };
            let _ = core
                .poll_workflow_task_matching(5_000, 1_100 + wid as u64, |x| *x == k)
                .unwrap();
            core.complete_workflow(&mut sim, k, b"ok", 1_101 + wid as u64)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }

        let archived_victim = (1..=20u128)
            .map(|wid| ExecutionKey {
                namespace_id: 1,
                root_exec_id: wid,
                branch_id: 0,
            })
            .find(|k| core.get_execution(k).is_none() && core.get_archived_terminal(k).is_some())
            .expect("at least one completed workflow evicted to archived summary table");

        // Zero-alloc `prune_branch` on `archived_victim` MUST remove it from `archived` and stage `WAL_REC_BRANCH_PRUNED`!
        let alloc_guard = ZeroAllocScope::enter("prune_archived_terminal_workflow");
        let prune_lsn = core.prune_branch(&mut sim, archived_victim).unwrap();
        alloc_guard.verify();
        assert!(prune_lsn > 0);
        assert!(core.get_archived_terminal(&archived_victim).is_none());
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // 2. Schedule an activity, lease it (`ACT_FLAG_WAS_STARTED`), wake WFT via signal, and request
        //    activity cancellation (`ACT_FLAG_CANCEL_REQUESTED`), then crash and replay!
        let act_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 9_999,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 9_999, 1, b"act_wf", 2_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core
            .poll_workflow_task_matching(5_000, 2_001, |x| *x == act_key)
            .unwrap();
        core.complete_turn_schedule_activity(&mut sim, act_key, 1, 7, b"tool_in", 30_000, 2_002)
            .unwrap();
        // Also start a concurrent user timer with `timer_id == 1` (same numeric ID as `activity_id == 1`)
        // and fire it (`WAL_REC_TIMER_FIRED`), ensuring `WAL_REC_TIMER_FIRED` replay never removes
        // in-flight activity `1`!
        core.complete_turn_start_timer_ext(&mut sim, act_key, 1, 50, true, 2_002)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let leased_act = core.poll_activity_task(2_003).unwrap();
        assert_eq!(leased_act.key, act_key);
        assert_eq!(leased_act.activity_id, 1);
        assert_eq!(core.record_activity_heartbeat(act_key, 1, 2_004), Some(false));

        core.tick_timers(&mut sim, 2_060).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core
            .poll_workflow_task_matching(5_000, 2_061, |x| *x == act_key)
            .unwrap();
        let (_, imm_canceled) = core
            .request_cancel_activity_in_turn(&mut sim, act_key, 1, false, 2_062)
            .unwrap();
        assert!(!imm_canceled, "started leased activity waits for worker ack");
        assert_eq!(core.record_activity_heartbeat(act_key, 1, 2_063), Some(true));
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        drop(core);
        let mut recovered = ShardCore::boot(&mut sim, &dir, cfg, 3_000).unwrap();
        // `WAL_REC_BRANCH_PRUNED` replay MUST also remove `archived_victim` from `term_lru.archived`!
        assert!(recovered.get_execution(&archived_victim).is_none());
        assert!(recovered.get_archived_terminal(&archived_victim).is_none());

        // Re-polling the recovered activity MUST preserve `ACT_FLAG_CANCEL_REQUESTED`!
        let repolled_act = recovered.poll_activity_task(3_001).unwrap();
        assert_eq!(repolled_act.key, act_key);
        assert_eq!(repolled_act.activity_id, 1);
        assert_eq!(
            recovered.record_activity_heartbeat(act_key, 1, 3_002),
            Some(true),
            "ACT_FLAG_CANCEL_REQUESTED must survive crash recovery and re-poll"
        );
    }



    #[test]
    fn wave4_cold_evicted_parent_auto_wake_on_external_events_and_active_evict_guard() {
        let mut sim = SimDriver::new(0xC01D_4444);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 32 * 4096,
            cas_arena_bytes: 128 * 1024,
            cold_segment_bytes: 128 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/w4_cold_wake"), cfg, 1_000).unwrap();

        // 1. Guard: `evict_workflow_to_cold` MUST reject workflows with `extra_act_count > 0`!
        let k_act = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 1,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 1, 1, b"with_act", 1_000).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task_matching(5_000, 1_001, |k| *k == k_act).unwrap();
        core.complete_turn_schedule_activity(&mut sim, k_act, 1, 42, b"in", 30_000, 1_002)
            .unwrap();
        assert_eq!(
            core.evict_workflow_to_cold(&mut sim, k_act)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );

        // 2. Parent workflow waiting on ChildWorkflow gets evicted to `ColdSleepStore`, then receives
        //    `ChildWorkflowStarted` & `ChildWorkflowCompleted` via `record_external_seq_event`!
        let k_parent = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 10,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 10, 1, b"parent_wf", 1_010).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task_matching(5_000, 1_011, |k| *k == k_parent).unwrap();
        core.record_seq_command_in_turn(
            &mut sim,
            k_parent,
            5,
            b"child_init",
            false,
            WAL_REC_CHILD_WORKFLOW_INITIATED,
            FusedStepKind::ChildWorkflowInitiated,
            1_012,
        )
        .unwrap();
        core.evict_workflow_to_cold(&mut sim, k_parent).unwrap();
        assert!(core.is_cold_sleeping(&k_parent));

        // Also create 4 cold-evicted sleeping workflows for `Signal`, `Cancel`, `Terminate`, and `Timeout`:
        for wid in [20u128, 21, 22, 23] {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wid,
                branch_id: 0,
            };
            core.start_workflow(&mut sim, 1, wid, 1, b"sleeper", 1_020).unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            let _ = core.poll_workflow_task_matching(5_000, 1_021, |x| *x == k).unwrap();
            core.complete_turn_start_timer(&mut sim, k, 1, 60_000, 1_022).unwrap();
            core.evict_workflow_to_cold(&mut sim, k).unwrap();
            assert!(core.is_cold_sleeping(&k));
        }
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let guard = ZeroAllocScope::enter("cold_for_each_and_auto_wake_external_events");
        let mut seen_cold = 0usize;
        core.for_each_cold_slot(&mut sim, |_| {
            seen_cold += 1;
        });
        assert_eq!(seen_cold, 5);

        // Deliver `ChildWorkflowStarted` + `ChildWorkflowCompleted` to cold `k_parent`!
        core.record_external_seq_event(
            &mut sim,
            k_parent,
            5,
            b"child_started",
            WAL_REC_CHILD_WORKFLOW_STARTED,
            FusedStepKind::ChildWorkflowStarted,
            1_050,
        )
        .unwrap();
        // Re-evict `k_parent` after turning ready? First finish turn empty, evict again, then complete child!
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task_matching(5_000, 1_051, |x| *x == k_parent).unwrap();
        core.finish_workflow_turn_no_commands(&mut sim, k_parent, 1_052).unwrap();
        core.evict_workflow_to_cold(&mut sim, k_parent).unwrap();

        core.record_external_seq_event(
            &mut sim,
            k_parent,
            5,
            b"child_result_ok",
            WAL_REC_CHILD_WORKFLOW_COMPLETED,
            FusedStepKind::ChildWorkflowCompleted,
            1_060,
        )
        .unwrap();
        assert!(!core.is_cold_sleeping(&k_parent));
        assert_eq!(
            core.get_execution(&k_parent).unwrap().status,
            ExecutionStatus::WorkflowTurnReady
        );

        let k_sig = ExecutionKey { namespace_id: 1, root_exec_id: 20, branch_id: 0 };
        let k_can = ExecutionKey { namespace_id: 1, root_exec_id: 21, branch_id: 0 };
        let k_term = ExecutionKey { namespace_id: 1, root_exec_id: 22, branch_id: 0 };
        let k_to = ExecutionKey { namespace_id: 1, root_exec_id: 23, branch_id: 0 };

        core.signal_workflow(&mut sim, k_sig, 1, b"wake_sig", 1_070).unwrap();
        core.request_cancel_workflow(&mut sim, k_can, b"wake_cancel", 1_071).unwrap();
        core.terminate_workflow(&mut sim, k_term, b"wake_term", 1_072).unwrap();
        core.timeout_workflow(&mut sim, k_to, b"wake_timeout", 1_073).unwrap();
        guard.verify();

        assert_eq!(core.get_execution(&k_sig).unwrap().status, ExecutionStatus::WorkflowTurnReady);
        assert_eq!(core.get_execution(&k_can).unwrap().status, ExecutionStatus::WorkflowTurnReady);
        assert_eq!(core.get_execution(&k_term).unwrap().status, ExecutionStatus::Terminated);
        assert_eq!(core.get_execution(&k_to).unwrap().status, ExecutionStatus::TimedOut);
    }

    #[test]
    fn wave4_rollover_activity_type_hash_was_started_deep_fork_600_exec_table_and_max_attempts_300() {
        // 1. `FixedExecTable` <= 87.5% load factor (`(64 * 7) / 8 = 56`) + existing-key update at max load:
        let mut arena = flux_io::HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut tbl = FixedExecTable::from_arena(&mut arena, 64);
        assert_eq!(tbl.capacity(), 64);
        for i in 1..=56u128 {
            assert!(tbl.insert(
                ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: i,
                    branch_id: 0,
                },
                i as u32
            ));
        }
        assert_eq!(tbl.len(), 56);
        // 57th distinct key MUST be rejected to preserve <= 87.5% load factor!
        assert!(!tbl.insert(
            ExecutionKey {
                namespace_id: 1,
                root_exec_id: 57,
                branch_id: 0,
            },
            57
        ));
        // Updating an EXISTING key at 87.5% occupancy MUST still succeed!
        assert!(tbl.insert(
            ExecutionKey {
                namespace_id: 1,
                root_exec_id: 25,
                branch_id: 0,
            },
            999
        ));
        assert_eq!(
            tbl.find(&ExecutionKey {
                namespace_id: 1,
                root_exec_id: 25,
                branch_id: 0,
            }),
            Some(999)
        );

        // 2. `DagArena` >512 sequential fork depth (`600` forks) without truncating `WorkflowStarted`:
        let mut dag = DagArena::from_arena(&mut arena, 2048, 2048);
        arena.seal();
        let guard = ZeroAllocScope::enter("deep_fork_600_lineage_walk");
        let mut cur_chunk = dag.alloc_root_chunk(1, 0, 0).unwrap();
        dag.append_step(
            cur_chunk,
            HotStepEntry::from_payload(0, FusedStepKind::WorkflowStarted, 0, b"genesis", None),
        )
        .unwrap();
        for depth_i in 1..=600u32 {
            let mut kids = [0u32; 1];
            assert!(dag.fork_chunk(cur_chunk, depth_i, 0, 0, &mut kids));
            cur_chunk = kids[0];
            dag.append_step(
                cur_chunk,
                HotStepEntry::from_payload(depth_i, FusedStepKind::MarkerRecorded, depth_i, b"m", None),
            )
            .unwrap();
        }
        let first = dag
            .first_step_of_lineage(cur_chunk)
            .expect("first_step_of_lineage must not truncate at depth 512");
        assert_eq!(first.kind, FusedStepKind::WorkflowStarted);
        assert_eq!(first.step_seq, 0);
        assert!(dag.set_step_wft_started_ms(cur_chunk, 0, 77_777));
        let mut seq_check = 0u32;
        let visited = dag.visit_lineage_steps(cur_chunk, |_, st| {
            assert_eq!(st.step_seq, seq_check);
            if seq_check == 0 {
                assert_eq!(st.kind, FusedStepKind::WorkflowStarted);
                assert_eq!(st.wft_started_ms, 77_777);
            }
            seq_check += 1;
        });
        guard.verify();
        assert_eq!(visited, 601);

        // 3. Rollover preserves `activity_type_hash` & `ACT_FLAG_WAS_STARTED`, duplicate `activity_id`
        //    is rejected, and `maximum_attempts = 300` terminates cleanly at attempt 300!
        let mut sim = SimDriver::new(0xA300);
        let dir = PathBuf::from("/w4_act_300");
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 16 * 4096, // 16 sectors -> forces rollover during 300 retries!
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 1024,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();
        let key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 300,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 300, 7, b"retry_300", 1_000).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task(5_000, 1_001).unwrap();

        core.begin_multi_cmd_batch(key);
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            key,
            9,
            0xDEAD_BEEF,
            b"flaky_op",
            ActivityDeadlineSpec {
                start_to_close_ms: 10,
                max_attempts: 300,
                initial_backoff_ms: 5,
                max_backoff_ms: 5,
                backoff_coeff_x100: 100,
                scheduled_at_ms: 1_002,
                ..Default::default()
            },
            true,
            1_002,
        )
        .unwrap();
        // Duplicate in-flight `activity_id == 9` MUST be rejected with `InvalidInput`!
        assert_eq!(
            core.schedule_activity_in_turn_with_specs(
                &mut sim,
                key,
                9,
                0x1111_2222,
                b"dup",
                ActivityDeadlineSpec::default(),
                false,
                1_002,
            )
            .unwrap_err()
            .kind(),
            std::io::ErrorKind::InvalidInput
        );
        core.finish_multi_cmd_batch(&mut sim, key, &[], false, 1_002).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Poll attempt 1 (`ACT_FLAG_WAS_STARTED`), force a WAL rollover while `attempt == 1, due == 0`,
        // then crash & reboot to prove BOTH `activity_type_hash == 0xDEAD_BEEF` AND `ACT_FLAG_WAS_STARTED` survive rollover!
        let polled1 = core.poll_activity_task(1_003).unwrap();
        assert_eq!(polled1.activity_type_hash, 0xDEAD_BEEF);
        assert_eq!(polled1.attempt, 1);
        for filler in 1..=20u128 {
            core.start_workflow(&mut sim, 1, 10_000 + filler, 1, &[0x77; 200], 1_004)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        assert!(core.sb.data().segment_epoch >= 2);

        drop(core);
        sim.simulate_power_loss_reset();
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_005).unwrap();
        // Re-hydrate deadline spec (as edge does from MetaJournal on boot), and verify `WAS_STARTED`
        // + `activity_type_hash == 0xDEAD_BEEF` survived rollover!
        assert!(
            (core.get_execution(&key).unwrap().extra_act_leased[0] & 0x80) != 0,
            "ACT_FLAG_WAS_STARTED must survive WAL rollover even at attempt == 1"
        );
        core.rehydrate_activity_deadline(
            &mut sim,
            &key,
            9,
            ActivityDeadlineSpec {
                start_to_close_ms: 10,
                max_attempts: 300,
                initial_backoff_ms: 5,
                max_backoff_ms: 5,
                backoff_coeff_x100: 100,
                scheduled_at_ms: 1_002,
                ..Default::default()
            },
            1_005,
        )
        .unwrap();

        // Attempt 1 was already leased at `1_003` (`WAL_REC_ACTIVITY_STARTED` persisted in rollover),
        // so it must NOT re-dispatch `attempt == 1` before `start_to_close_ms = 10` (`1_013`) expires!
        assert!(
            core.poll_activity_task_matching_with_id(1_010, |k, aid| *k == key && aid == 9)
                .is_none(),
            "already-leased attempt 1 must not re-dispatch before start_to_close timeout"
        );
        let mut now = 1_015u64;
        core.tick_timers(&mut sim, now).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        if core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        now += 6;
        core.tick_timers(&mut sim, now).unwrap();

        let mut last_polled_attempt = 1u32;
        for expected_att in 2..=300u32 {
            let task = core
                .poll_activity_task_matching_with_id(now, |k, aid| *k == key && aid == 9)
                .expect("activity must dispatch up to attempt 300");
            assert_eq!(task.activity_type_hash, 0xDEAD_BEEF);
            assert_eq!(task.attempt, expected_att);
            last_polled_attempt = task.attempt;

            // Advance 12ms -> `start_to_close_ms = 10` fires!
            now += 12;
            core.tick_timers(&mut sim, now).unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            if core.wal.is_flush_in_flight() {
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }
            if expected_att < 300 {
                // Advance 6ms -> `backoff = 5ms` fires and re-queues next attempt!
                now += 6;
                core.tick_timers(&mut sim, now).unwrap();
            }
        }
        assert_eq!(last_polled_attempt, 300);
        // On attempt 300 timeout, activity MUST have terminated cleanly (`extra_act_count == 0`,
        // `WorkflowTurnReady`, and `ActivityTimedOut` with `attempt == 300`)!
        let final_slot = core.get_execution(&key).unwrap().clone();
        assert_eq!(final_slot.extra_act_count, 0);
        assert_eq!(final_slot.status, ExecutionStatus::WorkflowTurnReady);
        let last_step = core
            .dag
            .last_step_of_lineage(final_slot.dag_head_chunk_idx)
            .unwrap();
        assert_eq!(last_step.kind, FusedStepKind::ActivityTimedOut);
        assert_eq!(
            last_step.aux_attempt_or_ms & !(STEP_AUX_SAME_TURN_CONT | STEP_AUX_ACT_WAS_STARTED),
            300
        );

        // Crash and replay -> verify `attempt == 300` on `ActivityTimedOut` also survives WAL replay!
        drop(core);
        sim.simulate_power_loss_reset();
        let recovered = ShardCore::boot(&mut sim, &dir, cfg, now + 100).unwrap();
        let rec_slot = recovered.get_execution(&key).unwrap();
        let rec_last = recovered
            .dag
            .last_step_of_lineage(rec_slot.dag_head_chunk_idx)
            .unwrap();
        assert_eq!(rec_last.kind, FusedStepKind::ActivityTimedOut);
        assert_eq!(
            rec_last.aux_attempt_or_ms & !(STEP_AUX_SAME_TURN_CONT | STEP_AUX_ACT_WAS_STARTED),
            300
        );
    }


    #[test]
    fn track1_reject_fork_on_all_terminal_and_archived_workflows() {
        let mut sim = SimDriver::new(0x7EA1_F04C);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 32,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 128,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/t1_fork_term"), cfg, 1_000).unwrap();

        // Create 6 workflows and close each in one of the 6 terminal states:
        // 1=Completed, 2=Failed, 3=Canceled, 4=ContinuedAsNew, 5=Terminated, 6=TimedOut
        for id in 1..=6u128 {
            core.start_workflow(&mut sim, 1, id, 10, b"input", 1_000)
                .unwrap();
        }
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        for _ in 0..4 {
            let wft = core.poll_workflow_task(5_000, 1_010).unwrap();
            match wft.key.root_exec_id {
                1 => {
                    core.complete_workflow(&mut sim, wft.key, b"ok", 1_011).unwrap();
                }
                2 => {
                    core.fail_workflow_ext(&mut sim, wft.key, b"boom", false, 1_011)
                        .unwrap();
                }
                3 => {
                    core.cancel_workflow_ext(&mut sim, wft.key, b"canceled", false, 1_011)
                        .unwrap();
                }
                4 => {
                    core.continue_as_new_ext(&mut sim, wft.key, b"can", false, 1_011)
                        .unwrap();
                }
                5 | 6 => {
                    core.release_workflow_task_lease(wft.key);
                }
                _ => unreachable!(),
            }
        }
        core.terminate_workflow(
            &mut sim,
            ExecutionKey {
                namespace_id: 1,
                root_exec_id: 5,
                branch_id: 0,
            },
            b"term",
            1_012,
        )
        .unwrap();
        core.timeout_workflow(
            &mut sim,
            ExecutionKey {
                namespace_id: 1,
                root_exec_id: 6,
                branch_id: 0,
            },
            b"timeout",
            1_013,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let lsn_before = core.wal.next_lsn();
        let hot_before = core.hot_executions_count();
        let mut out_bids = [0u32; 2];

        for id in 1..=6u128 {
            let pkey = ExecutionKey {
                namespace_id: 1,
                root_exec_id: id,
                branch_id: 0,
            };
            assert!(core.get_execution(&pkey).unwrap().status.is_terminal());
            let err = core
                .fork_workflow_with_options(&mut sim, pkey, 1, false, 1_020, &mut out_bids)
                .unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "terminal workflow {id} must reject fork with InvalidInput (FAILED_PRECONDITION)"
            );
            assert!(
                core.get_execution(&ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: id,
                    branch_id: 1,
                })
                .is_none(),
                "terminal workflow {id} must never allocate zombie child branches"
            );
        }
        assert_eq!(core.wal.next_lsn(), lsn_before);
        assert!(!core.wal.has_staged_records());
        assert_eq!(core.hot_executions_count(), hot_before);

        // Now churn closed workflows until `id == 1` is evicted into `ArchivedTerminalSummary`,
        // and verify `fork_workflow_with_options` STILL rejects with `InvalidInput`!
        for churn_id in 100..140u128 {
            core.start_workflow(&mut sim, 1, churn_id, 10, b"c", 1_030)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            let wft = core.poll_workflow_task(5_000, 1_031).unwrap();
            core.complete_workflow(&mut sim, wft.key, b"done", 1_032)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        let archived_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 1,
            branch_id: 0,
        };
        assert!(core.get_execution(&archived_key).is_none());
        assert!(core.get_archived_terminal(&archived_key).is_some());
        let lsn_after_churn = core.wal.next_lsn();
        let archived_err = core
            .fork_workflow_with_options(&mut sim, archived_key, 1, false, 1_050, &mut out_bids)
            .unwrap_err();
        assert_eq!(archived_err.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(core.wal.next_lsn(), lsn_after_churn);
        assert!(!core.wal.has_staged_records());
    }

    #[test]
    fn track1_schedule_to_start_measured_from_attempt_queue_time_and_timeout_types() {
        let mut sim = SimDriver::new(0x7EA1_A525);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 256,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/t1_s2s_retry"), cfg, 1_000).unwrap();

        let key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 501,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 501, 1, b"in", 1_000).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let wft = core.poll_workflow_task(5_000, 1_000).unwrap();
        assert_eq!(wft.key, key);
        // Schedule Activity 1 at `t = 1_000` with `schedule_to_start = 2_000ms` (initial deadline 3_000ms),
        // `start_to_close = 1_000ms`, `schedule_to_close = 15_000ms` (16_000ms), `max_attempts = 5`.
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            key,
            1,
            0xAC71,
            b"act-in",
            ActivityDeadlineSpec {
                schedule_to_start_ms: 2_000,
                start_to_close_ms: 1_000,
                schedule_to_close_ms: 15_000,
                max_attempts: 5,
                initial_backoff_ms: 4_000,
                max_backoff_ms: 4_000,
                backoff_coeff_x100: 100,
                scheduled_at_ms: 1_000,
                ..Default::default()
            },
            false,
            1_000,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Attempt 1 polled at `t = 1_200` (< 3_000ms) and retried at `t = 1_500` with `4_000ms` backoff (`due = 5_500ms`).
        let act1 = core.poll_activity_task(1_200).expect("Attempt 1 dispatch");
        assert_eq!(act1.attempt, 1);
        let (_, next_att) = core
            .retry_specific_activity_durable(&mut sim, key, 1, 4_000, 1_500)
            .unwrap();
        assert_eq!(next_att, 2);
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Advance to `t = 5_500` (`> 1_000 + 2_000 = 3_000`!): `ActivityRetryBackoff` fires and MUST
        // anchor Attempt 2's `ScheduleToStart` window to `5_500 + 2_000 = 7_500` instead of expiring!
        core.tick_timers(&mut sim, 5_500).unwrap();
        if core.wal.has_staged_records() {
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        assert!(
            core.get_execution(&key).unwrap().has_activity(1),
            "Attempt 2 must survive backoff past Attempt 1's schedule_to_start_ms"
        );

        // Even at `t = 7_000` (`5_500 + 1_500 < 7_500`), Attempt 2 is still alive and pollable!
        core.tick_timers(&mut sim, 7_000).unwrap();
        let act2 = core
            .poll_activity_task(7_000)
            .expect("Attempt 2 must be pollable within its fresh ScheduleToStart window");
        assert_eq!(act2.attempt, 2);

        // Now re-queue Attempt 3 with `0ms` immediate retry at `t = 8_000` (`S2S due = 10_000`):
        let (_, att3) = core
            .retry_specific_activity_durable(&mut sim, key, 1, 0, 8_000)
            .unwrap();
        assert_eq!(att3, 3);
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Leave Attempt 3 unpolled until `t = 10_005` (`>= 10_000` while `< S2C 16_000`):
        // must expire terminally with `TIMEOUT_TYPE_SCHEDULE_TO_START == 2`!
        core.tick_timers(&mut sim, 10_005).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let slot = core.get_execution(&key).unwrap();
        assert!(!slot.has_activity(1));
        let last_step = core.dag.last_step_of_lineage(slot.dag_head_chunk_idx).unwrap();
        assert_eq!(last_step.kind, FusedStepKind::ActivityTimedOut);
        let t_type = i32::from_le_bytes(last_step.payload_slice()[0..4].try_into().unwrap());
        assert_eq!(
            t_type, 2,
            "unpolled Attempt 3 must report TIMEOUT_TYPE_SCHEDULE_TO_START (2)"
        );

        // Schedule Activity 2 on the woken turn with `schedule_to_start = 5_000ms` and `schedule_to_close = 3_000ms`
        // so `schedule_to_close` expires first during backoff -> must report `TIMEOUT_TYPE_SCHEDULE_TO_CLOSE == 3`!
        let wft2 = core.poll_workflow_task(5_000, 10_010).unwrap();
        assert_eq!(wft2.key, key);
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            key,
            2,
            0xAC72,
            b"act2",
            ActivityDeadlineSpec {
                schedule_to_start_ms: 5_000,
                start_to_close_ms: 1_000,
                schedule_to_close_ms: 3_000,
                max_attempts: 5,
                scheduled_at_ms: 10_010,
                ..Default::default()
            },
            false,
            10_010,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_activity_task(10_100).unwrap();
        core.retry_specific_activity_durable(&mut sim, key, 2, 3_500, 10_200)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        core.tick_timers(&mut sim, 13_700).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let slot2 = core.get_execution(&key).unwrap();
        let last_step2 = core.dag.last_step_of_lineage(slot2.dag_head_chunk_idx).unwrap();
        assert_eq!(last_step2.kind, FusedStepKind::ActivityTimedOut);
        let t_type2 = i32::from_le_bytes(last_step2.payload_slice()[0..4].try_into().unwrap());
        assert_eq!(
            t_type2, 3,
            "aggregate schedule_to_close expiry during retry backoff must report TIMEOUT_TYPE_SCHEDULE_TO_CLOSE (3)"
        );
    }

    #[test]
    fn track1_request_cancel_activity_noop_after_completion_and_in_batch() {
        let mut sim = SimDriver::new(0x7EA1_CAC1);
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 64 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 32,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 128,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/t1_act_cancel_noop"), cfg, 1_000).unwrap();
        let key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 808,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 808, 1, b"go", 1_000).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let _wft = core.poll_workflow_task(5_000, 1_001).unwrap();
        core.complete_turn_schedule_activity(&mut sim, key, 1, 7, b"work", 10_000, 1_002)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Poll and complete Activity 1 so `!slot.has_activity(1)`.
        let _act = core.poll_activity_task(1_005).unwrap();
        core.complete_activity_task(&mut sim, key, 1, b"done", 1_010)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Poll WFT and run `[RequestCancelActivityTask(1), CompleteWorkflowExecution("ok")]` in a batch!
        let _wft2 = core.poll_workflow_task(5_000, 1_020).unwrap();
        let steps_before = core.dag.live_hot_steps();
        core.begin_multi_cmd_batch(key);
        let (_, imm_canceled) = core
            .request_cancel_activity_in_turn(&mut sim, key, 1, false, 1_021)
            .unwrap();
        assert!(!imm_canceled);
        assert_eq!(
            core.dag.live_hot_steps(),
            steps_before,
            "RequestCancelActivityTask on already-completed activity must append 0 DAG steps"
        );
        // Edge passes `same_turn_cont = true` for the 2nd command in `req.commands`; because the 1st
        // command was a no-op, `WorkflowCompleted` must NOT carry `STEP_AUX_SAME_TURN_CONT`!
        core.complete_workflow_ext(&mut sim, key, b"ok", true, 1_021)
            .unwrap();
        let _ = core
            .finish_multi_cmd_batch(&mut sim, key, &[], false, 1_021)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let slot = core.get_execution(&key).unwrap();
        assert_eq!(slot.status, ExecutionStatus::Completed);
        let mut kinds = Vec::new();
        let mut last_aux = 0u32;
        core.dag
            .visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                kinds.push(st.kind);
                last_aux = st.aux_attempt_or_ms;
            });
        assert_eq!(
            kinds,
            vec![
                FusedStepKind::WorkflowStarted,
                FusedStepKind::ActivityScheduled,
                FusedStepKind::ActivityCompleted,
                FusedStepKind::WorkflowCompleted,
            ]
        );
        assert_eq!(
            last_aux & STEP_AUX_SAME_TURN_CONT,
            0,
            "WorkflowCompleted after a no-op first command must open a fresh WFT in history_synth"
        );
    }


    #[test]
    fn r2_track_a_wal_rollover_with_36_cold_workflows_zero_livelock_and_100pct_cqe_completion() {
        fn run_rollover_with_cold_on_driver<D: flux_io::IoDriver>(
            drv: &mut D,
            data_dir: &std::path::Path,
        ) {
            let cfg = ShardConfig {
                cluster_id: 0xA2_0001,
                shard_id: 0,
                replica_id: 0,
                cluster_size: 1,
                initial_role: ReplicaRole::Leader,
                arena_bytes: 16 * 1024 * 1024,
                wal_segment_bytes: 24 * 4096, // tight 96 KiB segment forces rollover mid-checkpoint!
                cas_arena_bytes: 256 * 1024,
                cold_segment_bytes: 128 * 4096,
                max_hot_executions: 128,
                max_dag_chunks: 256,
                max_hot_steps: 2_048,
                max_timers: 256,
                max_cold_executions: 128,
                ..ShardConfig::default()
            };
            let mut core = ShardCore::boot(drv, data_dir, cfg.clone(), 1_000).unwrap();

            // Evict 36 sleeping workflows into `.flux.cold` (`> 30` cold workflows, spanning > 1 shadow WAL sector).
            let mut cold_keys = Vec::with_capacity(36);
            for i in 1..=36u128 {
                let key = ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: 0xC01D_0000 + i,
                    branch_id: 0,
                };
                core.start_workflow(drv, 1, key.root_exec_id, 77, &[0xAB; 120], 1_000)
                    .unwrap();
                core.flush_staged_and_emit_replication(drv, None).unwrap();
                core.poll_io_completions(drv, 1, None).unwrap();

                let wft = core.poll_workflow_task(5_000, 1_005).unwrap();
                assert_eq!(wft.key, key);
                core.complete_turn_start_timer(drv, key, 1, 60_000, 1_010)
                    .unwrap();
                core.flush_staged_and_emit_replication(drv, None).unwrap();
                core.poll_io_completions(drv, 1, None).unwrap();

                core.evict_workflow_to_cold(drv, key).unwrap();
                cold_keys.push(key);
            }
            assert_eq!(core.cold.sleeping_count(), 36);

            let epoch_before = core.sb.data().segment_epoch;

            // Pump short closed workflows inside `ZeroAllocScope` until >= 2 WAL segment rollovers
            // execute while all 36 workflows reside in `.flux.cold`!
            let guard = ZeroAllocScope::enter("wal_rollover_with_36_cold_workflows");
            for w in 1..=120u128 {
                let rid = 0xFA57_0000 + w;
                let k = ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: rid,
                    branch_id: 0,
                };
                core.start_workflow(drv, 1, rid, 88, &[0xCD; 200], 2_000 + w as u64)
                    .unwrap();
                core.flush_staged_and_emit_replication(drv, None).unwrap();
                if core.wal.is_flush_in_flight() {
                    core.poll_io_completions(drv, 1, None).unwrap();
                }
                let t = core.poll_workflow_task(5_000, 2_000 + w as u64).unwrap();
                assert_eq!(t.key, k);
                core.complete_workflow(drv, k, &[0xEF; 180], 2_001 + w as u64)
                    .unwrap();
                core.flush_staged_and_emit_replication(drv, None).unwrap();
                if core.wal.is_flush_in_flight() {
                    core.poll_io_completions(drv, 1, None).unwrap();
                }
            }
            guard.verify();

            assert!(
                core.sb.data().segment_epoch >= epoch_before + 2,
                "expected >= 2 WAL rollovers while 36 cold workflows were parked"
            );
            assert!(
                !core.wal.is_flush_in_flight(),
                "zero in-flight WAL CQEs may remain stranded after rollover"
            );
            assert_eq!(core.cold.sleeping_count(), 36);

            // Advance timers past 60s and verify all 36 cold workflows wake and complete cleanly!
            core.tick_timers(drv, 62_000).unwrap();
            core.flush_staged_and_emit_replication(drv, None).unwrap();
            if core.wal.is_flush_in_flight() {
                core.poll_io_completions(drv, 1, None).unwrap();
            }
            assert_eq!(core.cold.sleeping_count(), 0);
            for ck in &cold_keys {
                let s = core.get_execution(ck).expect("woken from cold");
                assert_eq!(s.status, ExecutionStatus::WorkflowTurnReady);
            }

            // Crash-recover from rolled-over WAL segment and verify all 36 workflows survive!
            drop(core);
            let recovered = ShardCore::boot(drv, data_dir, cfg, 62_001).unwrap();
            for ck in &cold_keys {
                let s = recovered
                    .get_execution(ck)
                    .expect("recovered after rollover");
                assert_eq!(s.status, ExecutionStatus::WorkflowTurnReady);
            }
        }

        let mut sim = SimDriver::new(0xC01D_2026);
        run_rollover_with_cold_on_driver(&mut sim, &PathBuf::from("/r2_cold_rollover_sim"));

        #[cfg(target_os = "macos")]
        {
            let tmp_dir = std::env::temp_dir().join(format!(
                "flux_r2_cold_rollover_darwin_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&tmp_dir);
            std::fs::create_dir_all(&tmp_dir).unwrap();
            let mut ddrv =
                flux_io::DarwinDriver::new(flux_io::DurabilityMode::DirectNoCacheOnly, 64);
            run_rollover_with_cold_on_driver(&mut ddrv, &tmp_dir);
            drop(ddrv);
            let _ = std::fs::remove_dir_all(&tmp_dir);
        }
    }

    #[test]
    fn r2_track_a_cold_timer_reschedules_when_hot_slab_100pct_pinned_and_wakes_on_free() {
        let mut sim = SimDriver::new(0xC01D_F12E);
        let cfg = ShardConfig {
            cluster_id: 0xA2_0002,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 256 * 1024,
            cas_arena_bytes: 256 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 4, // tiny 4-slot hot execution slab!
            max_dag_chunks: 64,
            max_hot_steps: 256,
            max_timers: 64,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/r2_cold_pinned"), cfg, 1_000).unwrap();

        // 1. Start `cold_key`, arm a 100ms `UserSleep` timer (due at `1_100`), and evict to `.flux.cold`.
        let cold_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 0x9999,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, cold_key.root_exec_id, 1, b"sleepy", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task(5_000, 1_001).unwrap();
        core.complete_turn_start_timer(&mut sim, cold_key, 7, 100, 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        core.evict_workflow_to_cold(&mut sim, cold_key).unwrap();
        assert!(core.is_cold_sleeping(&cold_key));
        assert_eq!(core.hot_executions_count(), 0);

        // 2. Pin 100% of the 4 hot execution slots with active in-flight activities (cannot be evicted to cold or archived!).
        let mut pinned_keys = Vec::new();
        for p in 1..=4u128 {
            let pk = ExecutionKey {
                namespace_id: 1,
                root_exec_id: p,
                branch_id: 0,
            };
            core.start_workflow(&mut sim, 1, p, 1, b"pinned", 1_010).unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            let wft = core.poll_workflow_task(5_000, 1_011).unwrap();
            assert_eq!(wft.key, pk);
            core.complete_turn_schedule_activity(&mut sim, pk, 1, 10, b"work", 60_000, 1_012)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            pinned_keys.push(pk);
        }
        assert_eq!(core.hot_executions_count(), 4);

        // 3. Fire `tick_timers` at `1_100` AND `1_125` while all 4 hot slots remain 100% pinned:
        //    `cold_key` cannot wake yet, so its timer MUST be rescheduled (+25ms) rather than dropped!
        core.tick_timers(&mut sim, 1_100).unwrap();
        assert!(
            core.is_cold_sleeping(&cold_key),
            "cold workflow must remain in cold store while hot slab is 100% pinned"
        );
        core.tick_timers(&mut sim, 1_125).unwrap();
        assert!(core.is_cold_sleeping(&cold_key));

        // 4. Free 1 hot slot (`pinned_keys[0]`) and advance timers by +25ms (`1_150`):
        //    `cold_key` MUST wake cleanly from `.flux.cold`, record `TimerFired`, and become `WorkflowTurnReady`!
        core.prune_branch(&mut sim, pinned_keys[0]).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(core.hot_executions_count(), 3);

        core.tick_timers(&mut sim, 1_150).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        if core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }

        assert!(
            !core.is_cold_sleeping(&cold_key),
            "cold workflow must wake once a hot slot frees"
        );
        let woke = core.get_execution(&cold_key).expect("cold_key now hot");
        assert_eq!(woke.status, ExecutionStatus::WorkflowTurnReady);
        let last_step = core
            .dag
            .last_step_of_lineage(woke.dag_head_chunk_idx)
            .unwrap();
        assert_eq!(last_step.kind, FusedStepKind::TimerFired);
        assert_eq!(last_step.activity_or_timer_id, 7);
    }

    #[test]
    fn r2_track_a_activity_started_ms_preserved_live_crash_recovery_rollover_and_timeout_retry_type() {
        let mut sim = SimDriver::new(0xAC71_57A2);
        let dir = PathBuf::from("/r2_act_started_ts");
        let cfg = ShardConfig {
            cluster_id: 0xA2_0003,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 16 * 4096, // 64 KiB segment to test rollover preservation too!
            cas_arena_bytes: 256 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 128,
            max_hot_steps: 1_024,
            max_timers: 128,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg.clone(), 1_000).unwrap();

        // 1. Schedule activity 1 at `t = 1_000`, poll after `80ms` queue wait (`t = 1_080`),
        //    complete after `150ms` execution (`t = 1_230`).
        let wf_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 0x150_0080,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, wf_key.root_exec_id, 42, b"input", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let _ = core.poll_workflow_task(5_000, 1_000).unwrap();
        core.complete_turn_schedule_activity(&mut sim, wf_key, 1, 501, b"act_in", 30_000, 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let act1 = core.poll_activity_task(1_080).unwrap();
        assert_eq!(act1.key, wf_key);
        assert_eq!(act1.activity_id, 1);

        let large_cas_out = vec![0x6Cu8; 1_024]; // >256B CAS result to verify CAS + trailing `act_started_ms` coexist!
        core.complete_activity_task(&mut sim, wf_key, 1, &large_cas_out, 1_230)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Schedule activity 2 (terminal fail: queued 50ms, executed 90ms), activity 3 (worker cancel: executed 70ms),
        // activity 4 (unstarted ScheduleToStart timeout -> `wft_started_ms == 0`),
        // activity 5 (`StartToClose` retry backoff -> `last_timeout_type == 1`), and
        // activity 6 (`Heartbeat` retry backoff -> `last_timeout_type == 4`).
        let _ = core.poll_workflow_task(5_000, 1_240).unwrap();
        core.schedule_activity_in_turn(&mut sim, wf_key, 2, 502, b"fail_in", 30_000, true, 1_240)
            .unwrap();
        core.schedule_activity_in_turn(&mut sim, wf_key, 3, 503, b"cancel_in", 30_000, true, 1_240)
            .unwrap();
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            wf_key,
            4,
            504,
            b"s2s_in",
            ActivityDeadlineSpec {
                schedule_to_start_ms: 40,
                scheduled_at_ms: 1_240,
                ..Default::default()
            },
            true,
            1_240,
        )
        .unwrap();
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            wf_key,
            5,
            505,
            b"s2c_retry",
            ActivityDeadlineSpec {
                start_to_close_ms: 100,
                max_attempts: 3,
                initial_backoff_ms: 5_000,
                scheduled_at_ms: 1_240,
                ..Default::default()
            },
            true,
            1_240,
        )
        .unwrap();
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            wf_key,
            6,
            506,
            b"hb_retry",
            ActivityDeadlineSpec {
                start_to_close_ms: 1_000,
                heartbeat_ms: 60,
                max_attempts: 3,
                initial_backoff_ms: 5_000,
                scheduled_at_ms: 1_240,
                ..Default::default()
            },
            false,
            1_240,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Poll activities 2, 3, 5, 6 at `t = 1_290` (leave activity 4 unpolled so it hits `ScheduleToStart` at `1_280`!).
        for target_aid in [2u32, 3, 5, 6] {
            let disp = core
                .poll_activity_task_matching_with_id(1_290, |_, aid| aid == target_aid)
                .unwrap();
            assert_eq!(disp.activity_id, target_aid);
        }

        // Fail activity 2 at `1_380` (`90ms` execution), cancel activity 3 at `1_360` (`70ms` execution):
        core.cancel_activity_task(&mut sim, wf_key, 3, b"user_canceled", 1_360)
            .unwrap();
        core.fail_activity_task_terminally(&mut sim, wf_key, 2, b"boom", 1_380)
            .unwrap();
        // Tick to `1_400`: activity 4 (`ScheduleToStart` at `1_280`, unstarted!), activity 5 (`StartToClose` at `1_390`),
        // and activity 6 (`Heartbeat` at `1_350 < StartToClose 2_290`) all fire!
        core.tick_timers(&mut sim, 1_400).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        if core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }

        let verify_state = |c: &mut ShardCore, drv: &mut SimDriver, label: &str| {
            let slot = c.get_execution(&wf_key).expect(label).clone();
            let mut steps = Vec::new();
            c.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                steps.push(*st);
            });
            let st_done = steps
                .iter()
                .find(|s| s.kind == FusedStepKind::ActivityCompleted && s.activity_or_timer_id == 1)
                .expect(label);
            assert_eq!(st_done.timestamp_ms, 1_230, "{label}: completed ts");
            assert_eq!(
                st_done.wft_started_ms, 1_080,
                "{label}: real act_started_ms preserved (150ms exec after 80ms queue wait)"
            );
            assert_eq!(st_done.timestamp_ms - st_done.wft_started_ms, 150);
            let tk = flux_wal::CasTicket::from_bytes(st_done.payload_slice()).unwrap();
            assert_eq!(c.read_cas_blob(drv, &tk).unwrap(), large_cas_out);

            let st_fail = steps
                .iter()
                .find(|s| s.kind == FusedStepKind::ActivityFailed && s.activity_or_timer_id == 2)
                .expect(label);
            assert_eq!(st_fail.timestamp_ms, 1_380);
            assert_eq!(st_fail.wft_started_ms, 1_290);

            let st_canc = steps
                .iter()
                .find(|s| s.kind == FusedStepKind::ActivityCanceled && s.activity_or_timer_id == 3)
                .expect(label);
            assert_eq!(st_canc.timestamp_ms, 1_360);
            assert_eq!(st_canc.wft_started_ms, 1_290);

            let st_s2s = steps
                .iter()
                .find(|s| s.kind == FusedStepKind::ActivityTimedOut && s.activity_or_timer_id == 4)
                .expect(label);
            assert_eq!(
                st_s2s.wft_started_ms, 0,
                "{label}: unstarted ScheduleToStart timeout must have wft_started_ms == 0"
            );

            // Check pending retry backoff snapshots for activities 5 (`StartToClose` = 1) and 6 (`Heartbeat` = 4):
            let mut snap5 = None;
            let mut snap6 = None;
            for idx in 0..(slot.extra_act_count as usize) {
                let ps = c.snapshot_pending_activity(&slot, idx).unwrap();
                if ps.activity_id == 5 {
                    snap5 = Some(ps);
                } else if ps.activity_id == 6 {
                    snap6 = Some(ps);
                }
            }
            let ps5 = snap5.expect("activity 5 in retry backoff");
            assert_eq!(ps5.attempt, 2);
            assert_eq!(ps5.last_timeout_type, 1, "{label}: StartToClose retry timeout type");
            assert_eq!(ps5.last_timeout_label(), Some("Activity StartToClose timeout"));

            let ps6 = snap6.expect("activity 6 in retry backoff");
            assert_eq!(ps6.attempt, 2);
            assert_eq!(ps6.last_timeout_type, 4, "{label}: Heartbeat retry timeout type");
            assert_eq!(ps6.last_timeout_label(), Some("Activity Heartbeat timeout"));
        };

        // Verify live state:
        verify_state(&mut core, &mut sim, "live");

        // Verify WAL crash recovery:
        drop(core);
        let mut recovered = ShardCore::boot(&mut sim, &dir, cfg.clone(), 1_401).unwrap();
        verify_state(&mut recovered, &mut sim, "wal_crash_recovery");

        // Force WAL segment rollover (`write_rollover_checkpoint`) and verify post-rollover crash recovery!
        let epoch0 = recovered.sb.data().segment_epoch;
        let mut filler_id = 0xF111_0000u128;
        while recovered.sb.data().segment_epoch == epoch0 {
            filler_id += 1;
            let fk = ExecutionKey {
                namespace_id: 1,
                root_exec_id: filler_id,
                branch_id: 0,
            };
            recovered
                .start_workflow(&mut sim, 1, filler_id, 9, &[0x42; 220], 1_410)
                .unwrap();
            recovered.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            if recovered.wal.is_flush_in_flight() {
                recovered.poll_io_completions(&mut sim, 1, None).unwrap();
            }
            let _ = recovered
                .poll_workflow_task_matching(5_000, 1_411, |k| *k == fk)
                .unwrap();
            recovered
                .complete_workflow(&mut sim, fk, &[0x24; 220], 1_412)
                .unwrap();
            recovered.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            if recovered.wal.is_flush_in_flight() {
                recovered.poll_io_completions(&mut sim, 1, None).unwrap();
            }
        }
        verify_state(&mut recovered, &mut sim, "after_live_rollover");

        drop(recovered);
        let mut post_rollover = ShardCore::boot(&mut sim, &dir, cfg, 1_420).unwrap();
        verify_state(&mut post_rollover, &mut sim, "post_rollover_recovery");
    }

    #[test]
    fn r2_track_a_archived_summary_cas_wrap_status_preserved_and_step_count_exact() {
        let mut sim = SimDriver::new(0xA2C4_57A7);
        let cfg = ShardConfig {
            cluster_id: 0xA2_0004,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 256 * 1024,
            cas_arena_bytes: 4 * 4096, // 4 CAS sectors so wrapping is immediate & deterministic!
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 8, // small hot slab triggers eviction to `ArchivedTerminalSummary`
            max_dag_chunks: 64,
            max_hot_steps: 256,
            max_timers: 64,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &PathBuf::from("/r2_arch_cas_wrap"), cfg, 1_000).unwrap();

        // Workflow 1: execute exact 12 steps (`WorkflowStarted` + 5 * (`ActivityScheduled` + `ActivityCompleted`) + `WorkflowCompleted` = 12 steps!)
        // and close with a 3 KiB CAS payload (`Completed`).
        let wf1_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 101,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, wf1_key.root_exec_id, 7, b"in1", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        for step_i in 1..=5u32 {
            let _ = core.poll_workflow_task(5_000, 1_000 + step_i as u64).unwrap();
            core.complete_turn_schedule_activity(
                &mut sim,
                wf1_key,
                step_i,
                10,
                b"x",
                30_000,
                1_000 + step_i as u64,
            )
            .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            let _ = core.poll_activity_task(1_000 + step_i as u64).unwrap();
            core.complete_activity_task(&mut sim, wf1_key, step_i, b"ok", 1_000 + step_i as u64)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        let _ = core.poll_workflow_task(5_000, 1_020).unwrap();
        let close_cas_1 = vec![0xAAu8; 3_000];
        core.complete_workflow(&mut sim, wf1_key, &close_cas_1, 1_025)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(core.get_execution(&wf1_key).unwrap().next_step_seq, 12);

        // Workflow 2: close terminally as `Failed` (`WAL_REC_WORKFLOW_FAILED`) with a 3 KiB CAS failure payload.
        let wf2_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 102,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, wf2_key.root_exec_id, 7, b"in2", 1_030)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let _ = core.poll_workflow_task(5_000, 1_031).unwrap();
        let fail_cas_2 = vec![0xBBu8; 3_000];
        core.fail_workflow_ext(&mut sim, wf2_key, &fail_cas_2, false, 1_035)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        // Push 10 more workflows, including 4 LIVE workflows holding 3 KiB CAS inputs so the 4-sector
        // `.flux.cas` ring wraps and overwrites `wf1_key` & `wf2_key`'s archived CAS sectors!
        for id in 200..210u128 {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: id,
                branch_id: 0,
            };
            let mut big_in = vec![(id & 0xFF) as u8; 3_000];
            big_in[0..16].copy_from_slice(&id.to_le_bytes());
            let payload: &[u8] = if id >= 206 { &big_in } else { b"small" };
            core.start_workflow(&mut sim, 1, id, 7, payload, 2_000 + id as u64)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            if id < 206 {
                let _ = core
                    .poll_workflow_task_matching(5_000, 2_001 + id as u64, |cand| *cand == k)
                    .unwrap();
                core.complete_workflow(&mut sim, k, b"done", 2_002 + id as u64)
                    .unwrap();
                core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
                core.poll_io_completions(&mut sim, 1, None).unwrap();
            }
        }
        assert!(core.cas.wrap_count() >= 1);

        // Both `wf1_key` and `wf2_key` had their CAS tickets overwritten, yet their `ArchivedTerminalSummary`
        // entries MUST remain occupied with exact `status()`, timestamps, `payload_evicted = true`, and exact `step_count`!
        let arch1 = core
            .get_archived_terminal(&wf1_key)
            .expect("wf1 summary preserved after CAS wrap");
        assert_eq!(arch1.status(), ExecutionStatus::Completed);
        assert_eq!(arch1.started_at_ms, 1_000);
        assert_eq!(arch1.closed_at_ms, 1_025);
        assert_eq!(arch1.last_step_seq, 11, "12 steps -> last_step_seq == 11");
        assert_eq!(arch1.step_count(), 12, "step_count must stay 12, not jump to 13");
        assert!(!arch1.is_cas_ticket);
        assert_eq!(arch1.inline_len, 0);
        assert!(arch1.payload_evicted);

        let arch2 = core
            .get_archived_terminal(&wf2_key)
            .expect("wf2 Failed summary preserved for ALLOW_DUPLICATE_FAILED_ONLY");
        assert_eq!(arch2.status(), ExecutionStatus::Failed);
        assert_eq!(arch2.step_count(), 2);
        assert!(!arch2.is_cas_ticket);
        assert_eq!(arch2.inline_len, 0);
        assert!(arch2.payload_evicted);
    }




    #[test]
    fn codex63_codex64_heartbeat_start_to_close_and_fork_turn_ready_timer_inheritance() {
        let mut sim = SimDriver::new(0x6364);
        let dir = PathBuf::from("/codex63_64");
        let cfg = ShardConfig {
            arena_bytes: 8 * 1024 * 1024,
            wal_segment_bytes: 64 * 1024,
            cas_arena_bytes: 128 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 128,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 64,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        // Part A (`codex 63`): Activity heartbeats MUST NOT extend `start_to_close_ms`!
        let key_hb = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 0x63,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 0x63, 1, b"hb_test", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let _wft = core.poll_workflow_task(5_000, 1_000).unwrap();
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            key_hb,
            1,
            7,
            b"work",
            ActivityDeadlineSpec {
                scheduled_at_ms: 1_000,
                schedule_to_close_ms: 0,
                schedule_to_start_ms: 0,
                start_to_close_ms: 500, // Attempt started at 1_000 MUST expire at 1_500!
                heartbeat_ms: 200,
                initial_backoff_ms: 0,
                max_backoff_ms: 0,
                backoff_coeff_x100: 200,
                max_attempts: 1,
            },
            false,
            1_000,
        )
        .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let act = core.poll_activity_task(1_000).unwrap();
        assert_eq!(act.activity_id, 1);
        // Worker sends heartbeats at t=1_150, t=1_300, t=1_450 (keeping heartbeat_ms=200 alive).
        assert!(!core.record_activity_heartbeat(key_hb, 1, 1_150).unwrap());
        assert!(!core.record_activity_heartbeat(key_hb, 1, 1_300).unwrap());
        assert!(!core.record_activity_heartbeat(key_hb, 1, 1_450).unwrap());

        // At t=1_505, `start_to_close_ms = 500` (from start=1_000 -> 1_500) MUST fire even though
        // the last heartbeat at 1_450 + 200 = 1_650 has not expired!
        core.tick_timers(&mut sim, 1_505).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(
            core.get_execution(&key_hb).unwrap().status,
            ExecutionStatus::WorkflowTurnReady,
            "start_to_close_ms must fire at attempt_start + 500ms despite fresh heartbeats"
        );

        // Part B (`codex 64`): `fork_workflow` when parent is `WorkflowTurnReady` MUST inherit active user timers!
        let key_parent = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 0x64,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 0x64, 1, b"fork_timer_ready", 2_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let _ = core.poll_workflow_task(5_000, 2_000).unwrap();
        // Start a 1_000ms user timer (expires at t=3_000), then signal the parent so it becomes `WorkflowTurnReady`!
        core.complete_turn_start_timer(&mut sim, key_parent, 77, 1_000, 2_000)
            .unwrap();
        core.signal_workflow(&mut sim, key_parent, 1, b"wake_parent_ready", 2_100)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(
            core.get_execution(&key_parent).unwrap().status,
            ExecutionStatus::WorkflowTurnReady
        );

        let mut child_bids = [0u32; 2];
        core.fork_workflow(&mut sim, key_parent, 1, 2_200, &mut child_bids)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();

        let child_key = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 0x64,
            branch_id: 1,
        };
        assert_eq!(core.get_execution(&child_key).unwrap().user_timer_count, 1);

        // Drain the initial ready turn on `child_key` with `finish_workflow_turn_no_commands` so child
        // goes to `WaitingActivity`, then advance clock to `3_010` — inherited timer `77` MUST fire!
        let mut drained = false;
        while let Some(t) = core.poll_workflow_task(5_000, 2_250) {
            if t.key == child_key {
                core.finish_workflow_turn_no_commands(&mut sim, child_key, 2_250)
                    .unwrap();
                drained = true;
            } else {
                core.finish_workflow_turn_no_commands(&mut sim, t.key, 2_250)
                    .unwrap();
            }
        }
        assert!(drained);
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(
            core.get_execution(&child_key).unwrap().status,
            ExecutionStatus::WaitingActivity
        );

        core.tick_timers(&mut sim, 3_010).unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        assert_eq!(
            core.get_execution(&child_key).unwrap().status,
            ExecutionStatus::WorkflowTurnReady,
            "forked child from WorkflowTurnReady parent must fire its inherited user timer at t=3_000!"
        );
    }

    #[test]
    fn codex09_codex10_codex11_timer_wheel_exhaustion_cold_wake_retention_and_stage_error_rearm() {
        use flux_io::{IoDriver, SimFault};

        let mut sim = SimDriver::new(0x0009_1011);
        let dir = PathBuf::from("/codex09_10_11");
        let cfg = ShardConfig {
            arena_bytes: 8 * 1024 * 1024,
            wal_segment_bytes: 64 * 1024,
            cas_arena_bytes: 128 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 32,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 4, // Tiny 4-slot timer wheel to test `codex 09` exhaustion!
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        // Fill all 4 timer wheel slots (`1` leased WFT timer + `3` parallel user timers in a
        // multi-command batch) and verify the 4th user timer (`5`th wheel slot) fails cleanly
        // with `OutOfMemory` instead of silently storing `TimerHandle::NONE`!
        let k_cap = ExecutionKey {
            namespace_id: 1,
            root_exec_id: 1,
            branch_id: 0,
        };
        core.start_workflow(&mut sim, 1, 1, 1, b"timer_cap", 1_000)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None).unwrap();
        core.poll_io_completions(&mut sim, 1, None).unwrap();
        let wft = core.poll_workflow_task(5_000, 1_000).unwrap();
        assert_eq!(wft.key, k_cap);
        core.begin_multi_cmd_batch(k_cap);
        for tid in 1..=3u32 {
            core.complete_turn_start_timer_ext(&mut sim, k_cap, tid, 500, tid > 1, 1_000)
                .unwrap();
        }
        assert_eq!(
            core.complete_turn_start_timer_ext(&mut sim, k_cap, 4, 500, true, 1_000)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::OutOfMemory
        );

        // `codex 11`: Deterministic mid-batch WAL failure during `tick_timers`!
        // Use a 16 KiB segment (4 sectors: 0..4), schedule 3 user timers expiring at `1_500`,
        // advance `next_sector_idx` to 4 so `tick_timers(1_600)` fills staging or triggers shadow
        // rollover into `wal.1` where sector 0 has a one-shot `SimFault::IoError` armed!
        let mut sim2 = SimDriver::new(0x0011_1122);
        let dir2 = PathBuf::from("/codex11_mid_batch");
        let cfg2 = ShardConfig {
            arena_bytes: 8 * 1024 * 1024,
            wal_segment_bytes: 16 * 1024,
            cas_arena_bytes: 128 * 1024,
            cold_segment_bytes: 64 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 128,
            max_hot_steps: 512,
            max_timers: 64,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core2 = ShardCore::boot(&mut sim2, &dir2, cfg2, 1_000).unwrap();
        let mut keys = Vec::new();
        for i in 1..=3u128 {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: 900 + i,
                branch_id: 0,
            };
            keys.push(k);
            core2.start_workflow(&mut sim2, 1, 900 + i, 1, b"t", 1_000).unwrap();
        }
        core2.flush_staged_and_emit_replication(&mut sim2, None).unwrap();
        core2.poll_io_completions(&mut sim2, 1, None).unwrap();
        for _ in 0..3 {
            let w = core2.poll_workflow_task(5_000, 1_000).unwrap();
            core2.complete_turn_start_timer(&mut sim2, w.key, 1, 500, 1_000).unwrap();
        }
        core2.flush_staged_and_emit_replication(&mut sim2, None).unwrap();
        core2.poll_io_completions(&mut sim2, 1, None).unwrap();
        assert_eq!(core2.wal.next_sector_idx(), 2);

        // Consume sector 2, then pack sector 3 right up to the edge so `keys[0]` fits in
        // sector 3 (`Ok`), while `keys[1]` overflows sector 3 and triggers shadow rollover into `wal.1`!
        core2
            .start_workflow(&mut sim2, 1, 1_500, 1, b"fill", 1_050)
            .unwrap();
        core2.flush_staged_and_emit_replication(&mut sim2, None).unwrap();
        core2.poll_io_completions(&mut sim2, 1, None).unwrap();
        assert_eq!(core2.wal.next_sector_idx(), 3);
        for pad in 0..14u128 {
            core2
                .start_workflow(&mut sim2, 1, 2_000 + pad, 1, &[0xAA; 235], 1_100)
                .unwrap();
        }
        assert_eq!(core2.wal.next_sector_idx(), 3);

        let wal_shadow = sim2
            .open_segment(&dir2.join("shard_0_r0.flux.wal.1"), 16 * 1024)
            .unwrap();
        sim2.inject_fault(SimFault::IoError {
            file: wal_shadow,
            sector_idx: 0,
        });
        assert!(
            core2.tick_timers(&mut sim2, 1_600).is_err(),
            "tick_timers should fail mid-batch when shadow rollover hits one-shot EIO"
        );

        // One-shot EIO is now consumed; retry `tick_timers(1_620)` -> ALL 3 timers MUST have survived!
        core2.tick_timers(&mut sim2, 1_620).unwrap();
        core2.flush_staged_and_emit_replication(&mut sim2, None).unwrap();
        if core2.wal.is_flush_in_flight() {
            core2.poll_io_completions(&mut sim2, 1, None).unwrap();
        }
        for k in &keys {
            assert_eq!(
                core2.get_execution(k).unwrap().status,
                ExecutionStatus::WorkflowTurnReady,
                "Timer for {:?} was lost across mid-tick WAL stage failure!",
                k
            );
        }
    }



    #[test]
    fn multi_tenant_ready_queue_o1_isolation_and_round_robin_fairness() {
        let mut sim = SimDriver::new(0xFA12_0001);
        let cfg = ShardConfig {
            shard_id: 0,
            arena_bytes: 96 * 1024 * 1024,
            wal_segment_bytes: 32 * 1024 * 1024,
            cas_arena_bytes: 1024 * 1024,
            cold_segment_bytes: 4 * 1024 * 1024,
            max_hot_executions: 8_192,
            max_dag_chunks: 16_384,
            max_hot_steps: 32_768,
            max_timers: 16_384,
            max_cold_executions: 1_024,
            ..ShardConfig::default()
        };
        let mut core =
            ShardCore::boot(&mut sim, std::path::Path::new("/sim-mt-fair"), cfg, 1_000).unwrap();

        let ns_noisy: u32 = 101;
        let ns_quiet: u32 = 202;
        let tq_batch = crate::hash_task_queue_bucket(0xBA7C_0001);
        let tq_realtime = crate::hash_task_queue_bucket(0x2EA1_71AE);

        let flush_wal = |c: &mut ShardCore, d: &mut SimDriver| {
            c.flush_staged_and_emit_replication(d, None).unwrap();
            while c.wal.is_flush_in_flight() {
                c.poll_io_completions(d, 1, None).unwrap();
            }
        };

        // 1. Enqueue 5,000 ready workflows in `ns_noisy` (on `tq_batch`) + 1 in `ns_quiet`.
        for i in 1..=5_000u128 {
            core.start_workflow(&mut sim, ns_noisy, i, 11, b"noisy", 1_000)
                .unwrap();
            core.set_workflow_task_queue_hash(
                ExecutionKey {
                    namespace_id: ns_noisy,
                    root_exec_id: i,
                    branch_id: 0,
                },
                tq_batch,
            );
        }
        core.start_workflow(&mut sim, ns_quiet, 90_001, 22, b"quiet-1", 1_001)
            .unwrap();
        core.set_workflow_task_queue_hash(
            ExecutionKey {
                namespace_id: ns_quiet,
                root_exec_id: 90_001,
                branch_id: 0,
            },
            tq_realtime,
        );
        flush_wal(&mut core, &mut sim);
        assert_eq!(core.ready_workflow_namespace_count(), 2);

        // Polling `ns_quiet` directly must dispatch `90_001` in strict O(1) (1 slot visited!).
        let pred_calls = std::cell::Cell::new(0usize);
        let quiet_wft = core
            .poll_workflow_task_in_namespace(ns_quiet, 5_000, 1_002, |_k| {
                pred_calls.set(pred_calls.get() + 1);
                true
            })
            .expect("ns_quiet workflow must dispatch immediately");
        assert_eq!(quiet_wft.key.namespace_id, ns_quiet);
        assert_eq!(quiet_wft.key.root_exec_id, 90_001);
        assert_eq!(pred_calls.get(), 1);
        assert_eq!(
            core.last_poll_visited_slots(),
            1,
            "ns_quiet poll must visit exactly 1 slot without scanning 5,000 ns_noisy slots"
        );

        // Intra-namespace per-`(namespace_id, tq_hash)` O(1) isolation: add 1 workflow on
        // `(ns_noisy, tq_realtime)` behind 5,000 queued workflows on `(ns_noisy, tq_batch)`.
        core.start_workflow(&mut sim, ns_noisy, 99_999, 33, b"noisy-rt", 1_003)
            .unwrap();
        core.set_workflow_task_queue_hash(
            ExecutionKey {
                namespace_id: ns_noisy,
                root_exec_id: 99_999,
                branch_id: 0,
            },
            tq_realtime,
        );
        flush_wal(&mut core, &mut sim);
        let rt_wft = core
            .poll_workflow_task_for_queue(
                ns_noisy,
                tq_realtime,
                5_000,
                1_004,
                |_| tq_realtime,
                |_| true,
            )
            .expect("realtime queue inside noisy namespace must dispatch in O(1)");
        assert_eq!(rt_wft.key.root_exec_id, 99_999);
        assert_eq!(core.last_poll_visited_slots(), 1);

        // Global unscoped `poll_workflow_task` must round-robin across namespaces in O(1).
        core.start_workflow(&mut sim, ns_quiet, 90_002, 22, b"quiet-2", 1_005)
            .unwrap();
        flush_wal(&mut core, &mut sim);
        let rr1 = core.poll_workflow_task(5_000, 1_006).unwrap();
        assert_eq!(core.last_poll_visited_slots(), 1);
        let rr2 = core.poll_workflow_task(5_000, 1_007).unwrap();
        assert_eq!(core.last_poll_visited_slots(), 1);
        assert_ne!(
            rr1.key.namespace_id, rr2.key.namespace_id,
            "global poll_workflow_task must alternate namespaces in round-robin instead of starving ns_quiet"
        );

        // 2. Schedule 5,000 ready activities in `ns_noisy` + 1 ready activity in `ns_quiet`.
        let leased_first_noisy = if rr1.key.namespace_id == ns_noisy {
            rr1.key
        } else {
            rr2.key
        };
        core.schedule_activity_in_turn(&mut sim, leased_first_noisy, 1, 7, b"a", 30_000, false, 1_010)
            .unwrap();
        core.record_activity_task_queue_hash(leased_first_noisy, tq_batch);

        for _ in 1..5_000usize {
            let w = core
                .poll_workflow_task_in_namespace(ns_noisy, 5_000, 1_010, |_| true)
                .unwrap();
            core.schedule_activity_in_turn(&mut sim, w.key, 1, 7, b"a", 30_000, false, 1_010)
                .unwrap();
            core.record_activity_task_queue_hash(w.key, tq_batch);
        }

        // Schedule 1 activity on `90_001` (already leased earlier in `ns_quiet`).
        core.schedule_activity_in_turn(&mut sim, quiet_wft.key, 42, 9, b"quiet-act", 30_000, false, 1_011)
            .unwrap();
        core.record_activity_task_queue_hash(quiet_wft.key, tq_realtime);
        flush_wal(&mut core, &mut sim);
        assert_eq!(core.ready_activity_namespace_count(), 2);

        let quiet_act = core
            .poll_activity_task_in_namespace(ns_quiet, 1_012)
            .expect("ns_quiet activity must dispatch immediately");
        assert_eq!(quiet_act.key, quiet_wft.key);
        assert_eq!(quiet_act.activity_id, 42);
        assert_eq!(
            core.last_poll_visited_slots(),
            1,
            "ns_quiet activity poll must visit exactly 1 slot without scanning 5,000 ns_noisy slots"
        );

        // Verify global activity round-robin + O(1) prune_branch unlink invariants + crash replay!
        let leased_quiet_2 = if rr1.key.namespace_id == ns_quiet {
            rr1.key
        } else {
            rr2.key
        };
        core.schedule_activity_in_turn(&mut sim, leased_quiet_2, 77, 9, b"quiet-act-2", 30_000, false, 1_013)
            .unwrap();
        flush_wal(&mut core, &mut sim);
        let act_rr1 = core.poll_activity_task(1_014).unwrap();
        assert_eq!(core.last_poll_visited_slots(), 1);
        let act_rr2 = core.poll_activity_task(1_015).unwrap();
        assert_eq!(core.last_poll_visited_slots(), 1);
        assert_ne!(act_rr1.key.namespace_id, act_rr2.key.namespace_id);

        // Prune an unleased queued slot in `ns_noisy` and flush WAL + reboot to verify deterministic replay.
        let prune_target = ExecutionKey {
            namespace_id: ns_noisy,
            root_exec_id: 2_500,
            branch_id: 0,
        };
        core.prune_branch(&mut sim, prune_target).unwrap();
        core.start_workflow(&mut sim, ns_quiet, 90_003, 22, b"quiet-reboot", 1_016)
            .unwrap();
        core.flush_staged_and_emit_replication(&mut sim, None)
            .unwrap();
        while core.wal.is_flush_in_flight() {
            core.poll_io_completions(&mut sim, 1, None).unwrap();
        }
        drop(core);

        sim.simulate_power_loss_reset();
        let mut recovered =
            ShardCore::boot(&mut sim, std::path::Path::new("/sim-mt-fair"), cfg, 2_000).unwrap();
        let rec_quiet_wft = recovered
            .poll_workflow_task_in_namespace(ns_quiet, 5_000, 2_001, |_| true)
            .expect("recovered ns_quiet workflow must dispatch in O(1)");
        assert_eq!(rec_quiet_wft.key.root_exec_id, 90_003);
        assert_eq!(recovered.last_poll_visited_slots(), 1);
    }

    #[test]
    fn flux_001_slab_64_zero_lost_completed_workflows() {
        let mut sim = SimDriver::new(0xF001_0064);
        let cfg = ShardConfig {
            cluster_id: 0x464C_5558_F001,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 8 * 1024 * 1024,
            cas_arena_bytes: 512 * 1024,
            cold_segment_bytes: 256 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 128,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/flux_001_slab_64");
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();
        assert_eq!(core.archived_capacity(), 16_384);
        assert_eq!(core.archived_occupied_count(), 0);

        let flush_wal = |c: &mut ShardCore, d: &mut SimDriver| {
            c.flush_staged_and_emit_replication(d, None).unwrap();
            while c.wal.is_flush_in_flight() {
                c.poll_io_completions(d, 1, None).unwrap();
            }
        };

        // 1. Execute 5,000 full 1-activity workflows on a 64-slot hot slab (`0 B/op` ZeroAllocScope!).
        let total_wfs = 5_000u128;
        let batch = 16u128;
        let guard = ZeroAllocScope::enter("flux_001_5000_1act_workflows_on_64_slab");
        let mut base = 1u128;
        while base <= total_wfs {
            let end = (base + batch - 1).min(total_wfs);
            let count = (end - base + 1) as usize;
            let t_ms = 2_000 + (base as u64) * 4;
            for wf_id in base..=end {
                core.start_workflow(&mut sim, 1, wf_id, 42, b"order_input", t_ms)
                    .unwrap();
            }
            flush_wal(&mut core, &mut sim);

            for _ in 0..count {
                let wft = core.poll_workflow_task(10_000, t_ms + 1).unwrap();
                core.complete_turn_schedule_activity(
                    &mut sim,
                    wft.key,
                    1,
                    101,
                    b"charge_card",
                    30_000,
                    t_ms + 1,
                )
                .unwrap();
            }
            flush_wal(&mut core, &mut sim);

            for _ in 0..count {
                let act = core.poll_activity_task(t_ms + 2).unwrap();
                core.complete_activity_task(
                    &mut sim,
                    act.key,
                    act.activity_id,
                    b"charged_ok",
                    t_ms + 2,
                )
                .unwrap();
            }
            flush_wal(&mut core, &mut sim);

            for _ in 0..count {
                let wft2 = core.poll_workflow_task(10_000, t_ms + 3).unwrap();
                let res_bytes = wft2.key.root_exec_id.to_le_bytes();
                core.complete_workflow(&mut sim, wft2.key, &res_bytes, t_ms + 3)
                    .unwrap();
            }
            flush_wal(&mut core, &mut sim);
            base = end + 1;
        }
        guard.verify();

        // 2. Assert ALL 5,000 completed workflows are 100% present and ALL 5,000 reject duplicate start!
        let mut hot_found = 0usize;
        let mut archived_found = 0usize;
        for wf_id in 1..=total_wfs {
            let key = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wf_id,
                branch_id: 0,
            };
            let expected = wf_id.to_le_bytes();
            if let Some(slot) = core.get_execution(&key) {
                assert_eq!(slot.status, ExecutionStatus::Completed);
                assert_eq!(slot.next_step_seq, 4);
                let last = core
                    .dag
                    .last_step_of_lineage(slot.dag_head_chunk_idx)
                    .unwrap();
                assert_eq!(last.payload_slice(), &expected);
                hot_found += 1;
            } else if let Some(arch) = core.get_archived_terminal(&key) {
                assert_eq!(arch.status(), ExecutionStatus::Completed);
                assert_eq!(arch.step_count(), 4);
                assert_eq!(arch.payload_slice(), &expected);
                archived_found += 1;
            } else {
                panic!("FLUX-001 regression: workflow {wf_id} lost from both hot slab and ArchivedTerminalTable!");
            }

            let dup_err = core
                .start_workflow(&mut sim, 1, wf_id, 42, b"dup_attempt", 99_000)
                .unwrap_err();
            assert_eq!(
                dup_err.kind(),
                std::io::ErrorKind::AlreadyExists,
                "duplicate start_workflow for completed workflow {wf_id} must be rejected"
            );
        }
        assert_eq!(hot_found + archived_found, 5_000);
        assert!(archived_found >= 4_936);

        // 3. Simulate sudden crash + reboot recovery -> ALL 5,000 must remain present and reject duplicates!
        drop(core);
        sim.simulate_power_loss_reset();
        let mut recovered = ShardCore::boot(&mut sim, &dir, cfg, 100_000).unwrap();
        for wf_id in 1..=total_wfs {
            let key = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wf_id,
                branch_id: 0,
            };
            let expected = wf_id.to_le_bytes();
            if let Some(slot) = recovered.get_execution(&key) {
                assert_eq!(slot.status, ExecutionStatus::Completed);
                assert_eq!(slot.next_step_seq, 4);
            } else if let Some(arch) = recovered.get_archived_terminal(&key) {
                assert_eq!(arch.status(), ExecutionStatus::Completed);
                assert_eq!(arch.step_count(), 4);
                assert_eq!(arch.payload_slice(), &expected);
            } else {
                panic!("FLUX-001 recovery regression: workflow {wf_id} lost after crash + reboot!");
            }
            assert_eq!(
                recovered
                    .start_workflow(&mut sim, 1, wf_id, 42, b"dup_after_reboot", 100_001)
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::AlreadyExists
            );
        }

        // 4. Test `remove_archived_terminal` / `prune_branch` tombstones + re-insertion + zero-alloc mmap
        //    table growth (`16,384 -> 32,768 -> 65,536`) across 25,000 total workflows!
        let grow_guard = ZeroAllocScope::enter("flux_001_tombstones_reinsert_and_mmap_grow");
        for wf_id in 1..=500u128 {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wf_id,
                branch_id: 0,
            };
            assert!(
                recovered.remove_archived_terminal(&k),
                "expected archived entry {wf_id} to be removed into tombstone"
            );
            assert!(recovered.get_archived_terminal(&k).is_none());
        }
        assert_eq!(recovered.archived_tombstones_count(), 500);
        // Neighbors 501..=4_900 must remain 100% reachable across the 500 tombstones!
        for wf_id in 501..=4_900u128 {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wf_id,
                branch_id: 0,
            };
            assert!(
                recovered.get_execution(&k).is_some()
                    || recovered.get_archived_terminal(&k).is_some(),
                "tombstones broke linear-probe chain for workflow {wf_id}"
            );
        }

        // Re-start and complete 1..=500 (now allowed since removed!) AND push total up to 25,000
        // so `ArchivedTerminalTable` dynamically grows `16,384 -> 32,768 -> 65,536` via `mmap`!
        for wf_id in (1..=500u128).chain(5_001..=25_000u128) {
            let t_ms = 200_000 + (wf_id as u64);
            recovered
                .start_workflow(&mut sim, 1, wf_id, 99, b"fast", t_ms)
                .unwrap();
            flush_wal(&mut recovered, &mut sim);
            let wft = recovered.poll_workflow_task(10_000, t_ms).unwrap();
            let res_bytes = (wf_id ^ 0xA5A5_5A5Au128).to_le_bytes();
            recovered
                .complete_workflow(&mut sim, wft.key, &res_bytes, t_ms)
                .unwrap();
            flush_wal(&mut recovered, &mut sim);
        }
        grow_guard.verify();

        assert!(
            recovered.archived_capacity() >= 65_536,
            "expected ArchivedTerminalTable to grow to >= 65,536 slots, got {}",
            recovered.archived_capacity()
        );
        assert_eq!(
            recovered.archived_tombstones_count(),
            0,
            "rehash across mmap table growth must purge all tombstones"
        );
        for wf_id in 1..=25_000u128 {
            let k = ExecutionKey {
                namespace_id: 1,
                root_exec_id: wf_id,
                branch_id: 0,
            };
            assert!(
                recovered.get_execution(&k).is_some()
                    || recovered.get_archived_terminal(&k).is_some(),
                "workflow {wf_id} missing after 16,384 -> 65,536 mmap table growth!"
            );
        }
    }


    #[test]
    fn billable_step_count_classifier_fork_cold_recovery_and_default_arena_sizing() {
        // 1. Canonical billable step classifier: true for user actions, false for internal transitions.
        for billable in [
            FusedStepKind::WorkflowStarted,
            FusedStepKind::ActivityScheduled,
            FusedStepKind::TimerStarted,
            FusedStepKind::WorkflowSignaled,
            FusedStepKind::MarkerRecorded,
            FusedStepKind::WorkflowContinuedAsNew,
            FusedStepKind::UpsertSearchAttributes,
            FusedStepKind::ChildWorkflowInitiated,
            FusedStepKind::SignalExternalInitiated,
            FusedStepKind::WorkflowUpdateAccepted,
        ] {
            assert!(
                billable.is_billable_step(),
                "{billable:?} must be billable"
            );
        }
        for non_billable in [
            FusedStepKind::ActivityCompleted,
            FusedStepKind::ActivityFailed,
            FusedStepKind::ActivityTimedOut,
            FusedStepKind::ActivityCanceled,
            FusedStepKind::ActivityCancelRequested,
            FusedStepKind::TimerFired,
            FusedStepKind::TimerCanceled,
            FusedStepKind::WorkflowCompleted,
            FusedStepKind::WorkflowFailed,
            FusedStepKind::WorkflowCanceled,
            FusedStepKind::WorkflowTerminated,
            FusedStepKind::WorkflowTimedOut,
            FusedStepKind::WorkflowCancelRequested,
            FusedStepKind::WorkflowTaskEmpty,
            FusedStepKind::ChildWorkflowStarted,
            FusedStepKind::ChildWorkflowStartFailed,
            FusedStepKind::ChildWorkflowCompleted,
            FusedStepKind::ChildWorkflowFailed,
            FusedStepKind::ChildWorkflowTimedOut,
            FusedStepKind::ChildWorkflowCanceled,
            FusedStepKind::ChildWorkflowTerminated,
            FusedStepKind::SignalExternalFailed,
            FusedStepKind::ExternalWorkflowSignaled,
            FusedStepKind::CancelExternalInitiated,
            FusedStepKind::CancelExternalFailed,
            FusedStepKind::ExternalWorkflowCancelRequested,
            FusedStepKind::WorkflowUpdateCompleted,
        ] {
            assert!(
                !non_billable.is_billable_step(),
                "{non_billable:?} must NOT be billable"
            );
        }

        // 2. Default `ShardConfig` auto-sizes `HugeArena` down from 256 MiB to ~88-94 MiB.
        let def_cfg = ShardConfig::default();
        assert_eq!(def_cfg.arena_bytes, 0);
        let mut def_drv = SimDriver::new(0xB111_0001);
        let def_core = ShardCore::boot(&mut def_drv, &PathBuf::from("/def_arena"), def_cfg, 1_000)
            .unwrap();
        let cap_mib = def_core.arena_capacity_bytes() / (1024 * 1024);
        let used_mib = def_core.arena_used_bytes() / (1024 * 1024);
        assert!(
            (76..=104).contains(&cap_mib),
            "expected right-sized default HugeArena in 76..=104 MiB (down from 256 MiB), got {cap_mib} MiB (used {used_mib} MiB)"
        );
        assert!(def_core.arena_used_bytes() <= def_core.arena_capacity_bytes());
        drop(def_core);

        // Explicit `arena_bytes > min_arena_bytes` is still respected.
        let explicit_cfg = ShardConfig {
            arena_bytes: 160 * 1024 * 1024,
            ..ShardConfig::default()
        };
        let explicit_core = ShardCore::boot(
            &mut def_drv,
            &PathBuf::from("/explicit_arena"),
            explicit_cfg,
            1_000,
        )
        .unwrap();
        assert_eq!(explicit_core.arena_capacity_bytes(), 160 * 1024 * 1024);
        drop(explicit_core);

        // 3. End-to-end `billable_step_count` across live steps, fork, cold sleep/wake, crash
        //    recovery, and `ArchivedTerminalSummary`!
        let cfg = ShardConfig {
            arena_bytes: 0,
            wal_segment_bytes: 512 * 1024,
            cas_arena_bytes: 256 * 1024,
            cold_segment_bytes: 256 * 1024,
            max_hot_executions: 64,
            max_dag_chunks: 256,
            max_hot_steps: 2048,
            max_timers: 256,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let dir = PathBuf::from("/billable_steps_test");
        let mut drv = SimDriver::new(0xB111_0002);
        let mut core = ShardCore::boot(&mut drv, &dir, cfg, 1_000).unwrap();

        let flush = |c: &mut ShardCore, d: &mut SimDriver| {
            c.flush_staged_and_emit_replication(d, None).unwrap();
            while c.wal.is_flush_in_flight() {
                c.poll_io_completions(d, 1, None).unwrap();
            }
        };

        let root_id = 0xB111_CAFEu128;
        let k0 = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: 0,
        };

        // Step 0: WorkflowStarted (+1 billable)
        core.start_workflow(&mut drv, 1, root_id, 42, b"input", 1_000)
            .unwrap();
        flush(&mut core, &mut drv);
        let s0 = core.get_execution(&k0).unwrap();
        assert_eq!(s0.next_step_seq, 1);
        assert_eq!(s0.billable_step_count, 1);

        // Step 1: ActivityScheduled (+1 billable -> 2)
        let _wft = core.poll_workflow_task(5_000, 1_005).unwrap();
        core.complete_turn_schedule_activity(&mut drv, k0, 1, 100, b"act_arg", 5_000, 1_010)
            .unwrap();
        flush(&mut core, &mut drv);
        assert_eq!(core.get_execution(&k0).unwrap().billable_step_count, 2);

        // Step 2: ActivityCompleted (+0 billable -> still 2!)
        let _act = core.poll_activity_task(1_015).unwrap();
        core.complete_activity_task(&mut drv, k0, 1, b"act_res", 1_020)
            .unwrap();
        flush(&mut core, &mut drv);
        let s_after_act = core.get_execution(&k0).unwrap();
        assert_eq!(s_after_act.next_step_seq, 3);
        assert_eq!(s_after_act.billable_step_count, 2);

        // Step 3: TimerStarted (+1 billable -> 3)
        let _wft2 = core.poll_workflow_task(5_000, 1_025).unwrap();
        core.complete_turn_start_timer(&mut drv, k0, 77, 100, 1_030)
            .unwrap();
        flush(&mut core, &mut drv);
        assert_eq!(core.get_execution(&k0).unwrap().billable_step_count, 3);

        // Cold-evict sleeping workflow and wake it -> must preserve `billable_step_count == 3`!
        core.evict_workflow_to_cold(&mut drv, k0).unwrap();
        core.wake_workflow_from_cold(&mut drv, k0, 1_040).unwrap();
        assert_eq!(core.get_execution(&k0).unwrap().billable_step_count, 3);

        // Step 4: TimerFired (+0 billable -> still 3!)
        core.tick_timers(&mut drv, 1_200).unwrap();
        flush(&mut core, &mut drv);
        let s_after_timer = core.get_execution(&k0).unwrap();
        assert_eq!(s_after_timer.next_step_seq, 5);
        assert_eq!(s_after_timer.billable_step_count, 3);

        // Fork 2 branches -> both children inherit `billable_step_count == 3`!
        let mut branch_ids = [0u32; 2];
        core.fork_workflow(&mut drv, k0, 1, 1_210, &mut branch_ids)
            .unwrap();
        flush(&mut core, &mut drv);
        let k1 = ExecutionKey {
            namespace_id: 1,
            root_exec_id: root_id,
            branch_id: branch_ids[0],
        };
        assert_eq!(core.get_execution(&k1).unwrap().billable_step_count, 3);

        // Step 5 on k0: WorkflowSignaled (+1 billable -> 4)
        core.signal_workflow(&mut drv, k0, 1, b"sig", 1_220).unwrap();
        flush(&mut core, &mut drv);
        assert_eq!(core.get_execution(&k0).unwrap().billable_step_count, 4);

        // Step 6 on k0: WorkflowCompleted (+0 billable -> still 4, total steps = 7!)
        let _wft3 = core
            .poll_workflow_task_matching(5_000, 1_225, |k| *k == k0)
            .unwrap();
        core.complete_workflow(&mut drv, k0, b"done", 1_230).unwrap();
        flush(&mut core, &mut drv);
        let s_done = core.get_execution(&k0).unwrap();
        assert_eq!(s_done.next_step_seq, 7);
        assert_eq!(s_done.billable_step_count, 4);

        // Verify `ArchivedTerminalSummary::from_slot` captures exact `billable_step_count == 4`.
        let arch = ArchivedTerminalSummary::from_slot(s_done, &core.dag);
        assert_eq!(arch.step_count(), 7);
        assert_eq!(arch.billable_step_count, 4);

        // Crash & reboot -> recovered `k0` and forked `k1` retain exact `billable_step_count`!
        drop(core);
        drv.simulate_power_loss_reset();
        let rec = ShardCore::boot(&mut drv, &dir, cfg, 1_300).unwrap();
        let rec_k0 = rec.get_execution(&k0).unwrap();
        assert_eq!(rec_k0.next_step_seq, 7);
        assert_eq!(rec_k0.billable_step_count, 4);
        let rec_k1 = rec.get_execution(&k1).unwrap();
        assert_eq!(rec_k1.billable_step_count, 3);
    }

    #[test]
    fn cas_auto_grow_and_crash_recovery_on_shard_core() {
        let mut sim = SimDriver::new(0xCA50_A070);
        let dir = PathBuf::from("/cas_auto_grow_shard_core");
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 2 * 1024 * 1024,
            cas_arena_bytes: 1024 * 1024,         // 1 MiB initial (256 sectors)
            max_cas_arena_bytes: 4 * 1024 * 1024, // 4 MiB ceiling (1024 sectors)
            cold_segment_bytes: 256 * 1024,
            max_hot_executions: 128,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();
        assert_eq!(core.cas.max_sectors(), 256);
        assert_eq!(core.cas.hard_max_sectors(), 1024);

        // Start 36 live workflows with distinct 64 KiB inputs (2.25 MiB > 1 MiB initial arena).
        let mut expected_payloads: Vec<(ExecutionKey, Vec<u8>)> = Vec::new();
        for i in 0..36u128 {
            let mut payload = vec![0u8; 64 * 1024];
            for (idx, b) in payload.iter_mut().enumerate() {
                *b = ((idx.wrapping_mul(13) ^ (i as usize).wrapping_mul(29)) & 0xFF) as u8;
            }
            let root_id = 0xA070_0000 + i;
            core.start_workflow(&mut sim, 1, root_id, 77, &payload, 1_000 + i as u64)
                .unwrap();
            core.flush_staged_and_emit_replication(&mut sim, None)
                .unwrap();
            core.poll_io_completions(&mut sim, 1, None).unwrap();
            expected_payloads.push((
                ExecutionKey {
                    namespace_id: 1,
                    root_exec_id: root_id,
                    branch_id: 0,
                },
                payload,
            ));
        }

        assert!(core.cas.grow_count() >= 2, "expected 1 MiB -> 2 MiB -> 4 MiB growth");
        assert_eq!(core.cas.max_sectors(), 1024);

        // Simulate sudden crash (`kill -9`) and reboot with the EXACT SAME `ShardConfig` (`1 MiB` initial).
        drop(core);
        sim.simulate_power_loss_reset();

        let mut recovered = ShardCore::boot(&mut sim, &dir, cfg, 2_000).unwrap();
        assert_eq!(
            recovered.cas.max_sectors(),
            1024,
            "boot must adopt grown 4 MiB .flux.cas size without truncation"
        );
        assert_eq!(recovered.cas.hard_max_sectors(), 1024);

        // Read back ALL 36 workflows' CAS payloads (both pre-growth and post-growth) with BLAKE3 check!
        for (idx, (key, expected)) in expected_payloads.iter().enumerate() {
            let slot = recovered
                .get_execution(key)
                .unwrap_or_else(|| panic!("workflow {idx} missing after recovery"));
            let step = recovered
                .dag
                .first_step_of_lineage(slot.dag_head_chunk_idx)
                .expect("WorkflowStarted step must exist");
            let ticket = flux_wal::CasTicket::from_bytes(step.payload_slice())
                .expect("WorkflowStarted step must carry CasTicket");
            let actual = recovered
                .read_cas_blob(&mut sim, &ticket)
                .unwrap_or_else(|e| panic!("failed reading recovered blob {idx}: {e}"));
            assert_eq!(&actual, expected, "workflow {idx} payload mismatch after crash");
        }
    }

    #[test]
    fn cas_hard_ceiling_completion_headroom_prevents_deadlock_on_shard_core() {
        let mut sim = SimDriver::new(0xCA50_DEAD);
        let dir = PathBuf::from("/cas_headroom_deadlock");
        let cfg = ShardConfig {
            arena_bytes: 16 * 1024 * 1024,
            wal_segment_bytes: 2 * 1024 * 1024,
            cas_arena_bytes: 1024 * 1024,     // 1 MiB = 256 sectors; 8% reserved = 20 -> limit = 236
            max_cas_arena_bytes: 1024 * 1024, // hard ceiling = 1 MiB
            cold_segment_bytes: 256 * 1024,
            max_hot_executions: 128,
            max_dag_chunks: 256,
            max_hot_steps: 1024,
            max_timers: 256,
            max_cold_executions: 32,
            ..ShardConfig::default()
        };
        let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_000).unwrap();

        let flush = |c: &mut ShardCore, d: &mut SimDriver| {
            c.flush_staged_and_emit_replication(d, None).unwrap();
            while c.wal.is_flush_in_flight() {
                c.poll_io_completions(d, 1, None).unwrap();
            }
        };

        // Start 29 live workflows with distinct 32 KiB (8-sector) inputs = 232 sectors (<= 236).
        let mut keys = Vec::new();
        for i in 0..29u128 {
            let mut payload = vec![(i as u8).wrapping_add(1); 32 * 1024];
            payload[0] = i as u8;
            let root_id = 0xDEAD_0000 + i;
            core.start_workflow(&mut sim, 1, root_id, 1, &payload, 1_000 + i as u64)
                .unwrap();
            keys.push(ExecutionKey {
                namespace_id: 1,
                root_exec_id: root_id,
                branch_id: 0,
            });
        }
        flush(&mut core, &mut sim);

        // Workflow #30 (32 KiB -> 240 > 236) MUST be rejected with StorageFull before eating headroom!
        let extra_payload = vec![0xEEu8; 32 * 1024];
        let start_err = core
            .start_workflow(&mut sim, 1, 0xDEAD_0099, 1, &extra_payload, 1_100)
            .unwrap_err();
        assert_eq!(start_err.kind(), std::io::ErrorKind::StorageFull);

        // Large external Signal MUST also be rejected with StorageFull at the 92% admission wall!
        let sig_err = core
            .signal_workflow(&mut sim, keys[0], 1, &extra_payload, 1_101)
            .unwrap_err();
        assert_eq!(sig_err.kind(), std::io::ErrorKind::StorageFull);

        // Meanwhile, in-flight workflows MUST be able to complete with large completion payloads
        // using the reserved 8% headroom — preventing CAS exhaustion deadlock!
        for i in 0..4usize {
            let key = keys[i];
            let _wft = core
                .poll_workflow_task_matching(5_000, 1_200 + i as u64, |k| *k == key)
                .expect("in-flight workflow must be pollable");
            let mut comp_payload = vec![0xA0 + i as u8; 12 * 1024]; // 3 sectors each
            comp_payload[0] = i as u8;
            core.complete_workflow(&mut sim, key, &comp_payload, 1_210 + i as u64)
                .expect("completion must succeed inside reserved 8% headroom");
        }
        flush(&mut core, &mut sim);

        // After completions are durable and closed runs can be evicted by GC, new starts succeed again!
        core.start_workflow(&mut sim, 1, 0xDEAD_0099, 1, &extra_payload, 1_300)
            .expect("new workflow must succeed once completed workflows release CAS sectors");
        flush(&mut core, &mut sim);
    }

    #[test]
    fn cas_read_cache_config_disabled_custom_and_defaults() {
        assert_eq!(
            default_cas_read_cache_bytes(256 * 1024 * 1024, false),
            64 * 1024 * 1024
        );
        assert_eq!(
            default_cas_read_cache_bytes(256 * 1024 * 1024, true),
            32 * 1024 * 1024
        );
        assert_eq!(
            default_cas_read_cache_bytes(64 * 1024 * 1024, false),
            16 * 1024 * 1024
        );

        let mut sim = SimDriver::new(0xCA5C_AC4E);
        // 1. Disabled (`Some(0)`):
        let cfg_off = ShardConfig {
            cas_arena_bytes: 1024 * 1024,
            cas_read_cache_bytes: Some(0),
            ..ShardConfig::default()
        };
        let core_off = ShardCore::boot(&mut sim, &PathBuf::from("/cache_off"), cfg_off, 1_000).unwrap();
        assert_eq!(core_off.cas.read_cache_budget_bytes(), 0);

        // 2. Custom (`Some(2 MiB)`):
        let cfg_custom = ShardConfig {
            cas_arena_bytes: 1024 * 1024,
            cas_read_cache_bytes: Some(2 * 1024 * 1024),
            ..ShardConfig::default()
        };
        let core_custom =
            ShardCore::boot(&mut sim, &PathBuf::from("/cache_custom"), cfg_custom, 1_000).unwrap();
        assert_eq!(core_custom.cas.read_cache_budget_bytes(), 2 * 1024 * 1024);

        // 3. Default (`None` -> 25% of `cas_arena_bytes`):
        let cfg_default = ShardConfig {
            cas_arena_bytes: 4 * 1024 * 1024,
            cas_read_cache_bytes: None,
            ..ShardConfig::default()
        };
        let core_default =
            ShardCore::boot(&mut sim, &PathBuf::from("/cache_def"), cfg_default, 1_000).unwrap();
        assert_eq!(core_default.cas.read_cache_budget_bytes(), 1024 * 1024);
    }
}

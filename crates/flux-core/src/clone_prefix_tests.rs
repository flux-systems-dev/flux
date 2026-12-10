//! Tests for `ShardCore::clone_execution_prefix`, the storage half of `ResetWorkflowExecution`.

use super::*;
use flux_io::SimDriver;
use std::path::PathBuf;

const NS: u32 = 1;
const BASE_ROOT: u128 = 0x0192_AAAA_BBBB_CCCC_DDDD_EEEE_0000_0001;
const NEW_ROOT: u128 = BASE_ROOT ^ (1u128 << 64);

fn key(root_exec_id: u128) -> ExecutionKey {
    ExecutionKey {
        namespace_id: NS,
        root_exec_id,
        branch_id: 0,
    }
}

fn settle(core: &mut ShardCore, sim: &mut SimDriver) {
    core.flush_staged_and_emit_replication(sim, None).unwrap();
    core.poll_io_completions(sim, 1, None).unwrap();
}

/// What a step contributes to history: everything but the LSN it was written at.
#[derive(Debug, PartialEq, Eq)]
struct StepView {
    seq: u32,
    kind: u8,
    id: u32,
    timestamp_ms: u64,
    wft_started_ms: u64,
    payload: Vec<u8>,
}

fn lineage(core: &ShardCore, key: &ExecutionKey) -> Vec<StepView> {
    let slot = core.get_execution(key).expect("execution is in memory");
    let mut steps = Vec::new();
    core.dag
        .visit_lineage_steps(slot.dag_head_chunk_idx, |_, step| {
            steps.push(StepView {
                seq: step.step_seq,
                kind: step.kind as u8,
                id: step.activity_or_timer_id,
                timestamp_ms: step.timestamp_ms,
                wft_started_ms: step.wft_started_ms,
                payload: step.payload_slice().to_vec(),
            });
        });
    steps
}

/// A run with seven steps: started, activity 1 scheduled and completed, a signal, then in one
/// later turn a one-hour timer and activity 2, which is left open, and a second signal.
fn run_base_workflow(core: &mut ShardCore, sim: &mut SimDriver) -> ExecutionKey {
    let base = key(BASE_ROOT);
    core.start_workflow(sim, NS, BASE_ROOT, 777, b"input", 1_000)
        .unwrap();
    settle(core, sim);
    core.poll_workflow_task(5_000, 1_010).unwrap();
    core.complete_turn_schedule_activity(sim, base, 1, 101, b"first-input", 30_000, 1_020)
        .unwrap();
    settle(core, sim);
    core.poll_activity_task(1_030).unwrap();
    core.complete_activity_task(sim, base, 1, b"first-result", 1_040)
        .unwrap();
    settle(core, sim);
    core.signal_workflow(sim, base, 1, b"signal-one", 1_050).unwrap();
    settle(core, sim);
    core.poll_workflow_task(5_000, 1_060).unwrap();
    core.begin_multi_cmd_batch(base);
    core.complete_turn_start_timer(sim, base, 9, 3_600_000, 1_070)
        .unwrap();
    core.schedule_activity_in_turn(sim, base, 2, 102, b"second-input", 30_000, true, 1_070)
        .unwrap();
    core.finish_multi_cmd_batch(sim, base, &[], false, 1_070).unwrap();
    settle(core, sim);
    core.signal_workflow(sim, base, 2, b"signal-two", 1_080).unwrap();
    settle(core, sim);
    assert_eq!(lineage(core, &base).len(), 7);
    base
}

fn boot(sim: &mut SimDriver, dir: &str, now_ms: u64) -> ShardCore {
    ShardCore::boot(sim, &PathBuf::from(dir), ShardConfig::default(), now_ms).unwrap()
}

#[test]
fn a_cloned_prefix_has_the_base_steps_and_survives_power_loss() {
    let mut sim = SimDriver::new(4101);
    let mut core = boot(&mut sim, "/sim_clone_prefix", 1_000);
    let base = run_base_workflow(&mut core, &mut sim);
    let base_steps = lineage(&core, &base);

    // Copy up to and including the timer and the second activity (six steps).
    let lsn = core
        .clone_execution_prefix(&mut sim, base, NEW_ROOT, 6, 2_000)
        .unwrap();
    settle(&mut core, &mut sim);
    assert!(core.quorum.committed_lsn().is_some_and(|c| c >= lsn));

    let cloned = key(NEW_ROOT);
    assert_eq!(lineage(&core, &cloned), base_steps[..6]);
    assert_eq!(lineage(&core, &base), base_steps, "the base run is untouched");

    let slot = core.get_execution(&cloned).unwrap().clone();
    assert_eq!(slot.next_step_seq, 6);
    assert_eq!(slot.status, ExecutionStatus::WorkflowTurnReady);
    // Activity 2 was open at the cut: it is pending again, from the first attempt.
    assert_eq!(slot.extra_act_count, 1);
    assert_eq!(slot.extra_act_ids[0], 2);
    assert_eq!(slot.current_attempt_for_activity(2), 1);
    // The timer was open at the cut: it is armed for the clone.
    assert_eq!(slot.user_timer_count, 1);
    assert_eq!(slot.user_timer_ids[0], 9);
    assert!(slot.user_timer_handles[0] != TimerHandle::NONE);

    // Both the new workflow task and the open activity are handed out for the clone.
    let wft = core
        .poll_workflow_task_matching(5_000, 2_010, |k| *k == cloned)
        .expect("the clone has a workflow task due");
    assert_eq!(wft.key, cloned);
    let act = core
        .poll_activity_task_matching(2_010, |k| *k == cloned)
        .expect("the clone's open activity is queued again");
    assert_eq!((act.activity_id, act.attempt), (2, 1));

    // After power loss the WAL alone rebuilds the same history and the same open work.
    drop(core);
    sim.simulate_power_loss_reset();
    let mut recovered = boot(&mut sim, "/sim_clone_prefix", 3_000);
    assert_eq!(lineage(&recovered, &cloned), base_steps[..6]);
    assert_eq!(lineage(&recovered, &base), base_steps);
    let slot = recovered.get_execution(&cloned).unwrap().clone();
    assert_eq!(slot.status, ExecutionStatus::WorkflowTurnReady);
    assert_eq!((slot.extra_act_count, slot.extra_act_ids[0]), (1, 2));
    assert_eq!((slot.user_timer_count, slot.user_timer_ids[0]), (1, 9));
    assert!(recovered
        .poll_workflow_task_matching(5_000, 3_010, |k| *k == cloned)
        .is_some());
}

#[test]
fn a_cloned_run_continues_on_its_own() {
    let mut sim = SimDriver::new(4102);
    let mut core = boot(&mut sim, "/sim_clone_continue", 1_000);
    let base = run_base_workflow(&mut core, &mut sim);
    // Copy only the start and the first activity being scheduled.
    core.clone_execution_prefix(&mut sim, base, NEW_ROOT, 2, 2_000)
        .unwrap();
    settle(&mut core, &mut sim);
    let cloned = key(NEW_ROOT);

    let act = core
        .poll_activity_task_matching(2_010, |k| *k == cloned)
        .expect("activity 1 is open in the clone");
    assert_eq!(act.activity_id, 1);
    core.complete_activity_task(&mut sim, cloned, 1, b"result-after-reset", 2_020)
        .unwrap();
    settle(&mut core, &mut sim);
    core.poll_workflow_task_matching(5_000, 2_030, |k| *k == cloned)
        .unwrap();
    core.complete_workflow(&mut sim, cloned, b"done", 2_040).unwrap();
    settle(&mut core, &mut sim);

    let steps = lineage(&core, &cloned);
    assert_eq!(steps.len(), 4);
    assert_eq!(steps[2].kind, FusedStepKind::ActivityCompleted as u8);
    assert_eq!(steps[2].payload, b"result-after-reset");
    assert_eq!(
        core.get_execution(&cloned).unwrap().status,
        ExecutionStatus::Completed
    );
    // The base run kept its own result for the same activity and is still open.
    let base_steps = lineage(&core, &base);
    assert_eq!(base_steps[2].payload, b"first-result");
    assert_eq!(base_steps.len(), 7);
    assert!(!core.get_execution(&base).unwrap().status.is_terminal());
}

#[test]
fn a_clone_that_cannot_be_made_writes_nothing() {
    let mut sim = SimDriver::new(4103);
    let mut core = boot(&mut sim, "/sim_clone_refused", 1_000);
    let base = run_base_workflow(&mut core, &mut sim);
    let lsn_before = core.wal.next_lsn();
    let hot_before = core.hot_executions_count();

    // (new root, prefix length, base key, expected error kind)
    let refused = [
        (NEW_ROOT, 0, base, std::io::ErrorKind::InvalidInput),
        (NEW_ROOT, 8, base, std::io::ErrorKind::InvalidInput),
        (BASE_ROOT, 3, base, std::io::ErrorKind::AlreadyExists),
        (NEW_ROOT, 3, key(0xDEAD), std::io::ErrorKind::NotFound),
    ];
    for (new_root, prefix_len, base_key, kind) in refused {
        let err = core
            .clone_execution_prefix(&mut sim, base_key, new_root, prefix_len, 2_000)
            .unwrap_err();
        assert_eq!(err.kind(), kind, "prefix {prefix_len} onto {new_root:x}");
    }
    settle(&mut core, &mut sim);
    assert_eq!(core.wal.next_lsn(), lsn_before);
    assert_eq!(core.hot_executions_count(), hot_before);
    assert!(core.get_execution(&key(NEW_ROOT)).is_none());
}

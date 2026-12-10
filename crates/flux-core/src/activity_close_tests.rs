//! What the engine records when an activity closes without success must survive a restart and
//! a WAL rollover: the reason no retry followed a failure, and how the attempt before a final
//! timeout ended.

use super::*;
use flux_io::SimDriver;
use std::path::PathBuf;

const RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED: i32 = 4;
const RETRY_STATE_CANCEL_REQUESTED: u8 = 7;
const TIMEOUT_TYPE_START_TO_CLOSE: i32 = 1;

fn flush(core: &mut ShardCore, sim: &mut SimDriver) {
    core.flush_staged_and_emit_replication(sim, None).unwrap();
    if core.wal.is_flush_in_flight() {
        core.poll_io_completions(sim, 1, None).unwrap();
    }
}

fn closing_steps(core: &ShardCore, key: &ExecutionKey) -> Vec<HotStepEntry> {
    let slot = core.get_execution(key).unwrap();
    let mut steps = Vec::new();
    core.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
        if matches!(st.kind, FusedStepKind::ActivityFailed | FusedStepKind::ActivityTimedOut) {
            steps.push(*st);
        }
    });
    steps
}

fn assert_recorded(core: &ShardCore, key: &ExecutionKey, when: &str) {
    let steps = closing_steps(core, key);
    assert_eq!(steps.len(), 2, "{when}");

    let timed_out = steps.iter().find(|s| s.kind == FusedStepKind::ActivityTimedOut).unwrap();
    let body = timed_out.payload_slice();
    assert_eq!(body.len(), 12, "{when}");
    assert_eq!(i32::from_le_bytes(body[0..4].try_into().unwrap()), TIMEOUT_TYPE_START_TO_CLOSE, "{when}");
    assert_eq!(
        i32::from_le_bytes(body[4..8].try_into().unwrap()),
        RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
        "{when}"
    );
    assert_eq!(
        i32::from(body[8]),
        TIMEOUT_TYPE_START_TO_CLOSE,
        "{when}: the retried attempt timed out too"
    );
    assert_eq!(timed_out.aux_attempt_or_ms & !STEP_AUX_ACT_FLAG_BITS, 2, "{when}");

    let failed = steps.iter().find(|s| s.kind == FusedStepKind::ActivityFailed).unwrap();
    assert_eq!(failed.payload_slice(), b"worker failure", "{when}");
    assert_eq!(
        (failed.aux_attempt_or_ms & STEP_AUX_ACT_RETRY_STATE_MASK) >> STEP_AUX_ACT_RETRY_STATE_SHIFT,
        u32::from(RETRY_STATE_CANCEL_REQUESTED),
        "{when}"
    );
    assert_eq!(failed.aux_attempt_or_ms & !STEP_AUX_ACT_FLAG_BITS, 1, "{when}");
}

#[test]
fn closing_reason_of_an_activity_survives_replay_and_rollover() {
    let mut sim = SimDriver::new(0xAC7_C105E);
    let dir = PathBuf::from("/act_close_reason");
    let cfg = ShardConfig {
        arena_bytes: 16 * 1024 * 1024,
        wal_segment_bytes: 16 * 4096,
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
        root_exec_id: 77,
        branch_id: 0,
    };
    core.start_workflow(&mut sim, 1, 77, 7, b"wf", 1_000).unwrap();
    flush(&mut core, &mut sim);
    let _ = core.poll_workflow_task(5_000, 1_001).unwrap();
    core.begin_multi_cmd_batch(key);
    for (act_id, max_attempts) in [(9u32, 2u32), (10, 5)] {
        core.schedule_activity_in_turn_with_specs(
            &mut sim,
            key,
            act_id,
            0xDEAD_BEEF,
            b"in",
            ActivityDeadlineSpec {
                start_to_close_ms: if act_id == 9 { 10 } else { 60_000 },
                max_attempts,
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
    }
    core.finish_multi_cmd_batch(&mut sim, key, &[], false, 1_002).unwrap();
    flush(&mut core, &mut sim);

    // Activity 10 is failed by its worker and closed with an explicit reason.
    let leased = core
        .poll_activity_task_matching_with_id(1_003, |k, aid| *k == key && aid == 10)
        .unwrap();
    assert_eq!(leased.attempt, 1);
    core.fail_activity_task_with_retry_state(
        &mut sim,
        key,
        10,
        b"worker failure",
        RETRY_STATE_CANCEL_REQUESTED,
        1_004,
    )
    .unwrap();
    flush(&mut core, &mut sim);

    // Activity 9 times out twice: retried once, then out of attempts.
    let first = core
        .poll_activity_task_matching_with_id(1_005, |k, aid| *k == key && aid == 9)
        .unwrap();
    assert_eq!(first.attempt, 1);
    core.tick_timers(&mut sim, 1_017).unwrap();
    flush(&mut core, &mut sim);
    core.tick_timers(&mut sim, 1_023).unwrap();
    let second = core
        .poll_activity_task_matching_with_id(1_023, |k, aid| *k == key && aid == 9)
        .unwrap();
    assert_eq!(second.attempt, 2);
    core.tick_timers(&mut sim, 1_035).unwrap();
    flush(&mut core, &mut sim);
    assert_recorded(&core, &key, "live");

    drop(core);
    sim.simulate_power_loss_reset();
    let mut core = ShardCore::boot(&mut sim, &dir, cfg, 1_040).unwrap();
    assert_recorded(&core, &key, "after WAL replay");

    let epoch_before = core.sb.data().segment_epoch;
    for filler in 1..=20u128 {
        core.start_workflow(&mut sim, 1, 10_000 + filler, 1, &[0x77; 200], 1_041)
            .unwrap();
        flush(&mut core, &mut sim);
    }
    assert!(core.sb.data().segment_epoch > epoch_before, "the WAL must have rolled over");
    drop(core);
    sim.simulate_power_loss_reset();
    let core = ShardCore::boot(&mut sim, &dir, cfg, 1_050).unwrap();
    assert_recorded(&core, &key, "after rollover checkpoint");
}

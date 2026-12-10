//! Activity attempt bookkeeping shared by the task-token and by-id RPC paths, and the views
//! built from it: `PendingActivityInfo`, the activity task handed to a worker, and the
//! heartbeat answer.

use super::*;
use crate::activity_parity::{
    self, ActivityAttemptMeta, ActivityPauseRecord, FailedAttemptContext, FailedAttemptOutcome,
};
use flux_proto::temporal::api::activity::v1::ActivityOptions;
use flux_proto::temporal::api::workflow::v1::pending_activity_info;

const PENDING_ACTIVITY_STATE_PAUSED: i32 = 4;
const PENDING_ACTIVITY_STATE_PAUSE_REQUESTED: i32 = 5;
/// The retry policy Temporal gives an activity whose workflow set none; the engine's deadline
/// slot is built from the same numbers (`build_deadline_spec`).
const DEFAULT_RETRY_INITIAL_MS: u64 = 1_000;
const DEFAULT_RETRY_COEFFICIENT: f64 = 2.0;
const DEFAULT_RETRY_MAX_INTERVAL_FACTOR: u64 = 100;

/// `(branch, activity)` lookup with the fallback to the trunk every per-activity map uses.
#[inline]
fn branch_lookup<V>(map: &HashMap<(u32, u32), V>, key: ExecutionKey, act_id: u32) -> Option<&V> {
    map.get(&(key.branch_id, act_id))
        .or_else(|| map.get(&(0, act_id)))
}

#[inline]
fn workflow_run_timeout_ms(meta: Option<&WorkflowMeta>) -> u64 {
    meta.map_or(0, |m| {
        crate::history_synth::effective_run_timeout_ms(
            m.workflow_run_timeout_ms,
            m.workflow_execution_timeout_ms,
        )
    })
}

/// Outcome of a failed attempt once it is in the WAL.
pub(super) struct FailedAttemptApplied {
    pub lsn: u64,
    /// `complete_or_park_reply_on_quorum` wake bits: `1` workflow, `2` activity pollers.
    pub wake_bits: u8,
}

/// Remembers which worker took the attempt. Journaled only when the identity changes, so a
/// worker retrying its own activity costs no frame.
pub(super) fn record_activity_started(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    identity: &str,
) {
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    let known = m.activity_attempts.contains_key(&(key.branch_id, act_id));
    let entry = m.activity_attempts.entry((key.branch_id, act_id)).or_default();
    if known && entry.started_identity == identity {
        return;
    }
    entry.started_identity = identity.to_string();
    if let Some(frame) =
        activity_parity::started_identity_frame(key.root_exec_id, key.branch_id, act_id, identity)
    {
        meta_journal.write_frame(&frame);
    }
}

/// Remembers who closed the activity when that is not the worker that started the attempt,
/// and the `WorkerVersionStamp` when the closing RPC carries one.
pub(super) fn record_activity_closed(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    identity: &str,
    worker_version: Option<&WorkerVersionStamp>,
) {
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    let known = m.activity_attempts.contains_key(&(key.branch_id, act_id));
    let entry = m.activity_attempts.entry((key.branch_id, act_id)).or_default();
    if !(known && entry.closing_identity() == identity) {
        entry.closed_identity = Some(identity.to_string());
        if let Some(frame) =
            activity_parity::closed_identity_frame(key.root_exec_id, key.branch_id, act_id, identity)
        {
            meta_journal.write_frame(&frame);
        }
    }
    if let Some(wv) = worker_version {
        if entry.worker_version.as_ref() != Some(wv) {
            entry.worker_version = Some(wv.clone());
            meta_journal.write_frame(&activity_parity::worker_version_frame(
                key.root_exec_id,
                key.branch_id,
                act_id,
                wv,
            ));
        }
    }
}

/// Saves heartbeat details that arrived with a heartbeat or with a failed attempt.
pub(super) fn record_activity_progress(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    details: Option<&Payloads>,
    now: u64,
) -> bool {
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return false;
    };
    let count = m.total_heartbeat_counts.entry((key.branch_id, act_id)).or_insert(0);
    *count = count.saturating_add(1);
    m.last_heartbeat_times.insert((key.branch_id, act_id), now);
    let Some(hb) = details.filter(|d| !d.payloads.is_empty()) else {
        return false;
    };
    m.activity_heartbeat_details
        .insert((key.branch_id, act_id), hb.clone());
    meta_journal.append_activity_heartbeat_details(
        key.root_exec_id,
        key.branch_id,
        act_id,
        Some(hb),
    );
    true
}

/// `RecordActivityTaskHeartbeat*Response` flags for an attempt that just heartbeated.
pub(super) fn heartbeat_control_flags(core: &ShardCore, key: ExecutionKey, act_id: u32) -> (bool, bool) {
    core.pending_activity_control(&key, act_id)
        .map_or((false, false), |c| (c.paused, c.reset))
}

fn io_err_to_activity_status(e: std::io::Error) -> Status {
    if e.kind() == std::io::ErrorKind::NotFound {
        Status::not_found(e.to_string())
    } else {
        Status::internal(e.to_string())
    }
}

/// Applies `RespondActivityTaskFailed` for the attempt that is out: Temporal's `RetryActivity`
/// decides between another attempt, staying paused, and closing the activity with
/// `ActivityTaskFailed` and the `RetryState` that says why.
#[allow(clippy::too_many_arguments)]
pub(super) fn apply_failed_activity_attempt<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    failure: Option<&Failure>,
    last_heartbeat_details: Option<&Payloads>,
    identity: &str,
    worker_version: Option<&WorkerVersionStamp>,
    now: u64,
) -> Result<FailedAttemptApplied, Status> {
    let not_found = || Status::not_found("activity task not found or already timed out");
    let control = core.pending_activity_control(&key, act_id).ok_or_else(not_found)?;
    if !control.running {
        return Err(not_found());
    }
    let attempt = core
        .get_execution(&key)
        .map_or(1, |s| s.current_attempt_for_activity(act_id));
    if last_heartbeat_details.is_some_and(|d| !d.payloads.is_empty()) {
        record_activity_progress(meta_map, meta_journal, key, act_id, last_heartbeat_details, now);
    }

    let outcome = {
        let meta = meta_map.get(&key.root_exec_id);
        let policy = meta.and_then(|m| branch_lookup(&m.activity_policies, key, act_id));
        let run_timeout_ms = workflow_run_timeout_ms(meta);
        let expiration_ms = meta
            .and_then(|m| branch_lookup(&m.activity_timeouts, key, act_id))
            .and_then(|t| {
                let eff_s2c = t.effective(run_timeout_ms).schedule_to_close_ms;
                (eff_s2c > 0).then(|| t.scheduled_at_ms.saturating_add(eff_s2c))
            });
        activity_parity::decide_failed_attempt(
            failure,
            FailedAttemptContext {
                policy,
                attempt,
                cancel_requested: control.cancel_requested,
                paused: control.paused,
                expiration_ms,
                now_ms: now,
                policy_backoff_ms: compute_temporal_retry_backoff_ms(policy, attempt),
            },
        )
    };

    if let (Some(f), Some(m)) = (failure, meta_map.get_mut(&key.root_exec_id)) {
        m.activity_last_failures
            .insert((key.branch_id, act_id), f.clone());
    }

    let backoff_ms = match outcome {
        FailedAttemptOutcome::Close { retry_state } => {
            let fail_bytes = failure.map(|f| f.encode_to_vec()).unwrap_or_default();
            let lsn = core
                .fail_activity_task_with_retry_state(
                    driver,
                    key,
                    act_id,
                    &fail_bytes,
                    retry_state as u8,
                    now,
                )
                .map_err(io_err_to_activity_status)?;
            record_activity_closed(meta_map, meta_journal, key, act_id, identity, worker_version);
            clear_single_activity_ephemeral_meta(
                meta_map,
                meta_journal,
                key.root_exec_id,
                key.branch_id,
                act_id,
            );
            return Ok(FailedAttemptApplied { lsn, wake_bits: 1 });
        }
        FailedAttemptOutcome::StayPaused => 0,
        FailedAttemptOutcome::Retry { backoff_ms } => backoff_ms,
    };

    let (lsn, _next_attempt) = core
        .retry_specific_activity_durable(driver, key, act_id, backoff_ms, now)
        .map_err(io_err_to_activity_status)?;
    if let Some(m) = meta_map.get_mut(&key.root_exec_id) {
        let entry = m.activity_attempts.entry((key.branch_id, act_id)).or_default();
        entry.retry_last_failure = failure.map(activity_parity::retained_retry_failure);
        entry.retry_last_worker_identity = entry.started_identity.clone();
        entry.last_attempt_complete_ms = now;
        if let Some(frame) =
            activity_parity::retry_last_frame(key.root_exec_id, key.branch_id, act_id, entry)
        {
            meta_journal.write_frame(&frame);
        }
    }
    let immediate = backoff_ms == 0 && outcome != FailedAttemptOutcome::StayPaused;
    Ok(FailedAttemptApplied {
        lsn,
        wake_bits: if immediate { 2 } else { 0 },
    })
}

/// Drops the attempt state of a deleted branch, or of the whole root when it never forked.
pub(super) fn clear_activity_attempts(
    m: &mut WorkflowMeta,
    meta_journal: &mut MetaJournal,
    root_id: u128,
    branch_id: Option<u32>,
) {
    let before = m.activity_attempts.len();
    match branch_id {
        Some(bid) => m.activity_attempts.retain(|&(b, _), _| b != bid),
        None => m.activity_attempts.clear(),
    }
    if m.activity_attempts.len() != before {
        meta_journal.write_frame(&activity_parity::clear_frame(root_id, branch_id));
    }
}

fn drop_heartbeat_details(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
) {
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    m.last_heartbeat_times.remove(&(key.branch_id, act_id));
    if m.activity_heartbeat_details
        .remove(&(key.branch_id, act_id))
        .is_some()
    {
        meta_journal.append_activity_heartbeat_details(key.root_exec_id, key.branch_id, act_id, None);
    }
}

/// Temporal forgets the retried attempt's failure when an operator reschedules an activity
/// that is not running (`RegenerateActivityRetryTask`).
fn forget_retry_last(
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
) {
    let Some(entry) = meta_map
        .get_mut(&key.root_exec_id)
        .and_then(|m| m.activity_attempts.get_mut(&(key.branch_id, act_id)))
    else {
        return;
    };
    if entry.retry_last_failure.take().is_none() {
        return;
    }
    entry.retry_last_worker_identity.clear();
    meta_journal.write_frame(&activity_parity::clear_retry_last_frame(
        key.root_exec_id,
        key.branch_id,
        act_id,
    ));
}

/// `PauseActivity` for one pending activity: a second pause is refused, as Temporal refuses it.
pub(super) fn pause_pending_activity(
    core: &mut ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    key: ExecutionKey,
    act_id: u32,
    identity: &str,
    reason: &str,
    now: u64,
) -> Result<(), Status> {
    let already_paused = core
        .pending_activity_control(&key, act_id)
        .is_some_and(|c| c.paused);
    if already_paused {
        return Err(Status::failed_precondition("activity is already paused"));
    }
    if !core.pause_activity(key, act_id) {
        return Err(Status::not_found("pending activity not found"));
    }
    if let Some(m) = meta_map.get_mut(&key.root_exec_id) {
        m.activity_attempts
            .entry((key.branch_id, act_id))
            .or_default()
            .pause = Some(ActivityPauseRecord {
            paused_at_ms: now,
            identity: identity.to_string(),
            reason: reason.to_string(),
        });
    }
    Ok(())
}

/// `UnpauseActivity` for one pending activity. An activity that is not paused is left exactly
/// as it is. Returns whether activity pollers have something new to take.
#[allow(clippy::too_many_arguments)]
pub(super) fn unpause_pending_activity(
    core: &mut ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    reset_attempts: bool,
    reset_heartbeat: bool,
    now: u64,
) -> bool {
    let Some(control) = core.pending_activity_control(&key, act_id).filter(|c| c.paused) else {
        return false;
    };
    if reset_heartbeat {
        drop_heartbeat_details(meta_map, meta_journal, key, act_id);
    }
    let unpaused = core.unpause_activity(key, act_id, reset_attempts, now);
    if let Some(entry) = meta_map
        .get_mut(&key.root_exec_id)
        .and_then(|m| m.activity_attempts.get_mut(&(key.branch_id, act_id)))
    {
        entry.pause = None;
    }
    if !control.running {
        forget_retry_last(meta_map, meta_journal, key, act_id);
    }
    unpaused && !control.running
}

/// The heartbeat half of `ResetActivity`: details go at once when nothing is running, and with
/// the running attempt otherwise, which may still heartbeat until it ends.
pub(super) fn reset_activity_heartbeat(
    core: &ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
) {
    let running = core
        .pending_activity_control(&key, act_id)
        .is_some_and(|c| c.running);
    if !running {
        drop_heartbeat_details(meta_map, meta_journal, key, act_id);
        return;
    }
    if let Some(m) = meta_map.get_mut(&key.root_exec_id) {
        m.activity_attempts
            .entry((key.branch_id, act_id))
            .or_default()
            .reset_heartbeats_pending = true;
    }
}

/// `ResetActivity` for one pending activity, after its options and heartbeat were dealt with.
/// Returns whether activity pollers have something new to take.
pub(super) fn reset_pending_activity(
    core: &mut ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
    keep_paused: bool,
    now: u64,
) -> bool {
    let Some(before) = core.pending_activity_control(&key, act_id) else {
        return false;
    };
    if !core.reset_activity(key, act_id, keep_paused, now) {
        return false;
    }
    let still_paused = before.paused && keep_paused;
    if !still_paused {
        if let Some(entry) = meta_map
            .get_mut(&key.root_exec_id)
            .and_then(|m| m.activity_attempts.get_mut(&(key.branch_id, act_id)))
        {
            entry.pause = None;
        }
    }
    let rescheduled = !before.running && !still_paused;
    if rescheduled {
        forget_retry_last(meta_map, meta_journal, key, act_id);
    }
    rescheduled
}

/// Called when the engine hands out a new attempt, before its task is built.
pub(super) fn begin_activity_attempt(
    core: &ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
) {
    let reset_heartbeats = meta_map
        .get_mut(&key.root_exec_id)
        .and_then(|m| m.activity_attempts.get_mut(&(key.branch_id, act_id)))
        .is_some_and(|entry| std::mem::take(&mut entry.reset_heartbeats_pending));
    if reset_heartbeats {
        drop_heartbeat_details(meta_map, meta_journal, key, act_id);
    }
    record_retried_timeout(core, meta_map, meta_journal, key, act_id);
}

/// The engine retries a timed-out attempt on its own and keeps only the timeout type, on the
/// deadline slot, until the next retry replaces it. Temporal keeps that timeout as the
/// activity's `RetryLastFailure`, which every later `ActivityTaskStarted` reports as
/// `last_failure` however the activity closes, so it joins the journaled attempt state when
/// the next attempt starts. The worker that timed out is the one `started_identity` names
/// until this attempt is recorded, so no retried worker identity is kept for it.
fn record_retried_timeout(
    core: &ShardCore,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: ExecutionKey,
    act_id: u32,
) {
    let timeout_type = core
        .get_execution(&key)
        .and_then(|slot| {
            let idx = (0..slot.extra_act_count as usize).find(|&i| slot.extra_act_ids[i] == act_id)?;
            core.snapshot_pending_activity(slot, idx)
        })
        .map_or(0, |pending| pending.last_timeout_type);
    if timeout_type == 0 {
        return;
    }
    let Some(m) = meta_map.get_mut(&key.root_exec_id) else {
        return;
    };
    let entry = m.activity_attempts.entry((key.branch_id, act_id)).or_default();
    let failure = activity_parity::attempt_timeout_failure(i32::from(timeout_type));
    if entry.retry_last_failure.as_ref() == Some(&failure) && entry.retry_last_worker_identity.is_empty() {
        return;
    }
    entry.retry_last_failure = Some(failure);
    entry.retry_last_worker_identity.clear();
    if let Some(frame) = activity_parity::retry_last_frame(key.root_exec_id, key.branch_id, act_id, entry) {
        meta_journal.write_frame(&frame);
    }
}

/// The retry policy in force for an activity, with Temporal's defaults for what the workflow
/// left out. `non_retryable_error_types` is not part of what `Describe` reports.
fn effective_retry_policy(policy: Option<&RetryPolicy>) -> RetryPolicy {
    let initial_ms = policy
        .and_then(|p| p.initial_interval)
        .map(|d| d.to_millis())
        .filter(|&ms| ms > 0)
        .unwrap_or(DEFAULT_RETRY_INITIAL_MS);
    let max_interval_ms = policy
        .and_then(|p| p.maximum_interval)
        .map(|d| d.to_millis())
        .filter(|&ms| ms > 0)
        .unwrap_or_else(|| initial_ms.saturating_mul(DEFAULT_RETRY_MAX_INTERVAL_FACTOR));
    RetryPolicy {
        initial_interval: Some(ProtoDuration::from_millis(initial_ms)),
        backoff_coefficient: policy
            .map(|p| p.backoff_coefficient)
            .filter(|&c| c > 0.0)
            .unwrap_or(DEFAULT_RETRY_COEFFICIENT),
        maximum_interval: Some(ProtoDuration::from_millis(max_interval_ms)),
        maximum_attempts: policy.map_or(0, |p| p.maximum_attempts),
        non_retryable_error_types: Vec::new(),
    }
}

/// `PendingActivityInfo.activity_options`: the options the activity runs under right now.
fn pending_activity_options(m: &WorkflowMeta, key: ExecutionKey, act_id: u32) -> ActivityOptions {
    let task_queue = branch_lookup(&m.activity_task_queues, key, act_id)
        .cloned()
        .unwrap_or_else(|| m.task_queue_name.clone());
    let timeouts = branch_lookup(&m.activity_timeouts, key, act_id).copied();
    let eff = timeouts
        .unwrap_or_default()
        .effective(workflow_run_timeout_ms(Some(m)));
    ActivityOptions {
        task_queue: Some(TaskQueue {
            name: task_queue.clone(),
            normal_name: task_queue,
            ..Default::default()
        }),
        schedule_to_close_timeout: Some(ProtoDuration::from_millis(eff.schedule_to_close_ms)),
        schedule_to_start_timeout: Some(ProtoDuration::from_millis(eff.schedule_to_start_ms)),
        start_to_close_timeout: Some(ProtoDuration::from_millis(eff.start_to_close_ms)),
        heartbeat_timeout: Some(ProtoDuration::from_millis(eff.heartbeat_ms)),
        retry_policy: Some(effective_retry_policy(branch_lookup(
            &m.activity_policies,
            key,
            act_id,
        ))),
        priority: branch_lookup(&m.activity_priorities, key, act_id).cloned(),
        start_delay: None,
    }
}

#[inline]
fn is_running(control_byte: u8) -> bool {
    (control_byte & flux_core::ACT_STATE_MASK) == flux_core::ACT_STATE_LEASED
}

/// `PendingActivityState` from the engine's per-activity state byte.
pub(super) fn pending_activity_state(control_byte: u8) -> i32 {
    let running = is_running(control_byte);
    let paused = (control_byte & flux_core::ACT_FLAG_PAUSED) != 0;
    if (control_byte & flux_core::ACT_FLAG_CANCEL_REQUESTED) != 0 {
        return PENDING_ACTIVITY_STATE_CANCEL_REQUESTED;
    }
    match (paused, running) {
        (true, true) => PENDING_ACTIVITY_STATE_PAUSE_REQUESTED,
        (true, false) => PENDING_ACTIVITY_STATE_PAUSED,
        (false, true) => PENDING_ACTIVITY_STATE_STARTED,
        (false, false) => PENDING_ACTIVITY_STATE_SCHEDULED,
    }
}

fn pause_info(pause: &ActivityPauseRecord) -> pending_activity_info::PauseInfo {
    pending_activity_info::PauseInfo {
        pause_time: Some(ProtoTimestamp::from_epoch_millis(pause.paused_at_ms)),
        paused_by: Some(pending_activity_info::pause_info::PausedBy::Manual(
            pending_activity_info::pause_info::Manual {
                identity: pause.identity.clone(),
                reason: pause.reason.clone(),
            },
        )),
    }
}

/// One entry of `DescribeWorkflowExecutionResponse.pending_activities`, following
/// `workflow.GetPendingActivityInfo` in Temporal.
pub(super) fn build_pending_activity_info(
    core: &ShardCore,
    slot: &flux_core::ExecutionSlot,
    idx: usize,
    meta: Option<&WorkflowMeta>,
    now: u64,
) -> PendingActivityInfo {
    let key = slot.key;
    let aid = slot.extra_act_ids[idx];
    let control_byte = slot.extra_act_leased[idx];
    let running = is_running(control_byte);
    let paused = (control_byte & flux_core::ACT_FLAG_PAUSED) != 0;
    let state = pending_activity_state(control_byte);
    let deadline = core.get_activity_deadline(slot.extra_act_dl_idx[idx]);
    let attempt = slot.extra_act_attempts[idx].max(1);
    let attempts: Option<&ActivityAttemptMeta> =
        meta.and_then(|m| m.activity_attempts.get(&(key.branch_id, aid)));
    let timeouts = meta.and_then(|m| branch_lookup(&m.activity_timeouts, key, aid).copied());
    let first_scheduled_ms = timeouts.map_or(0, |t| t.scheduled_at_ms);

    // An attempt after the first is scheduled when its backoff ends, not when the activity was.
    let attempt_scheduled_ms = deadline
        .filter(|_| attempt > 1)
        .map(|d| d.attempt_queued_at_ms)
        .filter(|&ms| ms > 0)
        .unwrap_or(first_scheduled_ms);
    let retry_due_ms = deadline.map_or(0, |d| d.retry_due_ms);
    let waiting_for_retry = state == PENDING_ACTIVITY_STATE_SCHEDULED && !paused && now < retry_due_ms;
    let last_complete_ms = attempts.map_or(0, |a| a.last_attempt_complete_ms);

    // A retried timeout leaves its type on the deadline slot; a retried worker failure is kept
    // by the edge. Whichever happened last is the activity's last failure.
    let last_failure = match deadline.map_or(0, |d| d.last_timeout_type) {
        0 => attempts.and_then(|a| a.retry_last_failure.clone()),
        timeout_type => Some(activity_parity::attempt_timeout_failure(i32::from(timeout_type))),
    };
    let millis_ts = |ms: u64| (ms > 0).then(|| ProtoTimestamp::from_epoch_millis(ms));

    PendingActivityInfo {
        activity_id: meta
            .and_then(|m| branch_lookup(&m.activity_custom_ids, key, aid).cloned())
            .unwrap_or_else(|| aid.to_string()),
        activity_type: Some(ActivityType {
            name: meta
                .and_then(|m| branch_lookup(&m.activity_names, key, aid).cloned())
                .unwrap_or_else(|| format!("activity_{aid}")),
        }),
        state,
        heartbeat_details: meta
            .and_then(|m| m.activity_heartbeat_details.get(&(key.branch_id, aid)).cloned()),
        last_heartbeat_time: meta
            .and_then(|m| m.last_heartbeat_times.get(&(key.branch_id, aid)).copied())
            .and_then(millis_ts),
        last_started_time: deadline
            .filter(|_| running)
            .and_then(|d| millis_ts(d.current_attempt_started_ms)),
        attempt: attempt as i32,
        maximum_attempts: meta
            .and_then(|m| branch_lookup(&m.activity_policies, key, aid))
            .map_or(0, |p| p.maximum_attempts),
        scheduled_time: millis_ts(attempt_scheduled_ms),
        expiration_time: timeouts.and_then(|t| {
            let eff_s2c = t.effective(workflow_run_timeout_ms(meta)).schedule_to_close_ms;
            (eff_s2c > 0)
                .then(|| ProtoTimestamp::from_epoch_millis(t.scheduled_at_ms.saturating_add(eff_s2c)))
        }),
        last_failure,
        last_worker_identity: attempts
            .map(|a| a.last_worker_identity(running).to_string())
            .unwrap_or_default(),
        current_retry_interval: (waiting_for_retry && last_complete_ms > 0)
            .then(|| ProtoDuration::from_millis(retry_due_ms.saturating_sub(last_complete_ms))),
        last_attempt_complete_time: millis_ts(last_complete_ms),
        next_attempt_schedule_time: waiting_for_retry
            .then(|| ProtoTimestamp::from_epoch_millis(retry_due_ms)),
        paused,
        priority: meta.and_then(|m| branch_lookup(&m.activity_priorities, key, aid).cloned()),
        pause_info: attempts
            .filter(|_| paused)
            .and_then(|a| a.pause.as_ref())
            .map(pause_info),
        activity_options: meta.map(|m| pending_activity_options(m, key, aid)),
        ..Default::default()
    }
}

/// The activity task for an attempt the engine has just leased: what `PollActivityTaskQueue`
/// returns and what an eagerly started activity carries in `RespondWorkflowTaskCompleted`.
pub(super) fn build_activity_task<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    meta_map: &HashMap<u128, WorkflowMeta>,
    act: flux_core::DispatchedActivityTask,
    now: u64,
) -> Result<PollActivityTaskQueueResponse, Status> {
    let meta = meta_map.get(&act.key.root_exec_id);
    let ns = meta
        .map(|m| m.namespace.clone())
        .unwrap_or_else(|| "default".to_string());
    let wf_id = meta
        .map(|m| m.workflow_id.clone())
        .unwrap_or_else(|| format!("{:032x}", act.key.root_exec_id));
    let wf_type = meta
        .map(|m| m.workflow_type_name.clone())
        .unwrap_or_else(|| "AgentWorkflow".to_string());
    let act_type = meta
        .and_then(|m| {
            m.activity_names
                .get(&(act.key.branch_id, act.activity_id))
                .or_else(|| m.activity_names.get(&(0, act.activity_id)))
                .cloned()
        })
        .unwrap_or_else(|| format!("activity_{}", act.activity_id));
    let act_id_str = meta
        .and_then(|m| {
            m.activity_custom_ids
                .get(&(act.key.branch_id, act.activity_id))
                .or_else(|| m.activity_custom_ids.get(&(0, act.activity_id)))
                .cloned()
        })
        .unwrap_or_else(|| act.activity_id.to_string());
    let cached_raw_opt = meta
        .and_then(|m| {
            m.activity_inputs
                .get(&(act.key.branch_id, act.activity_id))
                .or_else(|| m.activity_inputs.get(&(0, act.activity_id)))
        })
        .cloned();
    let input_payloads = if let Some(ref raw) = cached_raw_opt {
        decode_payloads_lossless(raw)
    } else if let Some(slot_snap) = core.get_execution(&act.key).cloned() {
        let mut sched_step = None;
        core.dag
            .visit_lineage_steps(slot_snap.dag_head_chunk_idx, |_, st| {
                if st.kind == FusedStepKind::ActivityScheduled
                    && st.activity_or_timer_id == act.activity_id
                {
                    sched_step = Some(*st);
                }
            });
        if let Some(st) = sched_step {
            if st.is_cas_ticket {
                match CasTicket::from_bytes(st.payload_slice()) {
                    Some(t) => match core.read_cas_blob(driver, &t) {
                        Ok(bytes) => decode_payloads_lossless(&bytes),
                        Err(e) => {
                            return Err(Status::data_loss(format!(
                                "CAS blob verification failed on activity input: {e}"
                            )));
                        }
                    },
                    None => {
                        return Err(Status::data_loss("corrupt activity CAS ticket"));
                    }
                }
            } else {
                decode_payloads_lossless(st.payload_slice())
            }
        } else {
            None
        }
    } else {
        None
    };
    let to_spec = meta.and_then(|m| {
        m.activity_timeouts
            .get(&(act.key.branch_id, act.activity_id))
            .or_else(|| m.activity_timeouts.get(&(0, act.activity_id)))
            .copied()
    });
    let ts_now = ProtoTimestamp::from_epoch_millis(now);
    let sched_ts = to_spec
        .filter(|sp| sp.scheduled_at_ms > 0)
        .map(|sp| ProtoTimestamp::from_epoch_millis(sp.scheduled_at_ms))
        .unwrap_or(ts_now);
    let run_timeout_ms = workflow_run_timeout_ms(meta);
    let (s2c_dur, st2c_dur, hb_dur) = if let Some(sp) = to_spec {
        let eff = sp.effective(run_timeout_ms);
        let st2c = if eff.start_to_close_ms > 0 {
            eff.start_to_close_ms
        } else {
            30_000
        };
        (
            Some(ProtoDuration::from_millis(eff.schedule_to_close_ms)),
            Some(ProtoDuration::from_millis(st2c)),
            Some(ProtoDuration::from_millis(eff.heartbeat_ms)),
        )
    } else {
        (
            Some(ProtoDuration::from_millis(0)),
            Some(ProtoDuration::from_millis(30_000)),
            Some(ProtoDuration::from_millis(0)),
        )
    };
    let act_pol = meta.and_then(|m| {
        m.activity_policies
            .get(&(act.key.branch_id, act.activity_id))
            .or_else(|| m.activity_policies.get(&(0, act.activity_id)))
            .cloned()
    });
    let hb_details = meta.and_then(|m| {
        m.activity_heartbeat_details
            .get(&(act.key.branch_id, act.activity_id))
            .cloned()
    });
    let act_hdr = meta.and_then(|m| {
        m.activity_headers
            .get(&(act.key.branch_id, act.activity_id))
            .or_else(|| m.activity_headers.get(&(0, act.activity_id)))
            .cloned()
    });
    // The task carries the workflow's priority for every field the activity left unset.
    let act_prio = meta.and_then(|m| {
        activity_parity::merge_priority(
            m.priority.as_ref(),
            m.activity_priorities
                .get(&(act.key.branch_id, act.activity_id))
                .or_else(|| m.activity_priorities.get(&(0, act.activity_id))),
        )
    });

    let is_standalone_act = wf_id.starts_with(STANDALONE_ACT_WF_PREFIX);
    let run_id_str = format_run_id_for_root(act.key.root_exec_id, act.key.branch_id);
    Ok(PollActivityTaskQueueResponse {
        task_token: encode_activity_task_token_for_ns(
            &ns,
            act.key,
            act.activity_id,
            core.quorum.term(),
            act.attempt,
        ),
        workflow_namespace: ns,
        workflow_type: (!is_standalone_act).then_some(WorkflowType { name: wf_type }),
        workflow_execution: (!is_standalone_act).then_some(WorkflowExecution {
            workflow_id: wf_id,
            run_id: run_id_str.clone(),
        }),
        activity_type: Some(ActivityType { name: act_type }),
        activity_id: act_id_str,
        header: act_hdr,
        input: input_payloads,
        heartbeat_details: hb_details,
        scheduled_time: Some(sched_ts),
        current_attempt_scheduled_time: Some(ts_now),
        started_time: Some(ts_now),
        attempt: act.attempt as i32,
        schedule_to_close_timeout: s2c_dur,
        start_to_close_timeout: st2c_dur,
        heartbeat_timeout: hb_dur,
        // The policy in force, defaults included, as the history records it.
        retry_policy: Some(crate::history_synth::retry_policy_with_defaults(act_pol.as_ref())),
        priority: act_prio,
        activity_run_id: if is_standalone_act {
            run_id_str
        } else {
            String::new()
        },
        ..Default::default()
    })
}

/// `RespondActivityTaskCanceled` is only accepted for an activity whose cancellation was
/// requested; Temporal answers `INVALID_ARGUMENT` otherwise. An activity that is gone is left
/// to the caller's own not-found answer.
pub(super) fn require_cancel_requested(core: &ShardCore, key: ExecutionKey, act_id: u32) -> Result<(), Status> {
    match core.pending_activity_control(&key, act_id) {
        Some(control) if !control.cancel_requested => Err(Status::invalid_argument(
            "unable to mark activity as canceled without activity being request canceled first",
        )),
        _ => Ok(()),
    }
}

/// The by-id activity RPCs address a standalone activity by leaving `workflow_id` empty; its
/// `run_id` is then the activity's own run id. Flux keeps a standalone activity under a
/// reserved workflow id, so that is what routing and lookup need.
pub(super) fn address_standalone_activity(workflow_id: &mut String, activity_id: &str) {
    if workflow_id.is_empty() && !activity_id.is_empty() {
        *workflow_id = standalone_wf_id(activity_id);
    }
}

/// `(attempt, last_started_time)` of the attempt that closed the only activity of a standalone
/// execution, read from the step that closed it.
pub(super) fn closed_activity_attempt(
    core: &ShardCore,
    slot: &flux_core::ExecutionSlot,
) -> (i32, Option<ProtoTimestamp>) {
    let mut closing: Option<(u32, u64)> = None;
    core.dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, step| {
        if matches!(
            step.kind,
            FusedStepKind::ActivityCompleted
                | FusedStepKind::ActivityFailed
                | FusedStepKind::ActivityTimedOut
                | FusedStepKind::ActivityCanceled
        ) {
            closing = Some((
                step.aux_attempt_or_ms & !flux_core::STEP_AUX_ACT_FLAG_BITS,
                step.wft_started_ms,
            ));
        }
    });
    let (attempt, started_ms) = closing.unwrap_or((1, 0));
    (
        attempt.max(1) as i32,
        (started_ms > 0).then(|| ProtoTimestamp::from_epoch_millis(started_ms)),
    )
}

/// The value `ExecutionStatus` takes in a visibility query for an activity status. The query
/// language shares the workflow status names; `TimedOut` is 7 there and 6 for activities.
fn activity_status_as_query_value(status: i32) -> i32 {
    match status {
        6 => WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
        other => other,
    }
}

/// `ExecutionStatus` name of an activity execution, as `GROUP BY ExecutionStatus` reports it.
pub(super) fn activity_status_label(status: i32) -> &'static str {
    match status {
        1 => "Running",
        2 => "Completed",
        3 => "Failed",
        4 => "Canceled",
        5 => "Terminated",
        6 => "TimedOut",
        7 => "Paused",
        _ => "Unspecified",
    }
}

fn keyword_payload(value: &str) -> Payload {
    let mut metadata = HashMap::with_capacity(2);
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    metadata.insert("type".to_string(), b"Keyword".to_vec());
    Payload {
        metadata,
        data: serde_json::Value::String(value.to_string()).to_string().into_bytes(),
        ..Default::default()
    }
}

/// One `GROUP BY ExecutionStatus` bucket of `CountActivityExecutions`.
pub(super) fn activity_status_group(
    status_label: &str,
    count: i64,
) -> flux_proto::temporal::api::workflowservice::v1::count_activity_executions_response::AggregationGroup {
    flux_proto::temporal::api::workflowservice::v1::count_activity_executions_response::AggregationGroup {
        group_values: vec![keyword_payload(status_label)],
        count,
    }
}

/// A visibility query over standalone activity executions. It is the workflow query language
/// with `ActivityId` and `ActivityType` in place of the workflow id and type.
pub(super) struct ActivityQuery {
    filter: Option<crate::edge::visibility_filter::CompiledVisibilityQuery>,
    pub group_by_status: bool,
}

impl ActivityQuery {
    /// For `ListActivityExecutions`, where a `GROUP BY` has no meaning.
    pub(super) fn for_list(raw: &str) -> Result<Self, Status> {
        Ok(Self {
            filter: crate::edge::visibility_filter::compile_visibility_query(raw)?,
            group_by_status: false,
        })
    }

    /// For `CountActivityExecutions`, which accepts a trailing `GROUP BY ExecutionStatus`.
    pub(super) fn for_count(raw: &str) -> Result<Self, Status> {
        let (filter, group_by_status) =
            crate::edge::visibility_filter::extract_count_group_by_status(raw)?;
        Ok(Self {
            filter: crate::edge::visibility_filter::compile_visibility_query(&filter)?,
            group_by_status,
        })
    }

    pub(super) fn matches(
        &self,
        info: &flux_proto::temporal::api::activity::v1::ActivityExecutionListInfo,
    ) -> Result<bool, Status> {
        if self.filter.is_none() {
            return Ok(true);
        }
        // The evaluator reads a workflow record: built-in columns map onto it directly and the
        // two activity columns ride as keyword attributes.
        let mut attributes = info.search_attributes.clone().unwrap_or_default();
        attributes
            .indexed_fields
            .insert("ActivityId".to_string(), keyword_payload(&info.activity_id));
        attributes.indexed_fields.insert(
            "ActivityType".to_string(),
            keyword_payload(info.activity_type.as_ref().map_or("", |t| t.name.as_str())),
        );
        let view = WorkflowExecutionInfo {
            execution: Some(WorkflowExecution {
                workflow_id: String::new(),
                run_id: info.run_id.clone(),
            }),
            task_queue: info.task_queue.clone(),
            status: activity_status_as_query_value(info.status),
            start_time: info.schedule_time,
            close_time: info.close_time,
            execution_time: info.execution_time,
            state_transition_count: info.state_transition_count,
            search_attributes: Some(attributes),
            ..Default::default()
        };
        crate::edge::visibility_filter::evaluate_compiled_visibility_query(&view, self.filter.as_ref())
    }
}

pub(super) const WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE: i32 = 36;
/// `WorkflowTaskFailedCause.String()` of that cause in Temporal's Go API, used as the reason.
const GRPC_MESSAGE_TOO_LARGE_REASON: &str = "GrpcMessageTooLarge";
const HISTORY_SERVICE_IDENTITY: &str = "history-service";

/// A worker whose workflow task answer was refused as too large reports it with
/// `WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE`. Replaying would only produce the same
/// answer, so Temporal terminates the workflow, and so does this: the request for the shard's
/// ordinary close path, or `None` if the run is not known.
pub(super) fn oversize_task_answer_termination(
    meta_map: &HashMap<u128, WorkflowMeta>,
    key: ExecutionKey,
) -> Option<TerminateWorkflowExecutionRequest> {
    let m = meta_map.get(&key.root_exec_id)?;
    Some(TerminateWorkflowExecutionRequest {
        namespace: m.namespace.clone(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: m.workflow_id.clone(),
            run_id: format_run_id_for_root(key.root_exec_id, key.branch_id),
        }),
        reason: GRPC_MESSAGE_TOO_LARGE_REASON.to_string(),
        identity: HISTORY_SERVICE_IDENTITY.to_string(),
        ..Default::default()
    })
}

/// Activity tasks handed back in `RespondWorkflowTaskCompletedResponse`.
pub(super) struct EagerActivities {
    pub tasks: Vec<PollActivityTaskQueueResponse>,
    /// LSN of the last lease record: the response may not leave before it is committed.
    pub last_lsn: Option<u64>,
}

/// Starts the activities whose `ScheduleActivityTask` command asked for eager execution, on
/// the worker that completed the workflow task. Temporal does this for every such command
/// (`handleEagerActivityCandidates`) unless the activity is already gone or the workflow closed
/// in the same task. An activity that cannot be started here stays queued for a normal poll.
#[allow(clippy::too_many_arguments)]
pub(super) fn start_eager_activities<D: IoDriver>(
    core: &mut ShardCore,
    driver: &mut D,
    meta_map: &mut HashMap<u128, WorkflowMeta>,
    meta_journal: &mut MetaJournal,
    key: Option<ExecutionKey>,
    activity_ids: &[u32],
    identity: &str,
    now: u64,
) -> EagerActivities {
    let mut started = EagerActivities {
        tasks: Vec::with_capacity(activity_ids.len()),
        last_lsn: None,
    };
    let Some(key) = key else {
        return started;
    };
    for &act_id in activity_ids {
        let Some(leased) = core.lease_activity_eager(key, act_id, now) else {
            continue;
        };
        let recorded = build_activity_task(core, driver, meta_map, leased, now).and_then(|task| {
            core.record_activity_lease_started(driver, key, act_id, leased.attempt, now)
                .map(|lsn| (task, lsn))
                .map_err(io_err_to_status)
        });
        match recorded {
            Ok((task, lsn)) => {
                record_activity_started(meta_map, meta_journal, key, act_id, identity);
                started.last_lsn = Some(lsn);
                started.tasks.push(task);
            }
            Err(st) => {
                eprintln!("[fluxd] eager start of activity {act_id} fell back to the task queue: {st}");
                if let Err(e) = core.abort_activity_lease_started(driver, key, act_id, now) {
                    eprintln!("[fluxd] could not requeue activity {act_id} after a failed eager start: {e}");
                }
            }
        }
    }
    started
}

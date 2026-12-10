//! Temporal's rules for an activity attempt that has ended, the `Failure` shapes recorded for
//! it, and the per-activity attempt state the edge keeps beside the engine.
//!
//! Sources: `service/history/workflow/mutable_state_impl.go` (`RetryActivity`),
//! `service/history/workflow/retry.go` (`nextBackoffInterval`),
//! `service/history/timer_queue_active_task_executor.go` (activity timeouts),
//! `common/retrypolicy/retry_policy.go` and `common/failure/failure.go` in Temporal 1.32.

use crate::temporal_proto::*;
use prost::Message;
use std::collections::HashMap;

/// `MetaJournal` frame kind for [`ActivityAttemptMeta`] changes. Builds that predate it skip it.
pub(crate) const META_FRAME_ACTIVITY_ATTEMPT: u8 = 61;

const FRAME_TAG_STARTED_IDENTITY: u8 = 1;
const FRAME_TAG_CLOSED_IDENTITY: u8 = 2;
const FRAME_TAG_RETRY_LAST: u8 = 3;
const FRAME_TAG_CLEAR_BRANCH: u8 = 4;
const FRAME_TAG_CLEAR_ALL: u8 = 5;
const FRAME_TAG_CLEAR_RETRY_LAST: u8 = 6;
const FRAME_TAG_WORKER_VERSION: u8 = 7;
const FRAME_HEADER_LEN: usize = 1 + 16 + 4 + 4 + 1;

/// `limit.mutableStateActivityFailureSize.error`: a retried attempt's failure above this size is
/// kept truncated.
const RETAINED_FAILURE_LIMIT_BYTES: usize = 4 * 1024;
const FAILURE_EXCEEDS_LIMIT: &str = "Failure exceeds size limit.";
const TIMEOUT_FAILURE_TYPE_PREFIX: &str = "TemporalTimeout:";
const NOT_ENOUGH_TIME_FOR_RETRY: &str =
    "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying";
/// Largest worker identity the journal frame can carry (`u16` length prefix).
const MAX_JOURNALED_IDENTITY_BYTES: usize = u16::MAX as usize;

/// Who paused an activity and why, as `PendingActivityInfo.pause_info` reports it.
#[derive(Clone, Debug, Default)]
pub struct ActivityPauseRecord {
    pub paused_at_ms: u64,
    pub identity: String,
    pub reason: String,
}

/// What the edge remembers about an activity's attempts, keyed by `(branch_id, activity_id)`.
#[derive(Clone, Debug, Default)]
pub struct ActivityAttemptMeta {
    /// Identity of the worker that took the current, or most recent, attempt.
    pub started_identity: String,
    /// Identity that closed the activity, when it differs from `started_identity`.
    pub closed_identity: Option<String>,
    /// Version stamp reported by the worker that closed the activity via task token.
    pub worker_version: Option<WorkerVersionStamp>,
    /// Failure a worker reported for the latest attempt that was retried.
    pub retry_last_failure: Option<Failure>,
    pub retry_last_worker_identity: String,
    pub last_attempt_complete_ms: u64,
    /// Not journaled: the engine's pause flag itself lives only in memory.
    pub pause: Option<ActivityPauseRecord>,
    /// `ResetActivity` asked for the heartbeat details to be dropped while an attempt was
    /// running: that attempt may still heartbeat, the next one starts without details.
    /// Not journaled, like the reset itself.
    pub reset_heartbeats_pending: bool,
}

pub type ActivityAttemptMap = HashMap<(u32, u32), ActivityAttemptMeta>;

impl ActivityAttemptMeta {
    /// Identity for `ActivityTaskCompleted` / `Failed` / `Canceled`.
    #[inline]
    pub(crate) fn closing_identity(&self) -> &str {
        self.closed_identity.as_deref().unwrap_or(&self.started_identity)
    }

    /// `PendingActivityInfo.last_worker_identity`: the current attempt's worker, else the one
    /// whose attempt was retried.
    #[inline]
    pub(crate) fn last_worker_identity(&self, attempt_running: bool) -> &str {
        if attempt_running || self.retry_last_worker_identity.is_empty() {
            &self.started_identity
        } else {
            &self.retry_last_worker_identity
        }
    }
}

fn frame_header(root_id: u128, branch_id: u32, activity_id: u32, tag: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(FRAME_HEADER_LEN + 64);
    body.push(META_FRAME_ACTIVITY_ATTEMPT);
    body.extend_from_slice(&root_id.to_le_bytes());
    body.extend_from_slice(&branch_id.to_le_bytes());
    body.extend_from_slice(&activity_id.to_le_bytes());
    body.push(tag);
    body
}

fn identity_frame(root_id: u128, branch_id: u32, activity_id: u32, tag: u8, identity: &str) -> Option<Vec<u8>> {
    if identity.len() > MAX_JOURNALED_IDENTITY_BYTES {
        return None;
    }
    let mut body = frame_header(root_id, branch_id, activity_id, tag);
    body.extend_from_slice(identity.as_bytes());
    Some(body)
}

pub(crate) fn started_identity_frame(root_id: u128, branch_id: u32, activity_id: u32, identity: &str) -> Option<Vec<u8>> {
    identity_frame(root_id, branch_id, activity_id, FRAME_TAG_STARTED_IDENTITY, identity)
}

pub(crate) fn closed_identity_frame(root_id: u128, branch_id: u32, activity_id: u32, identity: &str) -> Option<Vec<u8>> {
    identity_frame(root_id, branch_id, activity_id, FRAME_TAG_CLOSED_IDENTITY, identity)
}

pub(crate) fn worker_version_frame(
    root_id: u128,
    branch_id: u32,
    activity_id: u32,
    worker_version: &WorkerVersionStamp,
) -> Vec<u8> {
    let mut body = frame_header(root_id, branch_id, activity_id, FRAME_TAG_WORKER_VERSION);
    body.extend_from_slice(&worker_version.encode_to_vec());
    body
}

pub(crate) fn retry_last_frame(root_id: u128, branch_id: u32, activity_id: u32, meta: &ActivityAttemptMeta) -> Option<Vec<u8>> {
    let failure = meta.retry_last_failure.as_ref()?;
    let identity = meta.retry_last_worker_identity.as_bytes();
    if identity.len() > MAX_JOURNALED_IDENTITY_BYTES {
        return None;
    }
    let mut body = frame_header(root_id, branch_id, activity_id, FRAME_TAG_RETRY_LAST);
    body.extend_from_slice(&meta.last_attempt_complete_ms.to_le_bytes());
    body.extend_from_slice(&(identity.len() as u16).to_le_bytes());
    body.extend_from_slice(identity);
    body.extend_from_slice(&failure.encode_to_vec());
    Some(body)
}

/// Frame that forgets the retried attempt's failure: Temporal drops it when an operator
/// reschedules an activity that is not running.
pub(crate) fn clear_retry_last_frame(root_id: u128, branch_id: u32, activity_id: u32) -> Vec<u8> {
    frame_header(root_id, branch_id, activity_id, FRAME_TAG_CLEAR_RETRY_LAST)
}

/// Frame that drops every entry of `branch_id`, or of the whole root when `branch_id` is `None`.
pub(crate) fn clear_frame(root_id: u128, branch_id: Option<u32>) -> Vec<u8> {
    match branch_id {
        Some(bid) => frame_header(root_id, bid, 0, FRAME_TAG_CLEAR_BRANCH),
        None => frame_header(root_id, 0, 0, FRAME_TAG_CLEAR_ALL),
    }
}

/// Frames that rebuild `map` from nothing, for journal compaction.
pub(crate) fn snapshot_frames(root_id: u128, map: &ActivityAttemptMap) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    for (&(bid, aid), meta) in map {
        frames.extend(started_identity_frame(root_id, bid, aid, &meta.started_identity));
        if let Some(closed) = meta.closed_identity.as_deref() {
            frames.extend(closed_identity_frame(root_id, bid, aid, closed));
        }
        if let Some(ref wv) = meta.worker_version {
            frames.push(worker_version_frame(root_id, bid, aid, wv));
        }
        frames.extend(retry_last_frame(root_id, bid, aid, meta));
    }
    frames
}

/// The root a journal frame of this kind belongs to.
#[inline]
pub(crate) fn frame_root_id(body: &[u8]) -> Option<u128> {
    if body.len() < FRAME_HEADER_LEN || body[0] != META_FRAME_ACTIVITY_ATTEMPT {
        return None;
    }
    Some(u128::from_le_bytes(body[1..17].try_into().ok()?))
}

/// Applies one journal frame. A frame that does not parse is skipped, like every other kind.
pub(crate) fn apply_frame(body: &[u8], map: &mut ActivityAttemptMap) {
    if body.len() < FRAME_HEADER_LEN || body[0] != META_FRAME_ACTIVITY_ATTEMPT {
        return;
    }
    let branch_id = u32::from_le_bytes(body[17..21].try_into().unwrap());
    let activity_id = u32::from_le_bytes(body[21..25].try_into().unwrap());
    let rest = &body[FRAME_HEADER_LEN..];
    match body[25] {
        FRAME_TAG_STARTED_IDENTITY => {
            if let Ok(identity) = std::str::from_utf8(rest) {
                map.entry((branch_id, activity_id)).or_default().started_identity =
                    identity.to_string();
            }
        }
        FRAME_TAG_CLOSED_IDENTITY => {
            if let Ok(identity) = std::str::from_utf8(rest) {
                map.entry((branch_id, activity_id)).or_default().closed_identity =
                    Some(identity.to_string());
            }
        }
        FRAME_TAG_WORKER_VERSION => {
            if let Ok(wv) = WorkerVersionStamp::decode(rest) {
                map.entry((branch_id, activity_id)).or_default().worker_version = Some(wv);
            }
        }
        FRAME_TAG_RETRY_LAST if rest.len() >= 10 => {
            let complete_ms = u64::from_le_bytes(rest[0..8].try_into().unwrap());
            let id_len = u16::from_le_bytes(rest[8..10].try_into().unwrap()) as usize;
            if rest.len() < 10 + id_len {
                return;
            }
            let (Ok(identity), Ok(failure)) = (
                std::str::from_utf8(&rest[10..10 + id_len]),
                Failure::decode(&rest[10 + id_len..]),
            ) else {
                return;
            };
            let entry = map.entry((branch_id, activity_id)).or_default();
            entry.last_attempt_complete_ms = complete_ms;
            entry.retry_last_worker_identity = identity.to_string();
            entry.retry_last_failure = Some(failure);
        }
        FRAME_TAG_CLEAR_RETRY_LAST => {
            if let Some(entry) = map.get_mut(&(branch_id, activity_id)) {
                entry.retry_last_failure = None;
                entry.retry_last_worker_identity.clear();
            }
        }
        FRAME_TAG_CLEAR_BRANCH => map.retain(|&(bid, _), _| bid != branch_id),
        FRAME_TAG_CLEAR_ALL => map.clear(),
        _ => {}
    }
}

/// `TimeoutType.String()` as Temporal's Go server prints it.
pub(crate) fn timeout_type_name(timeout_type: i32) -> &'static str {
    match timeout_type {
        TIMEOUT_TYPE_START_TO_CLOSE => "StartToClose",
        TIMEOUT_TYPE_SCHEDULE_TO_START => "ScheduleToStart",
        TIMEOUT_TYPE_SCHEDULE_TO_CLOSE => "ScheduleToClose",
        TIMEOUT_TYPE_HEARTBEAT => "Heartbeat",
        _ => "Unspecified",
    }
}

fn server_timeout_failure(message: String, timeout_type: i32) -> Failure {
    Failure {
        message,
        source: "Server".to_string(),
        failure_info: Some(failure::FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type,
            last_heartbeat_details: None,
        })),
        ..Default::default()
    }
}

/// The failure Temporal keeps for an attempt that timed out and was retried.
pub(crate) fn attempt_timeout_failure(timeout_type: i32) -> Failure {
    server_timeout_failure(
        format!("activity {} timeout", timeout_type_name(timeout_type)),
        timeout_type,
    )
}

/// The failure of `ActivityTaskTimedOut`. A timeout that closes the activity because no retry
/// fits before the schedule-to-close deadline is reported as `ScheduleToClose` with Temporal's
/// "giving up retrying" wording, whichever timer fired, unless the queue wait itself expired.
pub(crate) fn closing_timeout_failure(
    timeout_type: i32,
    retry_state: i32,
    last_heartbeat_details: Option<Payloads>,
    previous_attempt_failure: Option<Failure>,
) -> Failure {
    let mut failure =
        if retry_state == RETRY_STATE_TIMEOUT && timeout_type != TIMEOUT_TYPE_SCHEDULE_TO_START {
            server_timeout_failure(
                NOT_ENOUGH_TIME_FOR_RETRY.to_string(),
                TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
            )
        } else {
            attempt_timeout_failure(timeout_type)
        };
    if let Some(failure::FailureInfo::TimeoutFailureInfo(info)) = failure.failure_info.as_mut() {
        info.last_heartbeat_details = last_heartbeat_details;
    }
    failure.cause = previous_attempt_failure.map(Box::new);
    failure
}

/// `retrypolicy.IsRetryableFailure`.
pub(crate) fn is_retryable_failure(failure: Option<&Failure>, non_retryable_types: &[String]) -> bool {
    let Some(failure) = failure else {
        return true;
    };
    if failure.terminated_failure_info_ref().is_some() || failure.canceled_failure_info_ref().is_some() {
        return false;
    }
    if let Some(info) = failure.timeout_failure_info_ref() {
        let retryable_kind = matches!(
            info.timeout_type,
            TIMEOUT_TYPE_START_TO_CLOSE | TIMEOUT_TYPE_HEARTBEAT
        );
        if !retryable_kind {
            return false;
        }
        let type_name = format!(
            "{TIMEOUT_FAILURE_TYPE_PREFIX}{}",
            timeout_type_name(info.timeout_type)
        );
        return !non_retryable_types.contains(&type_name);
    }
    if let Some(info) = failure.server_failure_info_ref() {
        return !info.non_retryable;
    }
    if let Some(info) = failure.application_failure_info_ref() {
        return !info.non_retryable && !non_retryable_types.contains(&info.r#type);
    }
    true
}

/// What happens to an activity after one of its attempts failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailedAttemptOutcome {
    /// No further attempt: the activity closes with this `RetryState`.
    Close { retry_state: i32 },
    /// The attempt is counted and the activity stays paused.
    StayPaused,
    Retry { backoff_ms: u64 },
}

/// Inputs of [`decide_failed_attempt`] that do not come from the failure itself.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FailedAttemptContext<'a> {
    pub policy: Option<&'a RetryPolicy>,
    pub attempt: u32,
    pub cancel_requested: bool,
    pub paused: bool,
    /// Wall-clock time after which no attempt may be scheduled (schedule time plus
    /// schedule-to-close), when the activity has one.
    pub expiration_ms: Option<u64>,
    pub now_ms: u64,
    /// Interval the retry policy gives for the next attempt.
    pub policy_backoff_ms: u64,
}

/// `MutableStateImpl.RetryActivity` followed by `nextBackoffInterval`, in Temporal's order.
pub(crate) fn decide_failed_attempt(failure: Option<&Failure>, ctx: FailedAttemptContext<'_>) -> FailedAttemptOutcome {
    use FailedAttemptOutcome::{Close, Retry, StayPaused};
    if ctx.cancel_requested {
        return Close { retry_state: RETRY_STATE_CANCEL_REQUESTED };
    }
    let schedule_timeout = failure
        .and_then(|f| f.timeout_failure_info_ref())
        .is_some_and(|info| {
            matches!(
                info.timeout_type,
                TIMEOUT_TYPE_SCHEDULE_TO_START | TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
            )
        });
    if schedule_timeout {
        return Close { retry_state: RETRY_STATE_TIMEOUT };
    }
    let non_retryable_types = ctx
        .policy
        .map(|p| p.non_retryable_error_types.as_slice())
        .unwrap_or(&[]);
    if !is_retryable_failure(failure, non_retryable_types) {
        return Close { retry_state: RETRY_STATE_NON_RETRYABLE_FAILURE };
    }
    if ctx.paused {
        return StayPaused;
    }
    let max_attempts = ctx.policy.map_or(0, |p| p.maximum_attempts);
    if max_attempts > 0 && i64::from(ctx.attempt.max(1)) >= i64::from(max_attempts) {
        return Close { retry_state: RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED };
    }
    // A delay the application asked for replaces the policy's interval and its cap.
    let backoff_ms = failure
        .and_then(|f| f.application_failure_info_ref())
        .and_then(|info| info.next_retry_delay)
        .filter(|d| d.seconds > 0 || d.nanos > 0)
        .map(|d| d.to_millis().max(1))
        .unwrap_or(ctx.policy_backoff_ms);
    let past_expiration = ctx
        .expiration_ms
        .is_some_and(|expires| ctx.now_ms.saturating_add(backoff_ms) > expires);
    if past_expiration {
        return Close { retry_state: RETRY_STATE_TIMEOUT };
    }
    Retry { backoff_ms }
}

/// `RetryState` of an `ActivityTaskFailed` written before the state was recorded with the step:
/// such activities closed either on a non-retryable failure or on their last attempt.
pub(crate) fn legacy_failed_retry_state(failure: &Failure, policy: Option<&RetryPolicy>) -> i32 {
    let non_retryable_types = policy
        .map(|p| p.non_retryable_error_types.as_slice())
        .unwrap_or(&[]);
    if is_retryable_failure(Some(failure), non_retryable_types) {
        RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
    } else {
        RETRY_STATE_NON_RETRYABLE_FAILURE
    }
}

fn truncate_utf8(s: &str, budget: &mut usize) -> String {
    let mut n = s.len().min(*budget);
    while n > 0 && !s.is_char_boundary(n) {
        n -= 1;
    }
    *budget -= n;
    if n > 0 {
        *budget = budget.saturating_sub(4);
    }
    s[..n].to_string()
}

/// `failure.TruncateWithDepth`: earlier fields get the size budget first.
fn truncate_failure(failure: &Failure, mut budget: usize, max_depth: u32) -> Failure {
    let mut out = Failure::default();
    if let Some(info) = failure.application_failure_info_ref() {
        out.failure_info = Some(failure::FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: truncate_utf8(&info.r#type, &mut budget),
                non_retryable: info.non_retryable,
                ..Default::default()
            },
        ));
        budget = budget.saturating_sub(8);
    } else if let Some(info) = failure.server_failure_info_ref() {
        out.failure_info = Some(failure::FailureInfo::ServerFailureInfo(ServerFailureInfo {
            non_retryable: info.non_retryable,
        }));
        budget = budget.saturating_sub(4);
    }
    out.source = truncate_utf8(&failure.source, &mut budget);
    out.message = truncate_utf8(&failure.message, &mut budget);
    out.stack_trace = truncate_utf8(&failure.stack_trace, &mut budget);
    if let Some(cause) = failure.cause.as_deref() {
        if budget > 4 && max_depth > 0 {
            out.cause = Some(Box::new(truncate_failure(cause, budget - 4, max_depth - 1)));
        }
    }
    out
}

/// The form in which a retried attempt's failure is kept: whole up to the size limit, beyond it
/// a server failure wrapping a truncated copy (`truncateRetryableActivityFailure`).
pub(crate) fn retained_retry_failure(failure: &Failure) -> Failure {
    if failure.encoded_len() <= RETAINED_FAILURE_LIMIT_BYTES {
        return failure.clone();
    }
    Failure {
        message: FAILURE_EXCEEDS_LIMIT.to_string(),
        failure_info: Some(failure::FailureInfo::ServerFailureInfo(ServerFailureInfo {
            non_retryable: false,
        })),
        cause: Some(Box::new(truncate_failure(failure, RETAINED_FAILURE_LIMIT_BYTES, 20))),
        ..Default::default()
    }
}

/// `priorities.Merge`: each unset field of `override_with` falls back to `base`.
pub(crate) fn merge_priority(base: Option<&Priority>, override_with: Option<&Priority>) -> Option<Priority> {
    let (Some(base), Some(over)) = (base, override_with) else {
        return override_with.or(base).cloned();
    };
    Some(Priority {
        priority_key: if over.priority_key != 0 { over.priority_key } else { base.priority_key },
        fairness_key: if over.fairness_key.is_empty() {
            base.fairness_key.clone()
        } else {
            over.fairness_key.clone()
        },
        fairness_weight: if over.fairness_weight != 0.0 { over.fairness_weight } else { base.fairness_weight },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app_failure(message: &str, error_type: &str, non_retryable: bool) -> Failure {
        Failure {
            message: message.to_string(),
            failure_info: Some(failure::FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
                r#type: error_type.to_string(),
                non_retryable,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn ctx(policy: Option<&RetryPolicy>, attempt: u32) -> FailedAttemptContext<'_> {
        FailedAttemptContext {
            policy,
            attempt,
            cancel_requested: false,
            paused: false,
            expiration_ms: None,
            now_ms: 1_000,
            policy_backoff_ms: 500,
        }
    }

    #[test]
    fn timeout_wording_matches_temporal() {
        let cases = [
            (TIMEOUT_TYPE_START_TO_CLOSE, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, "activity StartToClose timeout", TIMEOUT_TYPE_START_TO_CLOSE),
            (TIMEOUT_TYPE_HEARTBEAT, RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, "activity Heartbeat timeout", TIMEOUT_TYPE_HEARTBEAT),
            (TIMEOUT_TYPE_SCHEDULE_TO_START, RETRY_STATE_TIMEOUT, "activity ScheduleToStart timeout", TIMEOUT_TYPE_SCHEDULE_TO_START),
            (TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, RETRY_STATE_TIMEOUT, NOT_ENOUGH_TIME_FOR_RETRY, TIMEOUT_TYPE_SCHEDULE_TO_CLOSE),
            (TIMEOUT_TYPE_START_TO_CLOSE, RETRY_STATE_TIMEOUT, NOT_ENOUGH_TIME_FOR_RETRY, TIMEOUT_TYPE_SCHEDULE_TO_CLOSE),
            (TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, RETRY_STATE_CANCEL_REQUESTED, "activity ScheduleToClose timeout", TIMEOUT_TYPE_SCHEDULE_TO_CLOSE),
        ];
        for (timeout_type, retry_state, message, reported_type) in cases {
            let f = closing_timeout_failure(timeout_type, retry_state, None, None);
            assert_eq!(f.message, message);
            assert_eq!(f.source, "Server");
            assert_eq!(f.timeout_failure_info_ref().unwrap().timeout_type, reported_type);
            assert!(f.cause.is_none());
        }
    }

    #[test]
    fn closing_timeout_carries_details_and_previous_failure() {
        let details = Payloads::from_single_bytes(b"7".to_vec());
        let previous = attempt_timeout_failure(TIMEOUT_TYPE_START_TO_CLOSE);
        let f = closing_timeout_failure(
            TIMEOUT_TYPE_HEARTBEAT,
            RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
            Some(details.clone()),
            Some(previous.clone()),
        );
        assert_eq!(f.timeout_failure_info_ref().unwrap().last_heartbeat_details, Some(details));
        let cause = f.cause.as_deref().unwrap();
        assert_eq!(cause, &previous);
        assert_eq!(cause.message, "activity StartToClose timeout");
        assert!(cause.cause.is_none());
    }

    #[test]
    fn failed_attempt_follows_retry_activity_order() {
        use FailedAttemptOutcome::{Close, Retry, StayPaused};
        let policy = RetryPolicy {
            maximum_attempts: 2,
            non_retryable_error_types: vec!["Fatal".to_string()],
            ..Default::default()
        };
        let retryable = app_failure("x", "Transient", false);
        let fatal_type = app_failure("x", "Fatal", false);
        let fatal_flag = app_failure("x", "Transient", true);

        assert_eq!(decide_failed_attempt(Some(&retryable), ctx(Some(&policy), 1)), Retry { backoff_ms: 500 });
        assert_eq!(
            decide_failed_attempt(Some(&retryable), ctx(Some(&policy), 2)),
            Close { retry_state: RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED }
        );
        for f in [&fatal_type, &fatal_flag] {
            assert_eq!(
                decide_failed_attempt(Some(f), ctx(Some(&policy), 1)),
                Close { retry_state: RETRY_STATE_NON_RETRYABLE_FAILURE }
            );
        }
        // A requested cancellation wins over everything, a pause over the attempt limit.
        let mut c = ctx(Some(&policy), 2);
        c.cancel_requested = true;
        c.paused = true;
        assert_eq!(
            decide_failed_attempt(Some(&fatal_flag), c),
            Close { retry_state: RETRY_STATE_CANCEL_REQUESTED }
        );
        c.cancel_requested = false;
        assert_eq!(decide_failed_attempt(Some(&retryable), c), StayPaused);
        assert_eq!(
            decide_failed_attempt(Some(&fatal_flag), c),
            Close { retry_state: RETRY_STATE_NON_RETRYABLE_FAILURE }
        );
        // No room for the interval before the schedule-to-close deadline.
        let mut c = ctx(Some(&policy), 1);
        c.expiration_ms = Some(1_499);
        assert_eq!(decide_failed_attempt(Some(&retryable), c), Close { retry_state: RETRY_STATE_TIMEOUT });
        c.expiration_ms = Some(1_500);
        assert_eq!(decide_failed_attempt(Some(&retryable), c), Retry { backoff_ms: 500 });
    }

    #[test]
    fn next_retry_delay_overrides_the_policy_interval() {
        let mut f = app_failure("x", "T", false);
        if let Some(failure::FailureInfo::ApplicationFailureInfo(info)) = f.failure_info.as_mut() {
            info.next_retry_delay = Some(ProtoDuration::from_millis(9_000));
        }
        assert_eq!(
            decide_failed_attempt(Some(&f), ctx(None, 1)),
            FailedAttemptOutcome::Retry { backoff_ms: 9_000 }
        );
    }

    #[test]
    fn timeout_failures_retry_only_for_start_to_close_and_heartbeat() {
        let none: [String; 0] = [];
        assert!(is_retryable_failure(Some(&attempt_timeout_failure(TIMEOUT_TYPE_START_TO_CLOSE)), &none));
        assert!(is_retryable_failure(Some(&attempt_timeout_failure(TIMEOUT_TYPE_HEARTBEAT)), &none));
        assert!(!is_retryable_failure(Some(&attempt_timeout_failure(TIMEOUT_TYPE_SCHEDULE_TO_START)), &none));
        assert!(!is_retryable_failure(
            Some(&attempt_timeout_failure(TIMEOUT_TYPE_HEARTBEAT)),
            &["TemporalTimeout:Heartbeat".to_string()]
        ));
    }

    #[test]
    fn oversized_retry_failure_is_kept_truncated() {
        let small = app_failure("boom", "T", false);
        assert_eq!(retained_retry_failure(&small), small);
        let mut big = app_failure(&"m".repeat(10_000), "T", false);
        big.stack_trace = "s".repeat(10_000);
        let kept = retained_retry_failure(&big);
        assert_eq!(kept.message, FAILURE_EXCEEDS_LIMIT);
        assert_eq!(kept.server_failure_info_ref().map(|i| i.non_retryable), Some(false));
        let cause = kept.cause.as_deref().unwrap();
        assert_eq!(cause.application_failure_info_ref().unwrap().r#type, "T");
        assert!(cause.encoded_len() <= RETAINED_FAILURE_LIMIT_BYTES + 64);
        assert!(cause.message.len() < 10_000);
    }

    #[test]
    fn journal_frames_round_trip_and_clear() {
        let root = 0xABCD_u128;
        let mut src = ActivityAttemptMap::new();
        src.insert(
            (0, 7),
            ActivityAttemptMeta {
                started_identity: "worker-a".to_string(),
                closed_identity: Some("client-b".to_string()),
                worker_version: Some(WorkerVersionStamp {
                    build_id: "1.0".to_string(),
                    use_versioning: false,
                }),
                retry_last_failure: Some(app_failure("not yet", "ScriptedError", false)),
                retry_last_worker_identity: "worker-a".to_string(),
                last_attempt_complete_ms: 42,
                ..Default::default()
            },
        );
        src.insert((3, 9), ActivityAttemptMeta { started_identity: "w3".to_string(), ..Default::default() });

        let mut restored = ActivityAttemptMap::new();
        for frame in snapshot_frames(root, &src) {
            assert_eq!(frame_root_id(&frame), Some(root));
            apply_frame(&frame, &mut restored);
        }
        let got = &restored[&(0, 7)];
        assert_eq!(got.started_identity, "worker-a");
        assert_eq!(got.closing_identity(), "client-b");
        assert_eq!(
            got.worker_version,
            Some(WorkerVersionStamp {
                build_id: "1.0".to_string(),
                use_versioning: false,
            })
        );
        assert_eq!(got.retry_last_failure, src[&(0, 7)].retry_last_failure);
        assert_eq!(got.last_attempt_complete_ms, 42);
        assert_eq!(restored[&(3, 9)].closing_identity(), "w3");
        assert_eq!(restored[&(3, 9)].worker_version, None);

        apply_frame(&clear_retry_last_frame(root, 0, 7), &mut restored);
        assert!(restored[&(0, 7)].retry_last_failure.is_none());
        assert_eq!(restored[&(0, 7)].last_attempt_complete_ms, 42);
        apply_frame(&clear_frame(root, Some(3)), &mut restored);
        assert!(restored.contains_key(&(0, 7)) && !restored.contains_key(&(3, 9)));
        apply_frame(&clear_frame(root, None), &mut restored);
        assert!(restored.is_empty());
        // A truncated frame is ignored instead of applied half-way.
        apply_frame(&[META_FRAME_ACTIVITY_ATTEMPT, 1, 2], &mut restored);
        assert!(restored.is_empty());
    }

    #[test]
    fn priority_fields_fall_back_to_the_workflow() {
        let wf = Priority { priority_key: 1, fairness_key: "superfair".to_string(), fairness_weight: 3.5 };
        let act = Priority { priority_key: 5, ..Default::default() };
        let merged = merge_priority(Some(&wf), Some(&act)).unwrap();
        assert_eq!((merged.priority_key, merged.fairness_key.as_str(), merged.fairness_weight), (5, "superfair", 3.5));
        assert_eq!(merge_priority(Some(&wf), None), Some(wf.clone()));
        assert_eq!(merge_priority(None, Some(&act)), Some(act));
        assert_eq!(merge_priority(None, None), None);
    }
}

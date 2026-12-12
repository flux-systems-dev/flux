//! `ShardCore`: Synchronous, Event-Fused, Zero-Allocation Durable Execution State Machine.
//!
//! Integrates `SegmentedWal`, `Blake3CasArena`, `DagArena` (`fork(N)`), `HierarchicalTimingWheel`,
//! `ColdSleepStore`, and `LocalCommitTracker` on a single pinned CPU core.

use crate::cold_tier::{ColdSleepStore, ExecutionKey};
use crate::dag::{
    DagArena, FusedStepKind, HotStepEntry, STEP_AUX_ACT_FLAG_BITS, STEP_AUX_ACT_RETRY_STATE_MASK,
    STEP_AUX_ACT_RETRY_STATE_SHIFT, STEP_AUX_ACT_WAS_STARTED, STEP_AUX_SAME_TURN_CONT,
};
use crate::exec_table::FixedExecTable;
use crate::ready_queue::{FairReadyQueues, MIXED_TQ_HASH, UNCLASSIFIED_TQ_HASH};
use crate::refusal::ExecutionRefusal;
pub const CLUSTER_REPLICAS: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaRole {
    Leader,
    Follower,
    Candidate,
}

/// Placeholder unit type preserving single-node method signatures with zero consensus wire frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicationMsg;

/// Single-node local NVMe WAL durability watermark tracker (zero heap allocations).
#[derive(Clone, Copy, Debug)]
pub struct LocalCommitTracker {
    term: u64,
    committed_lsn: Option<u64>,
}

impl LocalCommitTracker {
    #[inline]
    pub fn single_node(term: u64) -> Self {
        Self {
            term,
            committed_lsn: None,
        }
    }

    #[inline]
    pub fn self_id(&self) -> u8 {
        0
    }

    #[inline]
    pub fn cluster_size(&self) -> u8 {
        1
    }

    #[inline]
    pub fn role(&self) -> ReplicaRole {
        ReplicaRole::Leader
    }

    #[inline]
    pub fn term(&self) -> u64 {
        self.term
    }

    #[inline]
    pub fn voted_for_u32(&self) -> u32 {
        0
    }

    #[inline]
    pub fn committed_lsn(&self) -> Option<u64> {
        self.committed_lsn
    }

    #[inline]
    pub fn first_current_term_lsn(&self) -> Option<u64> {
        Some(0)
    }

    #[inline]
    pub fn advance_commit_floor(&mut self, floor_lsn: u64) {
        if self.committed_lsn.is_none_or(|prev| floor_lsn > prev) {
            self.committed_lsn = Some(floor_lsn);
        }
    }

    #[inline]
    pub fn replica_durable_lsn(&self, replica_id: u8) -> Option<u64> {
        if replica_id == 0 {
            self.committed_lsn
        } else {
            None
        }
    }

    #[inline]
    pub fn seed_recovered_lsn(&mut self, local_lsn: Option<u64>) {
        self.committed_lsn = local_lsn;
    }

    #[inline]
    pub fn on_local_durable(&mut self, prefix_lsn: u64) -> Option<u64> {
        if self.committed_lsn.is_none_or(|prev| prefix_lsn > prev) {
            self.committed_lsn = Some(prefix_lsn);
            Some(prefix_lsn)
        } else {
            None
        }
    }
}
use crate::timer_wheel::{FiredTimer, HierarchicalTimingWheel, TimerHandle, TimerKind};
use flux_io::{DmaBufferPool, FixedSlab, HugeArena, IoCompletion, IoDriver, INVALID_SLAB_IDX};
use flux_wal::{
    compute_segment_genesis_mac, Blake3CasArena, CasTicket, RecordFrameHeader,
    SegmentedWal, SuperBlockData, SuperBlockStore, WalAppendError, MAX_INLINE_PAYLOAD_BYTES,
    SUPERBLOCK_FILE_BYTES, WAL_COMPLETION_TAG_MASK, WAL_WRITE_USER_DATA_TAG,
};
use std::collections::VecDeque;
use std::io;
use std::path::Path;

// Compact WAL Record Kinds (Event Fusion — only causality boundaries hit NVMe!)
pub const WAL_REC_WORKFLOW_STARTED: u16 = 1;
pub const WAL_REC_TURN_SCHEDULE_ACTIVITY: u16 = 2;
pub const WAL_REC_ACTIVITY_COMPLETED: u16 = 3;
pub const WAL_REC_WORKFLOW_COMPLETED: u16 = 4;
pub const WAL_REC_FORK_COMMITTED: u16 = 5;
pub const WAL_REC_BRANCH_PRUNED: u16 = 6;
pub const WAL_REC_TIMER_FIRED: u16 = 7;
pub const WAL_REC_TURN_START_TIMER: u16 = 8;
pub const WAL_REC_WORKFLOW_SIGNALED: u16 = 9;
pub const WAL_REC_TIMER_CANCELED: u16 = 10;
pub const WAL_REC_ACTIVITY_FAILED: u16 = 11;
pub const WAL_REC_TURN_EMPTY: u16 = 12;
pub const WAL_REC_WORKFLOW_FAILED: u16 = 13;
pub const WAL_REC_BRANCH_CHECKPOINT: u16 = 14;
pub const WAL_REC_WORKFLOW_CANCEL_REQUESTED: u16 = 15;
pub const WAL_REC_WORKFLOW_CANCELED: u16 = 16;
pub const WAL_REC_ACTIVITY_RETRY: u16 = 17;
pub const WAL_REC_MARKER_RECORDED: u16 = 18;
pub const WAL_REC_WORKFLOW_CONTINUED_AS_NEW: u16 = 19;
pub const WAL_REC_WORKFLOW_TERMINATED: u16 = 20;
pub const WAL_REC_ACTIVITY_TIMED_OUT: u16 = 21;
pub const WAL_REC_UPSERT_SEARCH_ATTRIBUTES: u16 = 22;
pub const WAL_REC_ACTIVITY_CANCEL_REQUESTED: u16 = 23;
pub const WAL_REC_ACTIVITY_CANCELED: u16 = 24;
pub const WAL_REC_CHILD_WORKFLOW_INITIATED: u16 = 25;
pub const WAL_REC_CHILD_WORKFLOW_STARTED: u16 = 26;
pub const WAL_REC_CHILD_WORKFLOW_START_FAILED: u16 = 27;
pub const WAL_REC_CHILD_WORKFLOW_COMPLETED: u16 = 28;
pub const WAL_REC_CHILD_WORKFLOW_FAILED: u16 = 29;
pub const WAL_REC_CHILD_WORKFLOW_CANCELED: u16 = 30;
pub const WAL_REC_CHILD_WORKFLOW_TERMINATED: u16 = 31;
pub const WAL_REC_CANCEL_EXTERNAL_INITIATED: u16 = 32;
pub const WAL_REC_EXTERNAL_CANCEL_REQUESTED: u16 = 33;
pub const WAL_REC_SIGNAL_EXTERNAL_INITIATED: u16 = 34;
pub const WAL_REC_SIGNAL_EXTERNAL_FAILED: u16 = 35;
pub const WAL_REC_EXTERNAL_WORKFLOW_SIGNALED: u16 = 36;
pub const WAL_REC_WORKFLOW_UPDATE_ACCEPTED: u16 = 37;
pub const WAL_REC_WORKFLOW_UPDATE_COMPLETED: u16 = 38;
pub const WAL_REC_CANCEL_EXTERNAL_FAILED: u16 = 39;
pub const WAL_REC_WORKFLOW_TIMED_OUT: u16 = 40;
pub const WAL_REC_CHILD_WORKFLOW_TIMED_OUT: u16 = 41;
pub const WAL_REC_LEADER_NOOP: u16 = 42;
pub const WAL_REC_ARCHIVED_TERMINAL: u16 = 43;
pub const WAL_REC_APP_META: u16 = 44;
pub const WAL_REC_DIRTY_WFT_WAKEUP: u16 = 45;
pub const WAL_REC_ACTIVITY_STARTED: u16 = 46;
pub const WAL_REC_ACTIVITY_LEASE_ABORTED: u16 = 47;

pub const APP_META_INLINE_MAX_BYTES: usize = 1024;
pub type AppMetaCheckpointCallback = Box<dyn FnMut() -> Vec<Vec<u8>> + Send>;
pub type ShardEngine = ShardCore;

const REC_FLAG_HAS_CAS_TICKET: u16 = 1 << 0;
const REC_FLAG_SAME_TURN_CONT: u16 = 1 << 1;
const REC_FLAG_HAS_EPOCH_TS: u16 = 1 << 2;
const REC_FLAG_WAKE_FORK_TIMERS: u16 = 1 << 3;
/// `WAL_REC_ACTIVITY_FAILED` keeps the closing `RetryState` in flag bits 4..=7 (`0` = not recorded).
/// `WAL_REC_ACTIVITY_RETRY` uses the same bits for `last_timeout_type`; the two kinds never mix.
const REC_FLAG_ACT_RETRY_STATE_SHIFT: u16 = 4;
const REC_FLAG_ACT_WAS_STARTED: u16 = 1 << 14;
const REC_FLAG_HAS_ACT_STARTED_TS: u16 = 1 << 15;

const ACT_STATE_QUEUED: u8 = 0;
pub const ACT_STATE_LEASED: u8 = 1;
const ACT_STATE_BACKOFF: u8 = 2;
pub const ACT_STATE_MASK: u8 = 0x0F;
/// `ResetActivity` reached this activity while an attempt was running. The worker is told on
/// its next heartbeat; the bit goes with the attempt.
pub const ACT_FLAG_RESET: u8 = 0x10;
pub const ACT_FLAG_PAUSED: u8 = 0x20;
pub const ACT_FLAG_CANCEL_REQUESTED: u8 = 0x40;
const ACT_FLAG_WAS_STARTED: u8 = 0x80;
const NO_DL_SLOT: u16 = u16::MAX;
/// `ActivityTimedOut` body: `timeout_type: i32`, `retry_state: i32`, then the previous
/// attempt's timeout type and three reserved bytes. Builds before the ninth byte wrote 8.
const ACT_TIMED_OUT_BODY_LEN: usize = 12;
const MAX_WAL_CAS_PINS: usize = 4096;

#[inline]
fn encode_wft_delta_flags(now_ms: u64, wft_started_ms: u64) -> u16 {
    if wft_started_ms > 0 && now_ms >= wft_started_ms {
        let delta = (now_ms - wft_started_ms).min(4094) as u16;
        (delta + 1) << 4
    } else {
        0
    }
}

#[inline]
fn decode_wft_started_from_flags(flags: u16, rec_ts: u64) -> u64 {
    let enc = (flags >> 4) & 0x0FFF;
    if enc > 0 && rec_ts > 0 {
        rec_ts.saturating_sub((enc - 1) as u64)
    } else {
        0
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionStatus {
    /// Waiting for or executing a deterministic Workflow Task turn on a worker.
    WorkflowTurnReady = 1,
    /// Waiting for an external Activity / Tool execution result.
    WaitingActivity = 2,
    /// Completed terminally.
    Completed = 3,
    /// Speculative branch pruned / aborted.
    Pruned = 4,
    /// Failed terminally via `FailWorkflowExecution`.
    Failed = 5,
    /// Canceled terminally via `CancelWorkflowExecution`.
    Canceled = 6,
    /// Closed via `ContinueAsNewWorkflowExecution` into a linked successor run.
    ContinuedAsNew = 7,
    /// Terminated externally via `TerminateWorkflowExecution` or `TERMINATE_EXISTING`.
    Terminated = 8,
    /// Timed out by server (`workflow_run_timeout` or `workflow_execution_timeout`).
    TimedOut = 9,
}

impl ExecutionStatus {
    #[inline]
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed
                | Self::Failed
                | Self::Canceled
                | Self::ContinuedAsNew
                | Self::Terminated
                | Self::TimedOut
        )
    }
}

pub const MAX_PARALLEL_ACTIVITIES_PER_EXEC: usize = 2000;
pub const MAX_USER_TIMERS_PER_EXEC: usize = 2000;
const MAX_COLD_SNAP_TIMERS: usize = 128;
const COLD_SNAP_BUF_LEN: usize = 2048;

/// Zero-allocation inline small-buffer (`0 B/op` for `<= N` concurrent items; spills to a single
/// contiguous `MAX`-capacity heap buffer only when a workflow fans out beyond `N` items).
#[derive(Clone, Debug)]
pub struct SmallBuf<T: Copy, const N: usize, const MAX: usize> {
    inline: [T; N],
    overflow: Vec<T>,
    init: T,
}

impl<T: Copy, const N: usize, const MAX: usize> SmallBuf<T, N, MAX> {
    #[inline]
    pub const fn filled(init: T) -> Self {
        Self {
            inline: [init; N],
            overflow: Vec::new(),
            init,
        }
    }

    #[inline]
    pub fn reset_in_place(&mut self, val: T) {
        self.init = val;
        self.inline.fill(val);
        if !self.overflow.is_empty() {
            self.overflow.fill(val);
        }
    }

    #[cold]
    #[inline(never)]
    fn spill_to_heap(&mut self) {
        let mut v = Vec::with_capacity(MAX);
        v.extend_from_slice(&self.inline);
        v.resize(MAX, self.init);
        self.overflow = v;
    }
}

impl<T: Copy, const N: usize, const MAX: usize> std::ops::Index<usize> for SmallBuf<T, N, MAX> {
    type Output = T;

    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        if self.overflow.is_empty() {
            if index < N {
                &self.inline[index]
            } else if index < MAX {
                &self.init
            } else {
                &self.inline[index]
            }
        } else {
            &self.overflow[index]
        }
    }
}

impl<T: Copy, const N: usize, const MAX: usize> std::ops::IndexMut<usize> for SmallBuf<T, N, MAX> {
    #[inline]
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        if self.overflow.is_empty() {
            if index < N {
                return &mut self.inline[index];
            }
            self.spill_to_heap();
        }
        &mut self.overflow[index]
    }
}

impl<T: Copy, const N: usize, const MAX: usize> std::ops::Index<std::ops::RangeTo<usize>>
    for SmallBuf<T, N, MAX>
{
    type Output = [T];

    #[inline]
    fn index(&self, range: std::ops::RangeTo<usize>) -> &Self::Output {
        if self.overflow.is_empty() {
            &self.inline[..range.end]
        } else {
            &self.overflow[..range.end]
        }
    }
}

impl<T: Copy, const N: usize, const MAX: usize> std::ops::IndexMut<std::ops::RangeTo<usize>>
    for SmallBuf<T, N, MAX>
{
    #[inline]
    fn index_mut(&mut self, range: std::ops::RangeTo<usize>) -> &mut Self::Output {
        if self.overflow.is_empty() {
            if range.end <= N {
                return &mut self.inline[..range.end];
            }
            self.spill_to_heap();
        }
        &mut self.overflow[..range.end]
    }
}

/// Activity timeout and retry budget parameters attached to an in-flight activity.
#[derive(Clone, Copy, Debug, Default)]
pub struct ActivityDeadlineSpec {
    pub schedule_to_close_ms: u64,
    pub schedule_to_start_ms: u64,
    pub start_to_close_ms: u64,
    pub heartbeat_ms: u64,
    pub max_attempts: u32,
    pub initial_backoff_ms: u32,
    pub max_backoff_ms: u32,
    pub backoff_coeff_x100: u16,
    pub scheduled_at_ms: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ActivityDeadlineSlot {
    pub type_hash: u32,
    pub max_attempts: u32,
    pub scheduled_at_ms: u64,
    pub attempt_queued_at_ms: u64,
    pub current_attempt_started_ms: u64,
    pub retry_due_ms: u64,
    pub schedule_to_close_ms: u64,
    pub schedule_to_start_ms: u64,
    pub start_to_close_ms: u64,
    pub heartbeat_ms: u64,
    pub last_heartbeat_ms: u64,
    pub initial_backoff_ms: u32,
    pub max_backoff_ms: u32,
    pub backoff_coeff_x100: u16,
    /// TimeoutType (`1` = `StartToClose`, `4` = `Heartbeat`) that triggered the most recent retry.
    pub last_timeout_type: u8,
}

/// A workflow task whose worker did not answer before its start-to-close timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredWftLease {
    pub key: ExecutionKey,
    pub started_ms: u64,
    pub lease_step_seq: u32,
}

/// An expired lease is identified by the execution it belonged to.
impl PartialEq<ExecutionKey> for ExpiredWftLease {
    #[inline]
    fn eq(&self, key: &ExecutionKey) -> bool {
        self.key == *key
    }
}

/// Read-only snapshot of an in-flight or retrying activity on an `ExecutionSlot`, including
/// `last_timeout_type` (`1` = `StartToClose`, `4` = `Heartbeat`) during retry backoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingActivitySnapshot {
    pub activity_id: u32,
    pub state_flags: u8,
    pub attempt: u32,
    pub max_attempts: u32,
    pub scheduled_at_ms: u64,
    pub current_attempt_started_ms: u64,
    pub retry_due_ms: u64,
    pub last_timeout_type: u8,
}

/// What a worker heartbeating an activity must be told, and what decides whether a failed
/// attempt may be retried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PendingActivityControl {
    /// An attempt is out with a worker.
    pub running: bool,
    pub paused: bool,
    /// `ResetActivity` reached the attempt that is running.
    pub reset: bool,
    pub cancel_requested: bool,
}

impl PendingActivitySnapshot {
    #[inline]
    pub fn last_timeout_label(&self) -> Option<&'static str> {
        match self.last_timeout_type {
            1 => Some("Activity StartToClose timeout"),
            2 => Some("Activity ScheduleToStart timeout"),
            3 => Some("Activity ScheduleToClose timeout"),
            4 => Some("Activity Heartbeat timeout"),
            _ => None,
        }
    }
}

/// Cache-aligned hot execution state machine slot inside `FixedSlab<ExecutionSlot>`.
#[repr(C, align(64))]
#[derive(Clone, Debug)]
pub struct ExecutionSlot {
    pub key: ExecutionKey,
    pub workflow_type_hash: u64,
    pub dag_head_chunk_idx: u32,
    pub next_step_seq: u32,
    pub billable_step_count: u32,
    pub pending_activity_id: u32,
    pub pending_activity_type_hash: u32,
    pub activity_attempt: u32,
    pub active_timer: TimerHandle,
    pub user_sleep_timer: TimerHandle,
    pub leased_wft_epoch: u32,
    /// `next_step_seq` when the current (or most recent) workflow task was handed out. Steps at
    /// or after it arrived while that task was started: its worker has not seen them.
    pub leased_wft_step_seq: u32,
    pub last_active_ms: u64,
    pub leased_wft_started_ms: u64,
    pub last_completed_wft_started_ms: u64,
    pub created_lsn: u64,
    pub pending_commit_lsn: u64,
    pub extra_act_ids: SmallBuf<u32, 32, MAX_PARALLEL_ACTIVITIES_PER_EXEC>,
    pub extra_act_timers: SmallBuf<TimerHandle, 32, MAX_PARALLEL_ACTIVITIES_PER_EXEC>,
    pub extra_act_dl_idx: SmallBuf<u16, 32, MAX_PARALLEL_ACTIVITIES_PER_EXEC>,
    pub extra_act_attempts: SmallBuf<u32, 32, MAX_PARALLEL_ACTIVITIES_PER_EXEC>,
    pub extra_act_leased: SmallBuf<u8, 32, MAX_PARALLEL_ACTIVITIES_PER_EXEC>,
    pub extra_act_count: u16,
    pub user_timer_ids: SmallBuf<u32, 32, MAX_USER_TIMERS_PER_EXEC>,
    pub user_timer_handles: SmallBuf<TimerHandle, 32, MAX_USER_TIMERS_PER_EXEC>,
    pub wf_tq_hash: u32,
    pub act_tq_hash: u32,
    pub user_timer_count: u16,
    pub status: ExecutionStatus,
    pub workflow_task_leased: bool,
    pub activity_task_leased: bool,
    pub in_wf_ready_queue: bool,
    pub in_act_ready_queue: bool,
    pub in_quorum_wakeup: bool,
    pub dirty_wft_wakeup: bool,
    pub in_term_lru: bool,
    pub in_multi_cmd_batch: bool,
    pub batch_has_step: bool,
    pub act_tq_dirty: bool,
}

impl ExecutionSlot {
    #[inline]
    pub fn new_ready(
        key: ExecutionKey,
        workflow_type_hash: u64,
        dag_head_chunk_idx: u32,
        next_step_seq: u32,
        now_ms: u64,
        lsn: u64,
    ) -> Self {
        Self {
            key,
            workflow_type_hash,
            dag_head_chunk_idx,
            next_step_seq,
            billable_step_count: 0,
            pending_activity_id: 0,
            pending_activity_type_hash: 0,
            activity_attempt: 0,
            active_timer: TimerHandle::NONE,
            user_sleep_timer: TimerHandle::NONE,
            leased_wft_epoch: 0,
            leased_wft_step_seq: 0,
            last_active_ms: now_ms,
            leased_wft_started_ms: 0,
            last_completed_wft_started_ms: 0,
            created_lsn: lsn,
            pending_commit_lsn: lsn,
            extra_act_ids: SmallBuf::filled(0),
            extra_act_timers: SmallBuf::filled(TimerHandle::NONE),
            extra_act_dl_idx: SmallBuf::filled(NO_DL_SLOT),
            extra_act_attempts: SmallBuf::filled(0),
            extra_act_leased: SmallBuf::filled(ACT_STATE_QUEUED),
            extra_act_count: 0,
            user_timer_ids: SmallBuf::filled(0),
            user_timer_handles: SmallBuf::filled(TimerHandle::NONE),
            wf_tq_hash: UNCLASSIFIED_TQ_HASH,
            act_tq_hash: UNCLASSIFIED_TQ_HASH,
            user_timer_count: 0,
            status: ExecutionStatus::WorkflowTurnReady,
            workflow_task_leased: false,
            activity_task_leased: false,
            in_wf_ready_queue: false,
            in_act_ready_queue: false,
            in_quorum_wakeup: false,
            dirty_wft_wakeup: false,
            in_term_lru: false,
            in_multi_cmd_batch: false,
            batch_has_step: false,
            act_tq_dirty: false,
        }
    }

    /// Allocate the next monotonic step sequence and increment `billable_step_count` iff
    /// `kind.is_billable_step()`.
    #[inline]
    pub fn alloc_step_seq(&mut self, kind: FusedStepKind) -> u32 {
        let seq = self.next_step_seq;
        self.next_step_seq = seq + 1;
        if kind.is_billable_step() {
            self.billable_step_count = self.billable_step_count.saturating_add(1);
        }
        seq
    }

    #[inline]
    pub fn upsert_user_timer(&mut self, timer_id: u32, handle: TimerHandle) -> TimerHandle {
        let c = self.user_timer_count as usize;
        for i in 0..c {
            if self.user_timer_ids[i] == timer_id {
                let prev = self.user_timer_handles[i];
                self.user_timer_handles[i] = handle;
                self.user_sleep_timer = self.user_timer_handles[0];
                return prev;
            }
        }
        if c < MAX_USER_TIMERS_PER_EXEC {
            self.user_timer_ids[c] = timer_id;
            self.user_timer_handles[c] = handle;
            self.user_timer_count += 1;
            self.user_sleep_timer = self.user_timer_handles[0];
        }
        TimerHandle::NONE
    }

    #[inline]
    pub fn remove_user_timer(&mut self, timer_id: u32) -> TimerHandle {
        let c = self.user_timer_count as usize;
        for i in 0..c {
            if self.user_timer_ids[i] == timer_id {
                let prev = self.user_timer_handles[i];
                let last = c - 1;
                self.user_timer_ids[i] = self.user_timer_ids[last];
                self.user_timer_handles[i] = self.user_timer_handles[last];
                self.user_timer_ids[last] = 0;
                self.user_timer_handles[last] = TimerHandle::NONE;
                self.user_timer_count -= 1;
                self.user_sleep_timer = if self.user_timer_count > 0 {
                    self.user_timer_handles[0]
                } else {
                    TimerHandle::NONE
                };
                return prev;
            }
        }
        TimerHandle::NONE
    }

    #[inline]
    pub fn cancel_all_user_timers(&mut self, wheel: &mut HierarchicalTimingWheel) {
        let _ = wheel.cancel(self.user_sleep_timer);
        self.user_sleep_timer = TimerHandle::NONE;
        for i in 0..(self.user_timer_count as usize) {
            let _ = wheel.cancel(self.user_timer_handles[i]);
            self.user_timer_handles[i] = TimerHandle::NONE;
            self.user_timer_ids[i] = 0;
        }
        self.user_timer_count = 0;
    }

    #[inline]
    pub fn push_pending_activity(&mut self, act_id: u32, type_hash: u32) {
        self.push_pending_activity_full(act_id, type_hash, TimerHandle::NONE, NO_DL_SLOT);
    }

    #[inline]
    pub fn push_pending_activity_with_timer(
        &mut self,
        act_id: u32,
        type_hash: u32,
        timer: TimerHandle,
    ) {
        self.push_pending_activity_full(act_id, type_hash, timer, NO_DL_SLOT);
    }

    #[inline]
    fn push_pending_activity_full(
        &mut self,
        act_id: u32,
        type_hash: u32,
        timer: TimerHandle,
        dl_idx: u16,
    ) {
        let c = self.extra_act_count as usize;
        if c < MAX_PARALLEL_ACTIVITIES_PER_EXEC && !self.extra_act_ids[..c].contains(&act_id) {
            self.extra_act_ids[c] = act_id;
            self.extra_act_timers[c] = timer;
            self.extra_act_dl_idx[c] = dl_idx;
            self.extra_act_attempts[c] = 1;
            self.extra_act_leased[c] = ACT_STATE_QUEUED;
            self.extra_act_count += 1;
        }
        if self.extra_act_count > 0 {
            self.pending_activity_id = self.extra_act_ids[0];
        }
        if self.extra_act_count == 1 {
            self.pending_activity_type_hash = type_hash;
        }
        self.activity_attempt = 1;
        self.activity_task_leased = !self.has_unleased_activity();
    }

    #[inline]
    pub fn has_activity(&self, act_id: u32) -> bool {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                return true;
            }
        }
        false
    }

    #[inline]
    pub fn has_leased_activity(&self, act_id: u32) -> bool {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                return (self.extra_act_leased[i] & ACT_STATE_MASK) == ACT_STATE_LEASED;
            }
        }
        false
    }

    #[inline]
    pub fn has_unleased_activity(&self) -> bool {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if (self.extra_act_leased[i] & (ACT_STATE_MASK | ACT_FLAG_PAUSED)) == ACT_STATE_QUEUED {
                return true;
            }
        }
        false
    }

    #[inline]
    fn remove_pending_activity_full(&mut self, act_id: u32) -> (u32, TimerHandle, u16, bool) {
        let c = self.extra_act_count as usize;
        let mut att = 1u32;
        let mut th = TimerHandle::NONE;
        let mut dl = NO_DL_SLOT;
        let mut was_started = false;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                att = self.extra_act_attempts[i].max(1);
                th = self.extra_act_timers[i];
                dl = self.extra_act_dl_idx[i];
                was_started = (self.extra_act_leased[i] & ACT_FLAG_WAS_STARTED) != 0;
                let last = c - 1;
                self.extra_act_ids[i] = self.extra_act_ids[last];
                self.extra_act_timers[i] = self.extra_act_timers[last];
                self.extra_act_dl_idx[i] = self.extra_act_dl_idx[last];
                self.extra_act_attempts[i] = self.extra_act_attempts[last];
                self.extra_act_leased[i] = self.extra_act_leased[last];
                self.extra_act_timers[last] = TimerHandle::NONE;
                self.extra_act_dl_idx[last] = NO_DL_SLOT;
                self.extra_act_attempts[last] = 0;
                self.extra_act_leased[last] = ACT_STATE_QUEUED;
                self.extra_act_count -= 1;
                break;
            }
        }
        if self.extra_act_count > 0 {
            self.pending_activity_id = self.extra_act_ids[0];
            self.activity_task_leased = !self.has_unleased_activity();
        } else {
            self.pending_activity_id = 0;
            self.pending_activity_type_hash = 0;
            self.activity_attempt = 0;
            self.act_tq_hash = UNCLASSIFIED_TQ_HASH;
            self.act_tq_dirty = false;
            self.activity_task_leased = false;
        }
        (att, th, dl, was_started)
    }

    #[inline]
    pub fn remove_pending_activity(&mut self, act_id: u32) -> u32 {
        self.remove_pending_activity_full(act_id).0
    }

    #[inline]
    pub fn remove_pending_activity_with_timer(&mut self, act_id: u32) -> (u32, TimerHandle) {
        let (att, th, _, _) = self.remove_pending_activity_full(act_id);
        (att, th)
    }

    #[inline]
    pub fn current_attempt_for_activity(&self, act_id: u32) -> u32 {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                return self.extra_act_attempts[i].max(1);
            }
        }
        self.activity_attempt.max(1)
    }

    #[inline]
    pub fn bump_retry_for_activity(&mut self, act_id: u32) -> u32 {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                let flag_bits = self.extra_act_leased[i]
                    & (ACT_FLAG_WAS_STARTED | ACT_FLAG_CANCEL_REQUESTED | ACT_FLAG_PAUSED);
                self.extra_act_leased[i] = flag_bits | ACT_STATE_QUEUED;
                self.extra_act_attempts[i] = self.extra_act_attempts[i].max(1).saturating_add(1);
                self.activity_task_leased = !self.has_unleased_activity();
                return self.extra_act_attempts[i];
            }
        }
        0
    }

    #[inline]
    pub fn arm_retry_for_activity(
        &mut self,
        act_id: u32,
        due_ms: u64,
        backoff_timer: TimerHandle,
    ) -> (u32, TimerHandle, u16) {
        let c = self.extra_act_count as usize;
        if let Some(i) = (0..c).find(|&i| self.extra_act_ids[i] == act_id) {
            let prev_th = self.extra_act_timers[i];
            let dl_idx = self.extra_act_dl_idx[i];
            let flag_bits = self.extra_act_leased[i]
                & (ACT_FLAG_WAS_STARTED | ACT_FLAG_CANCEL_REQUESTED | ACT_FLAG_PAUSED);
            let next_att = self.extra_act_attempts[i].max(1).saturating_add(1);
            self.extra_act_attempts[i] = next_att;
            if (flag_bits & ACT_FLAG_PAUSED) != 0 {
                self.extra_act_timers[i] = TimerHandle::NONE;
                self.extra_act_leased[i] = flag_bits | ACT_STATE_QUEUED;
                self.activity_task_leased = !self.has_unleased_activity();
            } else if due_ms > 0 {
                self.extra_act_timers[i] = backoff_timer;
                self.extra_act_leased[i] = flag_bits | ACT_STATE_BACKOFF;
                self.activity_task_leased = !self.has_unleased_activity();
            } else {
                self.extra_act_timers[i] = backoff_timer;
                self.extra_act_leased[i] = flag_bits | ACT_STATE_QUEUED;
                self.activity_task_leased = false;
            }
            return (next_att, prev_th, dl_idx);
        }
        (0, TimerHandle::NONE, NO_DL_SLOT)
    }

    #[inline]
    pub fn mark_activity_backoff_ready(&mut self, act_id: u32) -> Option<usize> {
        let c = self.extra_act_count as usize;
        for i in 0..c {
            if self.extra_act_ids[i] == act_id {
                let flag_bits = self.extra_act_leased[i]
                    & (ACT_FLAG_WAS_STARTED | ACT_FLAG_CANCEL_REQUESTED | ACT_FLAG_PAUSED);
                self.extra_act_leased[i] = flag_bits | ACT_STATE_QUEUED;
                self.extra_act_timers[i] = TimerHandle::NONE;
                if (flag_bits & ACT_FLAG_PAUSED) != 0 {
                    self.activity_task_leased = !self.has_unleased_activity();
                    return None;
                }
                self.activity_task_leased = false;
                return Some(i);
            }
        }
        None
    }
}

/// One history step in the form the WAL stores it: record kind, frame flags and payload.
struct EncodedStepRecord {
    kind: u16,
    flags: u16,
    buf: [u8; 48 + 256],
    len: usize,
    cas_ticket: Option<CasTicket>,
}

/// Ready task dispatched directly into a parked worker stream the microsecond quorum commits!
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchedWorkflowTask {
    pub key: ExecutionKey,
    pub workflow_type_hash: u64,
    pub step_seq: u32,
    pub lease_epoch: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchedActivityTask {
    pub key: ExecutionKey,
    pub activity_id: u32,
    pub activity_type_hash: u32,
    pub step_seq: u32,
    pub attempt: u32,
}

#[derive(Clone, Copy)]
struct PendingQuorumWakeup {
    required_lsn: u64,
    slot_idx: u32,
    key: ExecutionKey,
    wake_workflow_queue: bool,
    wake_activity_queue: bool,
}

/// Compact terminal execution summary retained in `HugeArena` after an older closed workflow is
/// evicted from the hot `ExecutionSlot` slab, preserving `handle.result()` & reuse-policy checks
/// across millions of workflows with `0` heap allocations!
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ArchivedTerminalSummary {
    pub key: ExecutionKey,
    pub workflow_type_hash: u64,
    pub created_lsn: u64,
    pub closed_lsn: u64,
    pub started_at_ms: u64,
    pub closed_at_ms: u64,
    pub wft_started_ms: u64,
    pub last_step_seq: u32,
    pub billable_step_count: u32,
    pub inline_len: u16,
    pub status_raw: u8,
    pub is_cas_ticket: bool,
    pub payload_evicted: bool,
    pub inline_bytes: [u8; 256],
}

impl ArchivedTerminalSummary {
    #[inline]
    pub fn from_slot(slot: &ExecutionSlot, dag: &DagArena) -> Self {
        let started_at_ms = dag
            .first_step_of_lineage(slot.dag_head_chunk_idx)
            .map(|s| s.timestamp_ms)
            .unwrap_or(slot.last_active_ms);
        let mut inline_bytes = [0u8; 256];
        let mut inline_len = 0u16;
        let mut is_cas_ticket = false;
        let mut closed_at_ms = slot.last_active_ms;
        let mut closed_lsn = slot.pending_commit_lsn;
        let mut wft_started_ms = slot.last_completed_wft_started_ms;
        if let Some(last_st) = dag.last_step_of_lineage(slot.dag_head_chunk_idx) {
            inline_len = last_st.inline_len;
            is_cas_ticket = last_st.is_cas_ticket;
            inline_bytes = last_st.inline_bytes;
            if last_st.timestamp_ms > 0 {
                closed_at_ms = last_st.timestamp_ms;
            }
            if last_st.lsn > 0 {
                closed_lsn = last_st.lsn;
            }
            if last_st.wft_started_ms > 0 {
                wft_started_ms = last_st.wft_started_ms;
            }
        }
        Self {
            key: slot.key,
            workflow_type_hash: slot.workflow_type_hash,
            created_lsn: slot.created_lsn,
            closed_lsn,
            started_at_ms,
            closed_at_ms,
            wft_started_ms,
            last_step_seq: slot.next_step_seq.saturating_sub(1),
            billable_step_count: slot.billable_step_count,
            inline_len,
            status_raw: slot.status as u8,
            is_cas_ticket,
            payload_evicted: false,
            inline_bytes,
        }
    }

    #[inline]
    pub fn is_occupied(&self) -> bool {
        self.status_raw != ARCHIVED_STATUS_EMPTY && self.status_raw != ARCHIVED_STATUS_TOMBSTONE
    }

    #[inline]
    pub fn status(&self) -> ExecutionStatus {
        match self.status_raw {
            5 => ExecutionStatus::Failed,
            6 => ExecutionStatus::Canceled,
            7 => ExecutionStatus::ContinuedAsNew,
            8 => ExecutionStatus::Terminated,
            9 => ExecutionStatus::TimedOut,
            _ => ExecutionStatus::Completed,
        }
    }

    #[inline]
    pub fn step_count(&self) -> u32 {
        self.last_step_seq.saturating_add(1)
    }

    #[inline]
    pub fn payload_slice(&self) -> &[u8] {
        &self.inline_bytes[..self.inline_len as usize]
    }
}

pub const ARCHIVED_STATUS_EMPTY: u8 = 0;
pub const ARCHIVED_STATUS_TOMBSTONE: u8 = u8::MAX;
const ARCHIVED_MIN_INIT_CAP: usize = 16_384;
const ARCHIVED_MAX_INIT_CAP: usize = 65_536;
const ARCHIVED_MAX_GROW_CAP: usize = 4_194_304;

/// Lossless, dynamically growable open-addressed linear-probing hash table for
/// `ArchivedTerminalSummary`, allocated directly via OS anonymous `mmap` (`0` Rust `GlobalAlloc`
/// heap bytes so `ZeroAllocScope` / `Proof 6` remains strictly `0 B/op`!).
pub struct ArchivedTerminalTable {
    ptr: std::ptr::NonNull<ArchivedTerminalSummary>,
    cap: usize,
    occupied: usize,
    tombstones: usize,
    min_closed_lsn: u64,
    max_closed_lsn: u64,
}

// SAFETY: Owns an exclusive anonymous private `mmap` region unmapped only on grow or `Drop`.
unsafe impl Send for ArchivedTerminalTable {}
// SAFETY: Shared `&ArchivedTerminalTable` callers only perform read-only lookups.
unsafe impl Sync for ArchivedTerminalTable {}

impl Drop for ArchivedTerminalTable {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.cap` were allocated by `Self::mmap_table`.
        unsafe {
            Self::munmap_table(self.ptr, self.cap);
        }
        self.cap = 0;
        self.occupied = 0;
        self.tombstones = 0;
    }
}

impl ArchivedTerminalTable {
    fn new(max_hot_executions: u32) -> io::Result<Self> {
        let cap = (max_hot_executions as usize)
            .saturating_mul(16)
            .clamp(ARCHIVED_MIN_INIT_CAP, ARCHIVED_MAX_INIT_CAP)
            .next_power_of_two();
        let ptr = Self::mmap_table(cap)?;
        Ok(Self {
            ptr,
            cap,
            occupied: 0,
            tombstones: 0,
            min_closed_lsn: u64::MAX,
            max_closed_lsn: 0,
        })
    }

    #[cfg(unix)]
    fn mmap_table(cap: usize) -> io::Result<std::ptr::NonNull<ArchivedTerminalSummary>> {
        debug_assert!(cap.is_power_of_two() && cap >= 16);
        let byte_len = cap
            .checked_mul(std::mem::size_of::<ArchivedTerminalSummary>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ArchivedTerminalTable mmap byte_len overflow",
                )
            })?;
        // SAFETY: Anonymous private mmap with `fd = -1` returns page-aligned, zero-filled virtual
        // pages (`status_raw == 0`) faulted lazily by the OS with zero `GlobalAlloc` heap bytes.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                byte_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED || raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        debug_assert_eq!(
            (raw as usize) % std::mem::align_of::<ArchivedTerminalSummary>(),
            0
        );
        // SAFETY: Verified `raw != MAP_FAILED && !raw.is_null()`.
        Ok(unsafe { std::ptr::NonNull::new_unchecked(raw.cast::<ArchivedTerminalSummary>()) })
    }

    #[cfg(unix)]
    unsafe fn munmap_table(ptr: std::ptr::NonNull<ArchivedTerminalSummary>, cap: usize) {
        if cap > 0 {
            let byte_len = cap * std::mem::size_of::<ArchivedTerminalSummary>();
            // SAFETY: Caller guarantees `ptr` and `byte_len` came from `libc::mmap`.
            unsafe {
                let _ = libc::munmap(ptr.as_ptr().cast(), byte_len);
            }
        }
    }

    #[cfg(not(unix))]
    fn mmap_table(cap: usize) -> io::Result<std::ptr::NonNull<ArchivedTerminalSummary>> {
        let layout = std::alloc::Layout::array::<ArchivedTerminalSummary>(cap)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "layout overflow"))?;
        let raw = unsafe { std::alloc::alloc_zeroed(layout) };
        std::ptr::NonNull::new(raw.cast::<ArchivedTerminalSummary>())
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "alloc_zeroed failed"))
    }

    #[cfg(not(unix))]
    unsafe fn munmap_table(ptr: std::ptr::NonNull<ArchivedTerminalSummary>, cap: usize) {
        if cap > 0 {
            if let Ok(layout) = std::alloc::Layout::array::<ArchivedTerminalSummary>(cap) {
                unsafe {
                    std::alloc::dealloc(ptr.as_ptr().cast(), layout);
                }
            }
        }
    }

    #[inline]
    fn hash_key(key: &ExecutionKey) -> usize {
        let lo = key.root_exec_id as u64;
        let hi = (key.root_exec_id >> 64) as u64;
        let mut x = lo
            ^ hi.rotate_left(23)
            ^ ((key.namespace_id as u64) << 32)
            ^ (key.branch_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        x ^= x >> 30;
        x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
        (x ^ (x >> 31)) as usize
    }

    #[inline]
    fn as_slice(&self) -> &[ArchivedTerminalSummary] {
        // SAFETY: `self.ptr` points to `self.cap` valid `ArchivedTerminalSummary` slots.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.cap) }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [ArchivedTerminalSummary] {
        // SAFETY: Exclusive `&mut self` access to `self.cap` valid `ArchivedTerminalSummary` slots.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.cap) }
    }

    #[cold]
    fn rehash(&mut self, new_cap: usize) -> bool {
        debug_assert!(new_cap.is_power_of_two() && new_cap >= 16);
        let Ok(new_ptr) = Self::mmap_table(new_cap) else {
            return false;
        };
        let mask = new_cap - 1;
        // SAFETY: `new_ptr` was freshly `mmap`'d with `new_cap` zeroed entries.
        let new_slice = unsafe { std::slice::from_raw_parts_mut(new_ptr.as_ptr(), new_cap) };
        let old_slice = self.as_slice();
        let mut new_occupied = 0usize;
        let mut min_lsn = u64::MAX;
        let mut max_lsn = 0u64;
        for entry in old_slice {
            if entry.is_occupied() {
                let h = Self::hash_key(&entry.key);
                for step in 0..new_cap {
                    let idx = h.wrapping_add(step) & mask;
                    if new_slice[idx].status_raw == ARCHIVED_STATUS_EMPTY {
                        new_slice[idx] = *entry;
                        new_occupied += 1;
                        min_lsn = min_lsn.min(entry.closed_lsn);
                        max_lsn = max_lsn.max(entry.closed_lsn);
                        break;
                    }
                }
            }
        }
        let old_ptr = self.ptr;
        let old_cap = self.cap;
        self.ptr = new_ptr;
        self.cap = new_cap;
        self.occupied = new_occupied;
        self.tombstones = 0;
        self.min_closed_lsn = min_lsn;
        self.max_closed_lsn = max_lsn;
        // SAFETY: `old_ptr` and `old_cap` are no longer referenced.
        unsafe {
            Self::munmap_table(old_ptr, old_cap);
        }
        true
    }

    #[inline]
    fn insert(&mut self, summary: ArchivedTerminalSummary) {
        if !summary.is_occupied() || self.cap == 0 {
            return;
        }
        if (self.occupied + self.tombstones + 1).saturating_mul(10) >= self.cap.saturating_mul(7) {
            if self.occupied.saturating_mul(10) < self.cap.saturating_mul(4) {
                let _ = self.rehash(self.cap);
            } else if self.cap < ARCHIVED_MAX_GROW_CAP {
                let _ = self.rehash((self.cap * 2).min(ARCHIVED_MAX_GROW_CAP));
            } else if self.tombstones > 0 {
                let _ = self.rehash(self.cap);
            }
        }
        let cap = self.cap;
        let mask = cap - 1;
        let h = Self::hash_key(&summary.key);
        let mut first_tombstone: Option<usize> = None;
        let slice = self.as_mut_slice();
        for step in 0..cap {
            let idx = h.wrapping_add(step) & mask;
            let status = slice[idx].status_raw;
            if status == ARCHIVED_STATUS_EMPTY {
                let (target, reused_tombstone) = match first_tombstone {
                    Some(t_idx) => (t_idx, true),
                    None => (idx, false),
                };
                slice[target] = summary;
                if reused_tombstone {
                    self.tombstones -= 1;
                }
                self.occupied += 1;
                self.min_closed_lsn = self.min_closed_lsn.min(summary.closed_lsn);
                self.max_closed_lsn = self.max_closed_lsn.max(summary.closed_lsn);
                return;
            } else if status == ARCHIVED_STATUS_TOMBSTONE {
                let _ = first_tombstone.get_or_insert(idx);
            } else if slice[idx].key == summary.key {
                slice[idx] = summary;
                self.min_closed_lsn = self.min_closed_lsn.min(summary.closed_lsn);
                self.max_closed_lsn = self.max_closed_lsn.max(summary.closed_lsn);
                return;
            }
        }
        if let Some(t_idx) = first_tombstone {
            self.as_mut_slice()[t_idx] = summary;
            self.tombstones -= 1;
            self.occupied += 1;
            self.min_closed_lsn = self.min_closed_lsn.min(summary.closed_lsn);
            self.max_closed_lsn = self.max_closed_lsn.max(summary.closed_lsn);
        }
    }

    #[inline]
    fn get(&self, key: &ExecutionKey) -> Option<&ArchivedTerminalSummary> {
        if self.cap == 0 || self.occupied == 0 {
            return None;
        }
        let mask = self.cap - 1;
        let h = Self::hash_key(key);
        let slice = self.as_slice();
        for step in 0..self.cap {
            let idx = h.wrapping_add(step) & mask;
            let entry = &slice[idx];
            if entry.status_raw == ARCHIVED_STATUS_EMPTY {
                return None;
            }
            if entry.status_raw != ARCHIVED_STATUS_TOMBSTONE && entry.key == *key {
                return Some(entry);
            }
        }
        None
    }

    #[inline]
    fn remove(&mut self, key: &ExecutionKey) -> bool {
        if self.cap == 0 || self.occupied == 0 {
            return false;
        }
        let cap = self.cap;
        let mask = cap - 1;
        let h = Self::hash_key(key);
        let slice = self.as_mut_slice();
        for step in 0..cap {
            let idx = h.wrapping_add(step) & mask;
            let status = slice[idx].status_raw;
            if status == ARCHIVED_STATUS_EMPTY {
                return false;
            }
            if status != ARCHIVED_STATUS_TOMBSTONE && slice[idx].key == *key {
                slice[idx].status_raw = ARCHIVED_STATUS_TOMBSTONE;
                slice[idx].is_cas_ticket = false;
                self.occupied -= 1;
                self.tombstones += 1;
                if self.occupied == 0 {
                    self.min_closed_lsn = u64::MAX;
                    self.max_closed_lsn = 0;
                }
                return true;
            }
        }
        false
    }

    #[allow(dead_code)]
    #[inline]
    fn clear_all(&mut self) {
        if self.cap > 0 && (self.occupied > 0 || self.tombstones > 0) {
            for item in self.as_mut_slice().iter_mut() {
                item.status_raw = ARCHIVED_STATUS_EMPTY;
            }
        }
        self.occupied = 0;
        self.tombstones = 0;
        self.min_closed_lsn = u64::MAX;
        self.max_closed_lsn = 0;
    }
}

/// Intrusive terminal-workflow FIFO/LRU list (`HugeArena`) + lossless `mmap`-backed open-addressed
/// `ArchivedTerminalTable` (`0 B/op` `GlobalAlloc` runtime).
struct TermLruState {
    links: std::ptr::NonNull<[(u32, u32)]>,
    head: u32,
    tail: u32,
    count: u32,
    archived: ArchivedTerminalTable,
    evicted_total: u64,
}

impl TermLruState {
    fn from_arena(arena: &mut HugeArena, max_hot_executions: u32) -> io::Result<Self> {
        // SAFETY: `(u32, u32)` is POD; initialized immediately below.
        let mut links =
            unsafe { arena.alloc_zeroed_slice::<(u32, u32)>(max_hot_executions as usize) };
        unsafe {
            links
                .as_mut()
                .fill((INVALID_SLAB_IDX, INVALID_SLAB_IDX));
        }
        let archived = ArchivedTerminalTable::new(max_hot_executions)?;

        Ok(Self {
            links,
            head: INVALID_SLAB_IDX,
            tail: INVALID_SLAB_IDX,
            count: 0,
            archived,
            evicted_total: 0,
        })
    }

    #[allow(dead_code)]
    #[inline]
    fn clear_links_only(&mut self) {
        unsafe {
            self.links
                .as_mut()
                .fill((INVALID_SLAB_IDX, INVALID_SLAB_IDX));
        }
        self.head = INVALID_SLAB_IDX;
        self.tail = INVALID_SLAB_IDX;
        self.count = 0;
    }

    #[allow(dead_code)]
    #[inline]
    fn clear_all(&mut self) {
        self.clear_links_only();
        self.archived.clear_all();
    }

    #[inline]
    fn push(&mut self, executions: &mut FixedSlab<ExecutionSlot>, slot_idx: u32) {
        let Some(slot) = executions.get_mut(slot_idx) else {
            return;
        };
        if slot.in_term_lru || !slot.status.is_terminal() {
            return;
        }
        slot.in_term_lru = true;
        // SAFETY: `slot_idx < max_hot_executions`.
        let links = unsafe { self.links.as_mut() };
        links[slot_idx as usize] = (self.tail, INVALID_SLAB_IDX);
        if self.tail != INVALID_SLAB_IDX {
            links[self.tail as usize].1 = slot_idx;
        } else {
            self.head = slot_idx;
        }
        self.tail = slot_idx;
        self.count += 1;
    }

    #[inline]
    fn unlink(
        &mut self,
        executions: &mut FixedSlab<ExecutionSlot>,
        slot_idx: u32,
        was_linked: bool,
    ) {
        if !was_linked {
            return;
        }
        if let Some(s) = executions.get_mut(slot_idx) {
            s.in_term_lru = false;
        }
        // SAFETY: `slot_idx < max_hot_executions`.
        let links = unsafe { self.links.as_mut() };
        let (prev, next) = links[slot_idx as usize];
        links[slot_idx as usize] = (INVALID_SLAB_IDX, INVALID_SLAB_IDX);
        if prev != INVALID_SLAB_IDX {
            links[prev as usize].1 = next;
        } else {
            self.head = next;
        }
        if next != INVALID_SLAB_IDX {
            links[next as usize].0 = prev;
        } else {
            self.tail = prev;
        }
        self.count = self.count.saturating_sub(1);
    }

    #[inline]
    fn insert_archived(&mut self, summary: ArchivedTerminalSummary) {
        self.archived.insert(summary);
    }

    #[inline]
    fn get_archived(&self, key: &ExecutionKey) -> Option<&ArchivedTerminalSummary> {
        self.archived.get(key)
    }

    #[inline]
    fn remove_archived(&mut self, key: &ExecutionKey) -> bool {
        self.archived.remove(key)
    }

    #[inline]
    fn for_each_archived_cas_ticket<F: FnMut(CasTicket)>(&self, mut f: F) {
        if self.archived.cap == 0 || self.archived.occupied == 0 {
            return;
        }
        for entry in self.archived.as_slice() {
            if entry.is_occupied() && entry.is_cas_ticket {
                if let Some(t) = CasTicket::from_bytes(entry.payload_slice()) {
                    f(t);
                }
            }
        }
    }

    #[inline]
    fn invalidate_reclaimed_cas(&mut self, cas: &Blake3CasArena) {
        if self.archived.cap == 0 || self.archived.occupied == 0 {
            return;
        }
        for entry in self.archived.as_mut_slice().iter_mut() {
            if entry.is_occupied() && entry.is_cas_ticket {
                let valid = CasTicket::from_bytes(entry.payload_slice())
                    .is_some_and(|t| cas.contains_ticket(&t));
                if !valid {
                    entry.is_cas_ticket = false;
                    entry.inline_len = 0;
                    entry.inline_bytes = [0u8; 256];
                    entry.payload_evicted = true;
                }
            }
        }
    }

    fn evict_one_ready(
        &mut self,
        executions: &mut FixedSlab<ExecutionSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
        max_evictable_lsn: Option<u64>,
    ) -> bool {
        self.evict_one_ready_inner(executions, exec_index, dag, max_evictable_lsn, false)
    }

    fn evict_one_cas_holder_ready(
        &mut self,
        executions: &mut FixedSlab<ExecutionSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
        max_evictable_lsn: Option<u64>,
    ) -> bool {
        self.evict_one_ready_inner(executions, exec_index, dag, max_evictable_lsn, true)
    }

    fn evict_one_ready_inner(
        &mut self,
        executions: &mut FixedSlab<ExecutionSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
        max_evictable_lsn: Option<u64>,
        only_cas_holders: bool,
    ) -> bool {
        let mut cur = self.head;
        let max_scan = if only_cas_holders { 2048u32 } else { 256u32 };
        let mut scanned = 0u32;
        while cur != INVALID_SLAB_IDX && scanned < max_scan {
            // SAFETY: `cur < max_hot_executions`.
            let next = unsafe { self.links.as_ref()[cur as usize].1 };
            scanned += 1;
            let Some(slot) = executions.get(cur).cloned() else {
                self.unlink(executions, cur, true);
                cur = next;
                continue;
            };
            if !slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                self.unlink(executions, cur, true);
                cur = next;
                continue;
            }
            if slot.in_wf_ready_queue
                || slot.in_act_ready_queue
                || slot.in_quorum_wakeup
                || slot.workflow_task_leased
            {
                // Keep terminal slot linked in `term_lru` while an earlier `in_quorum_wakeup` or
                // queue entry drains (`claude 6.7`), so it never leaks from eviction once settled!
                cur = next;
                continue;
            }
            if let Some(max_lsn) = max_evictable_lsn {
                if slot.pending_commit_lsn > max_lsn {
                    cur = next;
                    continue;
                }
            }
            if only_cas_holders {
                let mut holds_cas = false;
                dag.visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                    if st.is_cas_ticket {
                        holds_cas = true;
                    }
                });
                if !holds_cas {
                    cur = next;
                    continue;
                }
            }

            self.insert_archived(ArchivedTerminalSummary::from_slot(&slot, dag));

            self.unlink(executions, cur, true);
            let _ = exec_index.remove(&slot.key);
            let _ = executions.remove(cur);
            let _ = dag.release_branch_chain(slot.dag_head_chunk_idx);
            self.evicted_total += 1;
            return true;
        }
        false
    }

    fn demote_slot_at(
        &mut self,
        slot_idx: u32,
        executions: &mut FixedSlab<ExecutionSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
    ) {
        let Some(slot) = executions.get(slot_idx).cloned() else {
            return;
        };
        if slot.status == ExecutionStatus::Pruned || !slot.status.is_terminal() {
            return;
        }
        self.insert_archived(ArchivedTerminalSummary::from_slot(&slot, dag));
        self.unlink(executions, slot_idx, true);
        let _ = exec_index.remove(&slot.key);
        let _ = executions.remove(slot_idx);
        let _ = dag.release_branch_chain(slot.dag_head_chunk_idx);
        self.evicted_total += 1;
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn ensure_headroom(
        &mut self,
        executions: &mut FixedSlab<ExecutionSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
        min_free_slots: u32,
        min_free_chunks: u32,
        min_free_steps: u32,
        max_evictable_lsn: Option<u64>,
    ) {
        while executions.available() < min_free_slots
            || dag.chunks_available() < min_free_chunks
            || dag.steps_available() < min_free_steps
        {
            if !self.evict_one_ready(executions, exec_index, dag, max_evictable_lsn) {
                break;
            }
        }
    }
}

/// Configuration for sizing a shard core's boot-time `HugeArena` slabs.
#[derive(Clone, Copy, Debug)]
pub struct ShardConfig {
    pub cluster_id: u64,
    pub shard_id: u32,
    pub replica_id: u8,
    pub cluster_size: u8,
    pub initial_role: ReplicaRole,
    pub arena_bytes: usize,
    pub wal_segment_bytes: u64,
    pub cas_arena_bytes: u64,
    /// Hard auto-grow ceiling for `.flux.cas` in bytes.
    /// `0` selects automatic sizing: `(cas_arena_bytes * 16).max(4 GiB)` when
    /// `cas_arena_bytes >= 16 MiB`, or fixed at `cas_arena_bytes` for tiny `< 16 MiB` arenas.
    pub max_cas_arena_bytes: u64,
    /// Optional per-shard in-RAM CAS read cache budget in bytes.
    /// `None` auto-sizes to `(cas_arena_bytes / 4).min(64 MiB)` (or `32 MiB` cap for multi-shard),
    /// `Some(0)` disables the cache, and `Some(n)` reserves exactly `n` bytes.
    pub cas_read_cache_bytes: Option<usize>,
    pub cold_segment_bytes: u64,
    pub max_hot_executions: u32,
    pub max_dag_chunks: u32,
    pub max_hot_steps: u32,
    pub max_timers: u32,
    pub max_cold_executions: usize,
}

impl Default for ShardConfig {
    fn default() -> Self {
        Self {
            cluster_id: 0x464C_5558_2026_0001,
            shard_id: 0,
            replica_id: 0,
            cluster_size: 1,
            initial_role: ReplicaRole::Leader,
            arena_bytes: 0, // Auto-sized to exact slab demand rounded up to 2 MiB hugepage boundary
            wal_segment_bytes: 32 * 1024 * 1024,
            cas_arena_bytes: 64 * 1024 * 1024,
            max_cas_arena_bytes: 0,
            cas_read_cache_bytes: None,
            cold_segment_bytes: 16 * 1024 * 1024,
            max_hot_executions: 16_384,
            max_dag_chunks: 32_768,
            max_hot_steps: 131_072,
            max_timers: 65_536,
            max_cold_executions: 2_048,
        }
    }
}

/// Memory a shard sets aside for payloads it has recently read or written when `cas_read_cache_bytes`
/// is `None`. The arena bounds how much payload a shard holds initially, so the cache is a quarter of
/// it, up to a ceiling (`64 MiB` for 1-shard, `32 MiB` per shard for multi-shard deployments).
pub fn default_cas_read_cache_bytes(cas_arena_bytes: u64, multi_shard: bool) -> usize {
    let ceiling: u64 = if multi_shard {
        32 * 1024 * 1024
    } else {
        64 * 1024 * 1024
    };
    (cas_arena_bytes / 4).min(ceiling) as usize
}

/// Resolve the effective hard auto-grow ceiling for `.flux.cas` in bytes.
pub fn resolve_max_cas_arena_bytes(
    cas_arena_bytes: u64,
    configured_max: u64,
) -> io::Result<u64> {
    let max_u32_bytes = (u32::MAX as u64) * 4096;
    if configured_max > 0 {
        if !configured_max.is_multiple_of(4096) || configured_max > max_u32_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_cas_arena_bytes must be a multiple of 4096 within u32 sector limit",
            ));
        }
        return Ok(configured_max.max(cas_arena_bytes));
    }
    if cas_arena_bytes < 16 * 1024 * 1024 {
        Ok(cas_arena_bytes)
    } else {
        const FOUR_GIB: u64 = 4 * 1024 * 1024 * 1024;
        Ok(cas_arena_bytes
            .saturating_mul(16)
            .max(FOUR_GIB)
            .min(max_u32_bytes))
    }
}

#[derive(Clone, Copy)]
struct CkptForkMember {
    root_chunk_idx: u32,
    head_chunk_idx: u32,
    branch_id: u32,
    ns_id: u32,
    workflow_type_hash: u64,
    hot_slot_idx: u32,
    is_terminal: bool,
}

#[derive(Clone, Copy)]
enum CkptTreeOp {
    EnterChunk {
        chunk_idx: u32,
    },
    ForkAndEnterChild {
        parent_bid: u32,
        child_chunk: u32,
        child_bid: u32,
    },
    PruneCarrier {
        branch_id: u32,
    },
}

/// Shared-nothing, single-core durable execution engine.
pub struct ShardCore {
    cfg: ShardConfig,
    pub pool: DmaBufferPool,
    pub sb: SuperBlockStore,
    pub wal: SegmentedWal,
    pub cas: Blake3CasArena,
    pub cold: ColdSleepStore,
    pub dag: DagArena,
    pub timers: HierarchicalTimingWheel,
    pub quorum: LocalCommitTracker,

    executions: FixedSlab<ExecutionSlot>,
    act_deadlines: FixedSlab<ActivityDeadlineSlot>,
    exec_index: FixedExecTable,
    term_lru: TermLruState,
    next_segment_id: u32,
    crash_rollover_stage: u8,
    pending_snapshot_end_lsn: Option<u64>,
    last_checkpoint_end_lsn: Option<u64>,
    checkpoint_pure_committed: bool,
    verified_term_lsn: Option<u64>,

    wf_links: std::ptr::NonNull<[(u32, u32)]>,
    wf_ready: FairReadyQueues,

    act_links: std::ptr::NonNull<[(u32, u32)]>,
    act_ready: FairReadyQueues,
    ready_bucket_scratch: Vec<u32>,
    reclassify_slot_scratch: Vec<(u32, u32, u32)>,
    last_poll_visited_slots: u32,

    pending_quorum_wakeups: VecDeque<PendingQuorumWakeup>,
    fired_timer_scratch: Vec<FiredTimer>,
    deferred_fired_timers: Vec<FiredTimer>,
    expired_wft_scratch: Vec<ExpiredWftLease>,
    cold_secs_scratch: Vec<u32>,
    ckpt_forked_members: Vec<CkptForkMember>,
    ckpt_tree_edges: Vec<(u32, u32, u32)>,
    ckpt_tree_stack: Vec<CkptTreeOp>,
    ckpt_visited_words: Vec<u64>,
    ckpt_touched_chunks: Vec<u32>,
    ckpt_skipped_term_slots: Vec<u32>,
    last_public_tick_wft_len: usize,
    wal_cas_pins: VecDeque<(u64, CasTicket)>,
    #[allow(dead_code)]
    staged_repl_cas_pins: Vec<(u64, CasTicket)>,
    #[allow(dead_code)]
    reclaimed_cas_attestations: Vec<(u64, CasTicket)>,
    #[allow(dead_code)]
    reclaimed_cas_cursor: usize,
    pending_cas_repl: Vec<(CasTicket, Vec<u8>)>,
    pending_pre_repl: Vec<ReplicationMsg>,
    #[allow(dead_code)]
    last_catchup_served: [(u64, u64); 3],
    applied_app_meta: Vec<(u64, Vec<u8>)>,
    app_meta_history: Vec<(u64, Vec<u8>)>,
    app_meta_cas_pins: Vec<CasTicket>,
    external_cas_pins: Vec<(u64, CasTicket)>,
    app_meta_checkpoint_cb: Option<AppMetaCheckpointCallback>,
    app_meta_checkpoint_frames: Vec<Vec<u8>>,
    app_meta_was_reset: bool,

    /// Backing `HugeArena` MUST drop last so all slabs and arena slices drop before `munmap`.
    _arena: HugeArena,
}

// SAFETY: Exclusively owned by a single shard thread; `wf_links` and `act_links` live inside `_arena`.
unsafe impl Send for ShardCore {}

impl ShardCore {
    /// Alias for `boot` matching `ShardEngine::open_or_recover`.
    #[inline]
    pub fn open_or_recover<D: IoDriver>(
        driver: &mut D,
        data_dir: &Path,
        cfg: ShardConfig,
        now_ms: u64,
    ) -> io::Result<Self> {
        Self::boot(driver, data_dir, cfg, now_ms)
    }

    #[inline]
    fn extract_cas_ticket_from_record(
        frame_hdr: RecordFrameHeader,
        payload: &[u8],
    ) -> Option<CasTicket> {
        if (frame_hdr.flags & REC_FLAG_HAS_CAS_TICKET) == 0 {
            return None;
        }
        let ticket_slice = match frame_hdr.record_kind {
            WAL_REC_WORKFLOW_STARTED if payload.len() >= 72 => Some(&payload[32..72]),
            WAL_REC_TURN_SCHEDULE_ACTIVITY | WAL_REC_BRANCH_CHECKPOINT if payload.len() >= 76 => {
                Some(&payload[36..76])
            }
            WAL_REC_ARCHIVED_TERMINAL if payload.len() >= 121 => Some(&payload[81..121]),
            WAL_REC_APP_META if payload.len() >= 40 => Some(&payload[0..40]),
            WAL_REC_ACTIVITY_COMPLETED
            | WAL_REC_ACTIVITY_FAILED
            | WAL_REC_ACTIVITY_TIMED_OUT
            | WAL_REC_ACTIVITY_CANCELED
            | WAL_REC_WORKFLOW_SIGNALED
            | WAL_REC_CHILD_WORKFLOW_INITIATED
            | WAL_REC_CHILD_WORKFLOW_STARTED
            | WAL_REC_CHILD_WORKFLOW_START_FAILED
            | WAL_REC_CHILD_WORKFLOW_COMPLETED
            | WAL_REC_CHILD_WORKFLOW_FAILED
            | WAL_REC_CHILD_WORKFLOW_CANCELED
            | WAL_REC_CHILD_WORKFLOW_TERMINATED
            | WAL_REC_CANCEL_EXTERNAL_INITIATED
            | WAL_REC_EXTERNAL_CANCEL_REQUESTED
            | WAL_REC_SIGNAL_EXTERNAL_INITIATED
            | WAL_REC_SIGNAL_EXTERNAL_FAILED
            | WAL_REC_EXTERNAL_WORKFLOW_SIGNALED
            | WAL_REC_WORKFLOW_UPDATE_ACCEPTED
            | WAL_REC_WORKFLOW_UPDATE_COMPLETED
            | WAL_REC_CANCEL_EXTERNAL_FAILED
            | WAL_REC_CHILD_WORKFLOW_TIMED_OUT
                if payload.len() >= 72 =>
            {
                Some(&payload[32..72])
            }
            WAL_REC_WORKFLOW_COMPLETED
            | WAL_REC_WORKFLOW_FAILED
            | WAL_REC_WORKFLOW_CANCEL_REQUESTED
            | WAL_REC_WORKFLOW_CANCELED
            | WAL_REC_WORKFLOW_TERMINATED
            | WAL_REC_WORKFLOW_TIMED_OUT
            | WAL_REC_MARKER_RECORDED
            | WAL_REC_UPSERT_SEARCH_ATTRIBUTES
            | WAL_REC_WORKFLOW_CONTINUED_AS_NEW
                if payload.len() >= 68 =>
            {
                Some(&payload[28..68])
            }
            _ => None,
        };
        ticket_slice.and_then(CasTicket::from_bytes)
    }

    /// Boot a shard core, pre-allocating all slabs, indices, and DMA buffers upfront, running
    /// deterministic `xxh3_128` WAL crash recovery, and sealing the `HugeArena` so `0` runtime
    /// heap allocations occur on the hot path!
    pub fn boot<D: IoDriver>(
        driver: &mut D,
        data_dir: &Path,
        cfg: ShardConfig,
        now_ms: u64,
    ) -> io::Result<Self> {
        Self::boot_inner(driver, data_dir, cfg, now_ms, true)
    }

    /// Boot a shard core while deferring `rearm_recovered_queues_and_timers` until `.flux.meta`
    /// activity timeouts & retry policies have been rehydrated (`H4`).
    pub fn boot_deferred_rearm<D: IoDriver>(
        driver: &mut D,
        data_dir: &Path,
        cfg: ShardConfig,
        now_ms: u64,
    ) -> io::Result<Self> {
        Self::boot_inner(driver, data_dir, cfg, now_ms, false)
    }

    fn boot_inner<D: IoDriver>(
        driver: &mut D,
        data_dir: &Path,
        mut cfg: ShardConfig,
        now_ms: u64,
        rearm_immediately: bool,
    ) -> io::Result<Self> {
        cfg.cluster_size = 1;
        cfg.replica_id = 0;
        cfg.initial_role = ReplicaRole::Leader;
        if cfg.wal_segment_bytes == 0 || !cfg.wal_segment_bytes.is_multiple_of(4096) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "wal_segment_bytes must be a positive multiple of 4096",
            ));
        }
        if cfg.cas_arena_bytes == 0
            || !cfg.cas_arena_bytes.is_multiple_of(4096)
            || (cfg.cas_arena_bytes / 4096) > u32::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cas_arena_bytes must be a positive multiple of 4096 within u32 sector limit",
            ));
        }
        let resolved_max_cas_bytes =
            resolve_max_cas_arena_bytes(cfg.cas_arena_bytes, cfg.max_cas_arena_bytes)?;
        if cfg.cold_segment_bytes == 0
            || !cfg.cold_segment_bytes.is_multiple_of(4096)
            || (cfg.cold_segment_bytes / 4096) > u32::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold_segment_bytes must be a positive multiple of 4096 within u32 sector limit",
            ));
        }
        let crash_rollover_stage = match std::env::var("FLUX_CRASH_ROLLOVER_STAGE").ok().as_deref()
        {
            Some("before_publish") => 1u8,
            Some("after_publish") => 2u8,
            _ => 0u8,
        };

        let max_dl = cfg.max_timers.clamp(2048, 32_768) as usize;
        let index_slots = (cfg.max_hot_executions as usize)
            .saturating_mul(2)
            .max(64)
            .next_power_of_two();
        let min_arena_bytes = (4 * 1024 * 1024usize)
            .saturating_add((cfg.max_dag_chunks as usize).saturating_mul(136))
            .saturating_add(
                (cfg.max_hot_steps as usize)
                    .saturating_mul(std::mem::size_of::<HotStepEntry>().saturating_add(24)),
            )
            .saturating_add((cfg.max_timers as usize).saturating_mul(88))
            .saturating_add(
                max_dl.saturating_mul(
                    std::mem::size_of::<ActivityDeadlineSlot>().saturating_add(16),
                ),
            )
            .saturating_add(
                (cfg.max_hot_executions as usize)
                    .saturating_mul(std::mem::size_of::<ExecutionSlot>().saturating_add(96)),
            )
            .saturating_add(index_slots.saturating_mul(64));
        let eff_arena_bytes = cfg
            .arena_bytes
            .max(min_arena_bytes)
            .next_multiple_of(2 * 1024 * 1024);
        let mut arena = HugeArena::new(eff_arena_bytes)?;
        let mut pool = DmaBufferPool::from_arena(&mut arena, 128);

        let sb_path = data_dir.join(format!("shard_{}_r{}.flux.sb", cfg.shard_id, cfg.replica_id));
        let wal_path_0 =
            data_dir.join(format!("shard_{}_r{}.flux.wal", cfg.shard_id, cfg.replica_id));
        let wal_path_1 =
            data_dir.join(format!("shard_{}_r{}.flux.wal.1", cfg.shard_id, cfg.replica_id));
        let cas_path = data_dir.join(format!("shard_{}_r{}.flux.cas", cfg.shard_id, cfg.replica_id));
        let cold_path =
            data_dir.join(format!("shard_{}_r{}.flux.cold", cfg.shard_id, cfg.replica_id));

        let sb_file = driver.open_segment(&sb_path, SUPERBLOCK_FILE_BYTES)?;
        let wal_file_0 = driver.open_segment(&wal_path_0, cfg.wal_segment_bytes)?;
        let wal_file_1 = driver.open_segment(&wal_path_1, cfg.wal_segment_bytes)?;
        let (cas_file, actual_cas_bytes) =
            driver.open_segment_at_least(&cas_path, cfg.cas_arena_bytes)?;
        let cold_file = driver.open_segment(&cold_path, cfg.cold_segment_bytes)?;
        driver.register_dma_pool(&pool)?;

        let genesis_mac = compute_segment_genesis_mac(cfg.cluster_id, cfg.shard_id, 0, 1);
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id: cfg.cluster_id,
            shard_id: cfg.shard_id,
            voted_for: u32::MAX,
            consensus_term: 1,
            active_segment_id: 0,
            _pad: 0,
            segment_epoch: 1,
            base_lsn: 0,
            anchor_prev_mac: genesis_mac,
            last_log_term: 0,
        };
        let sb = SuperBlockStore::open_or_init(driver, &mut pool, sb_file, init_sb)?;

        let boot_cas_bytes = actual_cas_bytes.max(cfg.cas_arena_bytes);
        let hard_max_cas_bytes = resolved_max_cas_bytes.max(boot_cas_bytes);
        let max_cas_entries = ((boot_cas_bytes / 4096) as usize).clamp(4096, 1_048_576);
        let mut cas =
            Blake3CasArena::open(driver, &mut pool, cas_file, boot_cas_bytes, max_cas_entries)?;
        cas.set_max_arena_bytes(hard_max_cas_bytes)?;
        let read_cache_bytes = cfg
            .cas_read_cache_bytes
            .unwrap_or_else(|| default_cas_read_cache_bytes(cfg.cas_arena_bytes, cfg.shard_id > 0));
        cas.enable_read_cache(read_cache_bytes);
        let mut cold = ColdSleepStore::new(
            &mut pool,
            cold_file,
            cfg.cold_segment_bytes,
            cfg.max_cold_executions,
        )?;
        let mut dag = DagArena::from_arena(&mut arena, cfg.max_dag_chunks, cfg.max_hot_steps);
        let timers = HierarchicalTimingWheel::from_arena(&mut arena, cfg.max_timers, now_ms);
        let mut executions = FixedSlab::from_arena(&mut arena, cfg.max_hot_executions);
        let max_dl = cfg.max_timers.clamp(2048, 32_768);
        let mut act_deadlines = FixedSlab::from_arena(&mut arena, max_dl);
        let index_slots = (cfg.max_hot_executions as usize)
            .saturating_mul(2)
            .next_power_of_two();
        let mut exec_index = FixedExecTable::from_arena(&mut arena, index_slots);

        // SAFETY: `(u32, u32)` is POD; initialized to `(INVALID_SLAB_IDX, INVALID_SLAB_IDX)` below.
        let mut wf_links =
            unsafe { arena.alloc_zeroed_slice::<(u32, u32)>(cfg.max_hot_executions as usize) };
        let mut act_links =
            unsafe { arena.alloc_zeroed_slice::<(u32, u32)>(cfg.max_hot_executions as usize) };
        unsafe {
            wf_links
                .as_mut()
                .fill((INVALID_SLAB_IDX, INVALID_SLAB_IDX));
            act_links
                .as_mut()
                .fill((INVALID_SLAB_IDX, INVALID_SLAB_IDX));
        }
        let mut term_lru = TermLruState::from_arena(&mut arena, cfg.max_hot_executions)?;

        let pending_quorum_wakeups =
            VecDeque::with_capacity((cfg.max_hot_executions as usize).max(4096));
        let fired_timer_scratch = Vec::with_capacity(1024);
        let deferred_fired_timers = Vec::with_capacity(1024);
        let expired_wft_scratch = Vec::with_capacity(256);
        let cold_secs_scratch = Vec::with_capacity(
            ((cfg.cold_segment_bytes / 4096) as usize).min(cfg.max_cold_executions.max(16)),
        );
        let max_chunks_cap = (cfg.max_dag_chunks as usize).max(16);
        let ckpt_forked_members = Vec::with_capacity(max_chunks_cap);
        let ckpt_tree_edges = Vec::with_capacity(max_chunks_cap);
        let ckpt_tree_stack = Vec::with_capacity(max_chunks_cap.saturating_mul(2));
        let ckpt_visited_words = vec![0u64; max_chunks_cap.div_ceil(64).max(1)];
        let ckpt_touched_chunks = Vec::with_capacity(max_chunks_cap);
        let ckpt_skipped_term_slots = Vec::with_capacity(cfg.max_hot_executions as usize);
        let mut wal_cas_pins = VecDeque::with_capacity(if cfg.cluster_size > 1 {
            MAX_WAL_CAS_PINS
        } else {
            0
        });
        let staged_repl_cas_pins = Vec::with_capacity(if cfg.cluster_size > 1 { 2048 } else { 0 });
        let reclaimed_cas_attestations =
            Vec::with_capacity(if cfg.cluster_size > 1 { 2048 } else { 0 });
        let mut applied_app_meta: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut app_meta_history: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut app_meta_cas_pins: Vec<CasTicket> = Vec::new();

        let term = sb.data().consensus_term;
        let mut quorum = LocalCommitTracker::single_node(term);

        let (mut wal, report) = SegmentedWal::open_and_recover_dual_io(
            driver,
            &mut pool,
            &sb,
            [wal_file_0, wal_file_1],
            cfg.wal_segment_bytes,
            |drv, pl, lsn, frame_hdr, payload| {
                if let Some(ts) = Self::extract_cas_ticket_from_record(frame_hdr, payload) {
                    cas.replay_recovered_ticket(ts);
                    if cfg.cluster_size > 1 {
                        while wal_cas_pins.len() >= MAX_WAL_CAS_PINS {
                            let _ = wal_cas_pins.pop_front();
                        }
                        wal_cas_pins.push_back((lsn, ts));
                    }
                }
                if frame_hdr.record_kind == WAL_REC_APP_META {
                    Self::collect_recovered_app_meta(
                        drv,
                        pl,
                        &mut cas,
                        lsn,
                        frame_hdr,
                        payload,
                        &mut applied_app_meta,
                        &mut app_meta_history,
                        &mut app_meta_cas_pins,
                    );
                }
                Self::apply_recovered_record(
                    drv,
                    pl,
                    &mut cold,
                    lsn,
                    frame_hdr,
                    payload,
                    now_ms,
                    &mut executions,
                    &mut act_deadlines,
                    &mut exec_index,
                    &mut dag,
                    &mut term_lru,
                );
            },
        )?;

        if let Some(hole) = report.mid_log_corruption_hole {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "mid-log WAL corruption hole detected at sector {} (expected LSN {}, found higher valid LSN {})",
                    hole.hole_sector_idx, hole.hole_expected_lsn, hole.higher_valid_lsn_found
                ),
            ));
        }

        // Scan `.flux.cas` physical tail so legacy tickets (`start_sector == 0`) never get overwritten.
        // Skip synchronous full-CAS BLAKE3 scan on boot: `CasIndexEntry::verified_on_disk` stays
        // `false` until lazily verified on read (`get_blob_into`) or dedup (`put_blob_tracked_with_gc`).
        cas.scan_occupied_tail(driver, &mut pool)?;
        if cfg.cluster_size > 1 {
            wal_cas_pins.retain(|&(_, t)| cas.contains_ticket(&t));
        }
        app_meta_cas_pins.retain(|t| cas.contains_ticket(t));
        term_lru.invalidate_reclaimed_cas(&cas);
        quorum.seed_recovered_lsn(wal.local_durable_lsn());
        // If rebooting a multi-node replica with an existing SuperBlock or WAL tail, boot in
        // `ReplicaRole::Follower` so `--replica-id 0` wins election cleanly instead of assuming
        // split-brain leadership over an active Term >= 1 cluster!


        // Seal static arena: zero bump-allocations permitted after `boot()`!
        arena.seal();

        let recovered_durable = wal.local_durable_lsn();
        let boot_pending_snap_end = sb
            .pending_snapshot_end_lsn()
            .filter(|&end_lsn| recovered_durable.is_none_or(|d| d < end_lsn));
        if boot_pending_snap_end.is_some() && wal.next_sector_idx() == 0 {
            wal.clear_durable_lsn_for_incomplete_snapshot();
            quorum.seed_recovered_lsn(None);
        }
        let effective_durable = wal.local_durable_lsn();
        if sb.data().base_lsn > 0 && boot_pending_snap_end.is_none() {
            quorum.advance_commit_floor(sb.data().base_lsn - 1);
        }
        let boot_last_ckpt_end = if sb.data().base_lsn > 0 && boot_pending_snap_end.is_none() {
            effective_durable.filter(|&d| d >= sb.data().base_lsn)
        } else {
            None
        };
        let boot_ckpt_pure_committed = sb.data().base_lsn > 0 && boot_pending_snap_end.is_none();
        let boot_verified_term_lsn = if cfg.cluster_size == 1 || quorum.role() == ReplicaRole::Leader {
            effective_durable
        } else {
            quorum.committed_lsn()
        };

        let next_seg_init = sb.data().active_segment_id.wrapping_add(1);
        let mut core_out = Self {
            cfg,
            pool,
            sb,
            wal,
            cas,
            cold,
            dag,
            timers,
            quorum,
            executions,
            act_deadlines,
            exec_index,
            term_lru,
            next_segment_id: next_seg_init,
            crash_rollover_stage,
            pending_snapshot_end_lsn: boot_pending_snap_end,
            last_checkpoint_end_lsn: boot_last_ckpt_end,
            checkpoint_pure_committed: boot_ckpt_pure_committed,
            verified_term_lsn: boot_verified_term_lsn,
            wf_links,
            wf_ready: FairReadyQueues::with_capacity(cfg.max_hot_executions),
            act_links,
            act_ready: FairReadyQueues::with_capacity(cfg.max_hot_executions),
            ready_bucket_scratch: Vec::with_capacity(64),
            reclassify_slot_scratch: Vec::with_capacity(64),
            last_poll_visited_slots: 0,
            pending_quorum_wakeups,
            fired_timer_scratch,
            deferred_fired_timers,
            expired_wft_scratch,
            cold_secs_scratch,
            ckpt_forked_members,
            ckpt_tree_edges,
            ckpt_tree_stack,
            ckpt_visited_words,
            ckpt_touched_chunks,
            ckpt_skipped_term_slots,
            last_public_tick_wft_len: 0,
            wal_cas_pins,
            staged_repl_cas_pins,
            reclaimed_cas_attestations,
            reclaimed_cas_cursor: 0,
            pending_cas_repl: Vec::new(),
            pending_pre_repl: Vec::new(),
            last_catchup_served: [(u64::MAX, 0); 3],
            applied_app_meta,
            app_meta_history,
            app_meta_cas_pins,
            external_cas_pins: Vec::new(),
            app_meta_checkpoint_cb: None,
            app_meta_checkpoint_frames: Vec::new(),
            app_meta_was_reset: false,
            _arena: arena,
        };

        if rearm_immediately
            && (core_out.cfg.cluster_size == 1 || core_out.quorum.role() == ReplicaRole::Leader)
        {
            core_out.rearm_recovered_queues_and_timers(driver, now_ms)?;
        }

        Ok(core_out)
    }

    /// Deterministically re-arm all active `wf_ready`, `act_ready`, retry-backoff timers, and
    /// concurrent `UserSleep` timers (firing any overdue timers immediately!). Shared by both
    /// cold disk `boot()` and live `VoteReply` Leader promotion!
    pub fn rearm_recovered_queues_and_timers<D: IoDriver>(
        &mut self,
        driver: &mut D,
        now_ms: u64,
    ) -> io::Result<()> {
        if now_ms > self.timers.cursor_ms() && self.timers.active_timers() == 0 {
            let _ = self.timers.advance_to(now_ms, |_| {});
        }
        let mut has_overdue_timer = false;
        for idx in 0..self.cfg.max_hot_executions {
            let Some(slot_snap) = self.executions.get(idx).cloned() else {
                continue;
            };
            if slot_snap.status.is_terminal() || slot_snap.status == ExecutionStatus::Pruned {
                continue;
            }
            if slot_snap.status == ExecutionStatus::WorkflowTurnReady && !slot_snap.workflow_task_leased {
                if self.cfg.cluster_size > 1 {
                    self.enqueue_on_quorum(slot_snap.pending_commit_lsn, idx, true, false);
                } else {
                    self.push_wf_ready(idx);
                }
            }
            if slot_snap.extra_act_count > 0 {
                let mut any_ready_now = false;
                for k in 0..(slot_snap.extra_act_count as usize) {
                    let aid = slot_snap.extra_act_ids[k];
                    let dl_idx = slot_snap.extra_act_dl_idx[k];
                    let due_ms = if dl_idx != NO_DL_SLOT {
                        self.act_deadlines
                            .get(dl_idx as u32)
                            .map(|d| d.retry_due_ms)
                            .unwrap_or(0)
                    } else {
                        0
                    };
                    let was_leased =
                        (slot_snap.extra_act_leased[k] & ACT_STATE_MASK) == ACT_STATE_LEASED;
                    let flag_bits = slot_snap.extra_act_leased[k]
                        & (ACT_FLAG_WAS_STARTED | ACT_FLAG_CANCEL_REQUESTED);
                    if was_leased {
                        let exec_due = if dl_idx != NO_DL_SLOT {
                            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                                let started = if d.current_attempt_started_ms > 0 {
                                    d.current_attempt_started_ms
                                } else {
                                    now_ms
                                };
                                d.current_attempt_started_ms = started;
                                d.last_heartbeat_ms = d.last_heartbeat_ms.max(now_ms);
                                Self::exec_deadline_for(d, started)
                            } else {
                                now_ms.saturating_add(30_000)
                            }
                        } else {
                            now_ms.saturating_add(30_000)
                        };
                        if exec_due <= now_ms {
                            has_overdue_timer = true;
                        }
                        let eth = self
                            .timers
                            .schedule_for_key(
                                exec_due.max(now_ms),
                                idx,
                                slot_snap.key,
                                aid,
                                TimerKind::ActivityTimeout,
                            )
                            .unwrap_or(TimerHandle::NONE);
                        if let Some(s) = self.executions.get_mut(idx) {
                            let prev_th = s.extra_act_timers[k];
                            if prev_th != TimerHandle::NONE {
                                let _ = self.timers.cancel(prev_th);
                            }
                            s.extra_act_leased[k] =
                                flag_bits | ACT_FLAG_WAS_STARTED | ACT_STATE_LEASED;
                            s.extra_act_timers[k] = eth;
                        }
                    } else if due_ms > now_ms {
                        let bth = self
                            .timers
                            .schedule_for_key(
                                due_ms,
                                idx,
                                slot_snap.key,
                                aid,
                                TimerKind::ActivityRetryBackoff,
                            )
                            .unwrap_or(TimerHandle::NONE);
                        if let Some(s) = self.executions.get_mut(idx) {
                            let prev_th = s.extra_act_timers[k];
                            if prev_th != TimerHandle::NONE {
                                let _ = self.timers.cancel(prev_th);
                            }
                            s.extra_act_leased[k] = flag_bits | ACT_STATE_BACKOFF;
                            s.extra_act_timers[k] = bth;
                        }
                    } else {
                        any_ready_now = true;
                        let q_dl = if dl_idx != NO_DL_SLOT {
                            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                                if d.retry_due_ms > 0 {
                                    d.attempt_queued_at_ms = d.retry_due_ms.max(d.attempt_queued_at_ms);
                                }
                                d.retry_due_ms = 0;
                                Self::queue_deadline_for(d)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let q_th = if let Some(q_due) = q_dl {
                            if q_due <= now_ms {
                                has_overdue_timer = true;
                            }
                            self.timers
                                .schedule_for_key(
                                    q_due.max(now_ms),
                                    idx,
                                    slot_snap.key,
                                    aid,
                                    TimerKind::ActivityTimeout,
                                )
                                .unwrap_or(TimerHandle::NONE)
                        } else {
                            TimerHandle::NONE
                        };
                        if let Some(s) = self.executions.get_mut(idx) {
                            let prev_th = s.extra_act_timers[k];
                            if prev_th != TimerHandle::NONE {
                                let _ = self.timers.cancel(prev_th);
                            }
                            s.extra_act_leased[k] = flag_bits | ACT_STATE_QUEUED;
                            s.extra_act_timers[k] = q_th;
                        }
                    }
                }
                if let Some(s) = self.executions.get_mut(idx) {
                    s.activity_task_leased = !s.has_unleased_activity();
                }
                if any_ready_now {
                    if self.cfg.cluster_size > 1 {
                        self.enqueue_on_quorum(slot_snap.pending_commit_lsn, idx, false, true);
                    } else {
                        self.push_act_ready(idx);
                    }
                }
            }

            // Reconstruct all concurrently active user timers `(tid, dur_ms, start_ts)`.
            let mut active_timers =
                SmallBuf::<(u32, u64, u64), 32, MAX_USER_TIMERS_PER_EXEC>::filled((0, 0, 0));
            let mut active_cnt = 0usize;
            self.dag.visit_lineage_steps(slot_snap.dag_head_chunk_idx, |_, step| {
                match step.kind {
                    FusedStepKind::TimerStarted => {
                        let tid = step.activity_or_timer_id;
                        let dur = step.timer_duration_ms();
                        let ts = step.timestamp_ms;
                        if let Some(existing) = active_timers[..active_cnt]
                            .iter_mut()
                            .find(|e| e.0 == tid)
                        {
                            *existing = (tid, dur, ts);
                        } else if active_cnt < MAX_USER_TIMERS_PER_EXEC {
                            active_timers[active_cnt] = (tid, dur, ts);
                            active_cnt += 1;
                        }
                    }
                    FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                        let tid = step.activity_or_timer_id;
                        if let Some(pos) = active_timers[..active_cnt]
                            .iter()
                            .position(|e| e.0 == tid)
                        {
                            active_timers[pos] = active_timers[active_cnt - 1];
                            active_cnt -= 1;
                        }
                    }
                    _ => {}
                }
            });

            if let Some(s) = self.executions.get_mut(idx) {
                s.cancel_all_user_timers(&mut self.timers);
            }
            for &(tid, dur_ms, start_ts) in &active_timers[..active_cnt] {
                let fire_at_ms = if start_ts > 0 {
                    start_ts.saturating_add(dur_ms)
                } else {
                    now_ms.saturating_add(dur_ms.max(10))
                };
                if fire_at_ms <= now_ms {
                    has_overdue_timer = true;
                }
                let th = self
                    .timers
                    .schedule_for_key(
                        fire_at_ms.max(now_ms),
                        idx,
                        slot_snap.key,
                        tid,
                        TimerKind::UserSleep,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(slot) = self.executions.get_mut(idx) {
                    let prev = slot.upsert_user_timer(tid, th);
                    let _ = self.timers.cancel(prev);
                }
            }
        }

        // Also re-arm `UserSleep` timers for any sleeping workflows residing in `ColdSleepStore`!
        if self.cold.sleeping_count() > 0 {
            self.drain_wal_in_flight(driver)?;
            self.cold
                .collect_sector_offsets(&mut self.cold_secs_scratch);
            let mut cbuf = [0u8; COLD_SNAP_BUF_LEN];
            for c_idx in 0..self.cold_secs_scratch.len() {
                let sec = self.cold_secs_scratch[c_idx];
                let Ok((ckey, clen)) = self.cold.peek_sector(driver, &mut self.pool, sec, &mut cbuf) else {
                    continue;
                };
                if clen < 25 {
                    continue;
                }
                let head_chunk = u32::from_le_bytes(cbuf[8..12].try_into().unwrap());
                let mut active_timers =
                    SmallBuf::<(u32, u64, u64), 32, MAX_USER_TIMERS_PER_EXEC>::filled((0, 0, 0));
                let mut active_cnt = 0usize;
                self.dag.visit_lineage_steps(head_chunk, |_, step| match step.kind {
                    FusedStepKind::TimerStarted => {
                        let tid = step.activity_or_timer_id;
                        let dur = step.timer_duration_ms();
                        let ts = step.timestamp_ms;
                        if let Some(existing) =
                            active_timers[..active_cnt].iter_mut().find(|e| e.0 == tid)
                        {
                            *existing = (tid, dur, ts);
                        } else if active_cnt < MAX_USER_TIMERS_PER_EXEC {
                            active_timers[active_cnt] = (tid, dur, ts);
                            active_cnt += 1;
                        }
                    }
                    FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                        let tid = step.activity_or_timer_id;
                        if let Some(pos) =
                            active_timers[..active_cnt].iter().position(|e| e.0 == tid)
                        {
                            active_timers[pos] = active_timers[active_cnt - 1];
                            active_cnt -= 1;
                        }
                    }
                    _ => {}
                });
                let mut cslot = Self::decode_cold_slot(ckey, &cbuf[..clen], now_ms);
                cslot.user_timer_count = 0;
                cslot.user_sleep_timer = TimerHandle::NONE;
                for &(tid, dur_ms, start_ts) in &active_timers[..active_cnt] {
                    let fire_at_ms = if start_ts > 0 {
                        start_ts.saturating_add(dur_ms)
                    } else {
                        now_ms.saturating_add(dur_ms.max(10))
                    };
                    if fire_at_ms <= now_ms {
                        has_overdue_timer = true;
                    }
                    let th = self
                        .timers
                        .schedule_for_key(
                            fire_at_ms.max(now_ms),
                            INVALID_SLAB_IDX,
                            ckey,
                            tid,
                            TimerKind::UserSleep,
                        )
                        .unwrap_or(TimerHandle::NONE);
                    let _ = cslot.upsert_user_timer(tid, th);
                }
                let updated_len = Self::encode_cold_slot(&cslot, &mut cbuf);
                let _ = self
                    .cold
                    .evict_to_cold(driver, &mut self.pool, ckey, &cbuf[..updated_len]);
            }
        }

        if has_overdue_timer && self.quorum.role() == ReplicaRole::Leader {
            let _ = self.tick_timers_internal(driver, now_ms)?;
            if self.wal.has_staged_records() {
                self.seal_and_queue_pre_repl(driver)?;
                self.drive_io_until_staging_free(driver)?;
            }
        }
        Ok(())
    }

    #[inline]
    fn queue_deadline_for(d: &ActivityDeadlineSlot) -> Option<u64> {
        let mut best: Option<u64> = None;
        if d.schedule_to_start_ms > 0 {
            best = Some(d.attempt_queued_at_ms.saturating_add(d.schedule_to_start_ms));
        }
        if d.schedule_to_close_ms > 0 {
            let s2c = d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms);
            best = Some(best.map_or(s2c, |b| b.min(s2c)));
        }
        best
    }

    #[inline]
    fn queue_timeout_type_for(d: &ActivityDeadlineSlot, now_ms: u64, was_started: bool) -> i32 {
        let s2s_due = (d.schedule_to_start_ms > 0)
            .then(|| d.attempt_queued_at_ms.saturating_add(d.schedule_to_start_ms));
        let s2c_due = (d.schedule_to_close_ms > 0)
            .then(|| d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms));
        match (s2s_due, s2c_due) {
            (Some(s2s), Some(s2c)) => {
                if s2c <= s2s && now_ms >= s2c {
                    3 // TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
                } else if now_ms >= s2s {
                    2 // TIMEOUT_TYPE_SCHEDULE_TO_START
                } else {
                    3 // TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
                }
            }
            (None, Some(_)) => {
                if was_started {
                    3 // TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
                } else {
                    2 // TIMEOUT_TYPE_SCHEDULE_TO_START (Temporal defaults schedule_to_start = schedule_to_close while unstarted)
                }
            }
            (Some(_), None) | (None, None) => 2, // TIMEOUT_TYPE_SCHEDULE_TO_START
        }
    }

    #[inline]
    fn exec_deadline_for(d: &ActivityDeadlineSlot, now_ms: u64) -> u64 {
        let mut best: Option<u64> = None;
        if d.start_to_close_ms > 0 {
            let started = if d.current_attempt_started_ms > 0 {
                d.current_attempt_started_ms
            } else {
                now_ms
            };
            best = Some(started.saturating_add(d.start_to_close_ms));
        }
        if d.heartbeat_ms > 0 {
            let hb = d
                .last_heartbeat_ms
                .max(now_ms)
                .saturating_add(d.heartbeat_ms);
            best = Some(best.map_or(hb, |b| b.min(hb)));
        }
        if d.schedule_to_close_ms > 0 {
            let s2c = d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms);
            best = Some(best.map_or(s2c, |b| b.min(s2c)));
        }
        best.unwrap_or_else(|| now_ms.saturating_add(30_000))
    }

    /// Restore `ActivityDeadlineSpec` onto a recovered hot activity slot (called by edge boot/failover).
    pub fn rehydrate_activity_deadline<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: &ExecutionKey,
        act_id: u32,
        specs: ActivityDeadlineSpec,
        now_ms: u64,
    ) -> io::Result<()> {
        let overdue = self.rehydrate_activity_deadline_deferred(key, act_id, specs, now_ms);
        if overdue && self.quorum.role() == ReplicaRole::Leader {
            self.tick_expired_timers_batch(driver, now_ms)?;
        }
        Ok(())
    }

    /// Arm recovered activity deadline timer without synchronously flushing the WAL per activity;
    /// returns `true` if the activity's deadline is already at or before `now_ms`.
    pub fn rehydrate_activity_deadline_deferred(
        &mut self,
        key: &ExecutionKey,
        act_id: u32,
        specs: ActivityDeadlineSpec,
        now_ms: u64,
    ) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(key) else {
            return false;
        };
        let Some(slot_snap) = self.executions.get(slot_idx).cloned() else {
            return false;
        };
        let c = slot_snap.extra_act_count as usize;
        let Some(k) = (0..c).find(|&i| slot_snap.extra_act_ids[i] == act_id) else {
            return false;
        };
        let dl_idx = slot_snap.extra_act_dl_idx[k];
        let sched_at = if specs.scheduled_at_ms > 0 {
            specs.scheduled_at_ms
        } else {
            now_ms
        };
        if dl_idx != NO_DL_SLOT {
            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                let prev_sched = d.scheduled_at_ms;
                d.max_attempts = specs.max_attempts;
                d.scheduled_at_ms = sched_at;
                if slot_snap.extra_act_attempts[k] <= 1 || d.attempt_queued_at_ms <= prev_sched {
                    d.attempt_queued_at_ms = sched_at;
                }
                d.schedule_to_close_ms = specs.schedule_to_close_ms;
                d.schedule_to_start_ms = specs.schedule_to_start_ms;
                d.start_to_close_ms = specs.start_to_close_ms;
                d.heartbeat_ms = specs.heartbeat_ms;
                if specs.heartbeat_ms > 0 {
                    d.last_heartbeat_ms = d.last_heartbeat_ms.max(now_ms);
                }
                d.initial_backoff_ms = specs.initial_backoff_ms;
                d.max_backoff_ms = specs.max_backoff_ms;
                d.backoff_coeff_x100 = specs.backoff_coeff_x100;
            }
        }
        let act_state = slot_snap.extra_act_leased[k] & ACT_STATE_MASK;
        let is_paused = (slot_snap.extra_act_leased[k] & ACT_FLAG_PAUSED) != 0;
        let mut overdue = false;
        if act_state == ACT_STATE_QUEUED && !is_paused {
            let q_due = if dl_idx != NO_DL_SLOT {
                self.act_deadlines
                    .get(dl_idx as u32)
                    .and_then(Self::queue_deadline_for)
            } else {
                None
            };
            let prev_th = slot_snap.extra_act_timers[k];
            let _ = self.timers.cancel(prev_th);
            if let Some(due) = q_due {
                let th = self
                    .timers
                    .schedule_for_key(
                        due.max(self.timers.cursor_ms()),
                        slot_idx,
                        *key,
                        act_id,
                        TimerKind::ActivityTimeout,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(s) = self.executions.get_mut(slot_idx) {
                    s.extra_act_timers[k] = th;
                }
                overdue = due <= now_ms;
            }
        } else if act_state == ACT_STATE_LEASED {
            let exec_due = if dl_idx != NO_DL_SLOT {
                self.act_deadlines.get(dl_idx as u32).map(|d| {
                    let started = if d.current_attempt_started_ms > 0 {
                        d.current_attempt_started_ms
                    } else {
                        now_ms
                    };
                    Self::exec_deadline_for(d, started)
                })
            } else {
                None
            };
            if let Some(due) = exec_due {
                let prev_th = slot_snap.extra_act_timers[k];
                let _ = self.timers.cancel(prev_th);
                let th = self
                    .timers
                    .schedule_for_key(
                        due.max(self.timers.cursor_ms()),
                        slot_idx,
                        *key,
                        act_id,
                        TimerKind::ActivityTimeout,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(s) = self.executions.get_mut(slot_idx) {
                    s.extra_act_timers[k] = th;
                }
                overdue = due <= now_ms;
            }
        }
        overdue
    }

    /// Fire and group-commit any overdue timers armed during batch rehydration.
    pub fn tick_expired_timers_batch<D: IoDriver>(
        &mut self,
        driver: &mut D,
        now_ms: u64,
    ) -> io::Result<()> {
        if self.quorum.role() == ReplicaRole::Leader {
            let _ = self.tick_timers_internal(driver, now_ms)?;
            if self.wal.has_staged_records() {
                self.seal_and_queue_pre_repl(driver)?;
                self.drive_io_until_staging_free(driver)?;
            }
        }
        Ok(())
    }

    /// Restore exact `wft_started_ms` for long-running (`> 4s`) workflow tasks from `MetaJournal`.
    pub fn override_step_wft_started_ms(
        &mut self,
        key: &ExecutionKey,
        step_seq: u32,
        wft_started_ms: u64,
    ) {
        if let Some(slot) = self.get_execution(key).cloned() {
            let _ = self
                .dag
                .set_step_wft_started_ms(slot.dag_head_chunk_idx, step_seq, wft_started_ms);
        }
    }

    /// Iterate over all currently occupied hot `ExecutionSlot`s (used by edge boot recovery).
    pub fn for_each_hot_slot<F: FnMut(&ExecutionSlot)>(&self, mut f: F) {
        for idx in 0..self.cfg.max_hot_executions {
            if let Some(slot) = self.executions.get(idx) {
                f(slot);
            }
        }
    }

    /// Ensure zero WAL `WriteFixed` SQEs are in flight on `driver` before issuing synchronous
    /// `Blake3CasArena` or `SuperBlockStore` I/Os on the shared `io_uring` instance!
    #[inline]
    pub fn drain_wal_in_flight<D: IoDriver>(&mut self, driver: &mut D) -> io::Result<()> {
        if self.wal.is_flush_in_flight() {
            self.drive_io_until_staging_free(driver)?;
        }
        Ok(())
    }

    /// Read and BLAKE3-verify an out-of-band `CasTicket` blob at the RPC boundary.
    pub fn read_cas_blob<D: IoDriver>(
        &mut self,
        driver: &mut D,
        ticket: &CasTicket,
    ) -> io::Result<Vec<u8>> {
        self.drain_wal_in_flight(driver)?;
        let mut out = vec![0u8; ticket.byte_len as usize];
        self.cas.get_blob_into(driver, &mut self.pool, ticket, &mut out)?;
        Ok(out)
    }

    #[inline]
    pub fn config(&self) -> &ShardConfig {
        &self.cfg
    }

    #[inline]
    pub fn hot_executions_count(&self) -> u32 {
        self.executions.len()
    }

    #[inline]
    pub fn terminal_lru_count(&self) -> u32 {
        self.term_lru.count
    }

    #[inline]
    pub fn archived_evictions_count(&self) -> u64 {
        self.term_lru.evicted_total
    }

    #[inline]
    pub fn archived_capacity(&self) -> usize {
        self.term_lru.archived.cap
    }

    #[inline]
    pub fn archived_occupied_count(&self) -> usize {
        self.term_lru.archived.occupied
    }

    #[inline]
    pub fn archived_tombstones_count(&self) -> usize {
        self.term_lru.archived.tombstones
    }

    #[inline]
    pub fn remove_archived_terminal(&mut self, key: &ExecutionKey) -> bool {
        self.term_lru.remove_archived(key)
    }

    #[inline]
    pub fn get_archived_terminal(&self, key: &ExecutionKey) -> Option<&ArchivedTerminalSummary> {
        self.term_lru.get_archived(key)
    }

    #[inline]
    pub fn arena_capacity_bytes(&self) -> usize {
        self._arena.capacity()
    }

    #[inline]
    pub fn arena_used_bytes(&self) -> usize {
        self._arena.used_bytes()
    }

    pub fn for_each_archived_terminal<F: FnMut(&ArchivedTerminalSummary)>(&self, mut f: F) {
        if self.term_lru.archived.cap == 0 || self.term_lru.archived.occupied == 0 {
            return;
        }
        for entry in self.term_lru.archived.as_slice() {
            if entry.is_occupied() {
                f(entry);
            }
        }
    }

    #[inline]
    fn max_evictable_lsn(&self) -> Option<u64> {
        if self.cfg.cluster_size > 1 && self.quorum.role() == ReplicaRole::Leader {
            Some(self.quorum.committed_lsn().unwrap_or(0))
        } else {
            None
        }
    }

    /// Reclaim oldest terminal executions into `ArchivedTerminalTable` whenever hot slabs cross
    /// their high-water mark (`87.5%`), preserving full L3 histories for recent runs while
    /// enabling continuous multi-million-workflow execution (`0 B/op`).
    #[inline]
    fn ensure_hot_headroom(&mut self, min_slots: u32, min_chunks: u32, min_steps: u32) {
        let want_slots = (self.cfg.max_hot_executions / 8)
            .clamp(2, 1024)
            .max(min_slots)
            .min(self.cfg.max_hot_executions);
        let want_chunks = (self.cfg.max_dag_chunks / 8)
            .clamp(4, 2048)
            .max(min_chunks)
            .min(self.cfg.max_dag_chunks);
        let want_steps = (self.cfg.max_hot_steps / 8)
            .clamp(16, 8192)
            .max(min_steps)
            .min(self.cfg.max_hot_steps);
        let max_lsn = self.max_evictable_lsn();
        self.term_lru.ensure_headroom(
            &mut self.executions,
            &mut self.exec_index,
            &mut self.dag,
            want_slots,
            want_chunks,
            want_steps,
            max_lsn,
        );
    }

    #[inline]
    pub fn get_execution(&self, key: &ExecutionKey) -> Option<&ExecutionSlot> {
        let idx = self.lookup_slot_idx(key)?;
        self.executions.get(idx)
    }

    #[inline]
    pub fn is_cold_sleeping(&self, key: &ExecutionKey) -> bool {
        self.cold.contains(key)
    }

    /// Inspect a single cold-evicted sleeping workflow by `ExecutionKey` without waking it.
    pub fn peek_cold_slot<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: &ExecutionKey,
    ) -> Option<ExecutionSlot> {
        if !self.cold.contains(key) {
            return None;
        }
        self.drain_wal_in_flight(driver).ok()?;
        let mut snap = [0u8; COLD_SNAP_BUF_LEN];
        let clen = self
            .cold
            .peek_by_key(driver, &mut self.pool, key, &mut snap)
            .ok()??;
        (clen >= 25).then(|| Self::decode_cold_slot(*key, &snap[..clen], 0))
    }

    /// Highest contiguous LSN on this Follower that has been cryptographically verified to match
    /// the current Leader's log in `self.quorum.term()` (`codex 59` / `claude 6.1`).
    #[inline]
    pub fn verified_follower_ack_lsn(&self) -> Option<u64> {
        if self.has_incomplete_snapshot() {
            return None;
        }
        match (self.verified_term_lsn, self.wal.local_durable_lsn()) {
            (Some(v), Some(d)) => Some(v.min(d)),
            _ => None,
        }
    }

    /// Stage an application metadata / schedule / outbox record (`WAL_REC_APP_META`) directly into
    /// the unified single-log `SegmentedWal` (inline if `<= 1024B`, or via `Blake3CasArena` +
    /// `wal_cas_pins` if `> 1024B`).
    pub fn stage_app_meta<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        let lsn = if payload.len() <= APP_META_INLINE_MAX_BYTES {
            self.stage_wal_record_at(driver, WAL_REC_APP_META, 0, now_ms, payload)?
        } else {
            let (ticket_opt, rec_flags) = self.prepare_payload_with_pins(driver, payload, &[])?;
            let ticket = ticket_opt.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "expected CAS ticket for >1024B AppMeta")
            })?;
            if !self.app_meta_cas_pins.contains(&ticket) {
                self.app_meta_cas_pins.push(ticket);
            }
            let ticket_bytes = ticket.to_bytes();
            let staged_lsn = self.stage_wal_record_at(
                driver,
                WAL_REC_APP_META,
                rec_flags,
                now_ms,
                &ticket_bytes,
            )?;
            self.record_wal_cas_pin(staged_lsn, ticket);
            staged_lsn
        };
        self.app_meta_history.push((lsn, payload.to_vec()));
        Ok(lsn)
    }

    /// Drain all recovered or follower-applied `WAL_REC_APP_META` `(lsn, bytes)` payloads in order.
    #[inline]
    pub fn drain_applied_app_meta(&mut self) -> Vec<(u64, Vec<u8>)> {
        std::mem::take(&mut self.applied_app_meta)
    }

    /// Inspect currently buffered `WAL_REC_APP_META` payloads without draining them.
    #[inline]
    pub fn peek_applied_app_meta(&self) -> &[(u64, Vec<u8>)] {
        &self.applied_app_meta
    }

    /// Returns `true` (and clears the flag) if a WAL recovery reset
    /// reset follower `AppMeta` state since the previous check.
    #[inline]
    pub fn take_app_meta_reset(&mut self) -> bool {
        std::mem::replace(&mut self.app_meta_was_reset, false)
    }

    /// Register an optional compaction callback invoked during `write_rollover_checkpoint` to emit
    /// compacted `WAL_REC_APP_META` frames into the shadow WAL segment.
    pub fn set_app_meta_checkpoint_callback<F>(&mut self, cb: F)
    where
        F: FnMut() -> Vec<Vec<u8>> + Send + 'static,
    {
        self.app_meta_checkpoint_cb = Some(Box::new(cb));
    }

    /// Set static/compacted `WAL_REC_APP_META` byte frames to emit on the next segment rollover.
    pub fn set_app_meta_checkpoint_frames(&mut self, frames: Vec<Vec<u8>>) {
        self.app_meta_checkpoint_frames = frames;
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_recovered_app_meta<D: IoDriver>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        cas: &mut Blake3CasArena,
        lsn: u64,
        frame_hdr: RecordFrameHeader,
        payload: &[u8],
        applied_out: &mut Vec<(u64, Vec<u8>)>,
        history_out: &mut Vec<(u64, Vec<u8>)>,
        cas_pins_out: &mut Vec<CasTicket>,
    ) {
        if (frame_hdr.flags & REC_FLAG_HAS_CAS_TICKET) != 0 {
            let Some(ticket) = CasTicket::from_bytes(payload) else {
                return;
            };
            let mut resolved = vec![0u8; ticket.byte_len as usize];
            if cas.get_blob_into(driver, pool, &ticket, &mut resolved).is_ok() {
                if !cas_pins_out.contains(&ticket) {
                    cas_pins_out.push(ticket);
                }
                history_out.push((lsn, resolved.clone()));
                applied_out.push((lsn, resolved));
            }
        } else {
            let bytes = payload.to_vec();
            history_out.push((lsn, bytes.clone()));
            applied_out.push((lsn, bytes));
        }
    }

    /// Returns `true` when an incomplete WAL rollover checkpoint fence is active
    /// whose trailing checkpoint sectors (`..=checkpoint_end_lsn`) are not yet contiguously durable.
    #[inline]
    pub fn has_incomplete_snapshot(&self) -> bool {
        self.pending_snapshot_end_lsn
            .is_some_and(|end_lsn| self.wal.local_durable_lsn().is_none_or(|d| d < end_lsn))
    }

    #[inline]
    fn refresh_snapshot_completeness(&mut self) {
        if let Some(end_lsn) = self.pending_snapshot_end_lsn {
            if self.wal.local_durable_lsn().is_some_and(|d| d >= end_lsn) {
                self.pending_snapshot_end_lsn = None;
                self.sb.set_pending_snapshot_end_lsn(None);
                self.last_checkpoint_end_lsn = Some(end_lsn);
                self.checkpoint_pure_committed = true;
                if self.sb.data().base_lsn > 0 {
                    self.quorum.advance_commit_floor(self.sb.data().base_lsn - 1);
                }
            }
        }
    }

    /// Read-only inspection of `(max_attempts, scheduled_at_ms, current_attempt_started_ms, retry_due_ms)`.
    #[inline]
    pub fn inspect_activity_deadline(&self, dl_idx: u16) -> Option<(u32, u64, u64, u64)> {
        if dl_idx == NO_DL_SLOT {
            return None;
        }
        let d = self.act_deadlines.get(dl_idx as u32)?;
        Some((
            d.max_attempts,
            d.scheduled_at_ms,
            d.current_attempt_started_ms,
            d.retry_due_ms,
        ))
    }

    /// Extended read-only inspection of `(max_attempts, scheduled_at_ms, current_attempt_started_ms, retry_due_ms, last_timeout_type)`.
    #[inline]
    pub fn inspect_activity_deadline_ext(&self, dl_idx: u16) -> Option<(u32, u64, u64, u64, u8)> {
        if dl_idx == NO_DL_SLOT {
            return None;
        }
        let d = self.act_deadlines.get(dl_idx as u32)?;
        Some((
            d.max_attempts,
            d.scheduled_at_ms,
            d.current_attempt_started_ms,
            d.retry_due_ms,
            d.last_timeout_type,
        ))
    }

    #[inline]
    pub fn get_activity_deadline(&self, dl_idx: u16) -> Option<&ActivityDeadlineSlot> {
        if dl_idx == NO_DL_SLOT {
            return None;
        }
        self.act_deadlines.get(dl_idx as u32)
    }

    /// Build a zero-allocation `PendingActivitySnapshot` for pending activity index `idx` (`0..slot.extra_act_count`),
    /// exposing `last_timeout_type` (`1` = `StartToClose`, `4` = `Heartbeat`) during retry backoff.
    #[inline]
    pub fn snapshot_pending_activity(
        &self,
        slot: &ExecutionSlot,
        idx: usize,
    ) -> Option<PendingActivitySnapshot> {
        if idx >= slot.extra_act_count as usize {
            return None;
        }
        let dl = self.get_activity_deadline(slot.extra_act_dl_idx[idx]);
        Some(PendingActivitySnapshot {
            activity_id: slot.extra_act_ids[idx],
            state_flags: slot.extra_act_leased[idx],
            attempt: slot.extra_act_attempts[idx].max(1),
            max_attempts: dl.map_or(0, |d| d.max_attempts),
            scheduled_at_ms: dl.map_or(0, |d| d.scheduled_at_ms),
            current_attempt_started_ms: dl.map_or(0, |d| d.current_attempt_started_ms),
            retry_due_ms: dl.map_or(0, |d| d.retry_due_ms),
            last_timeout_type: dl.map_or(0, |d| d.last_timeout_type),
        })
    }

    #[inline]
    fn active_leased_activity_started_ms(
        &self,
        slot_idx: u32,
        activity_id: u32,
        now_ms: u64,
    ) -> u64 {
        let Some(slot) = self.executions.get(slot_idx) else {
            return 0;
        };
        let c = slot.extra_act_count as usize;
        let Some(k) = (0..c).find(|&i| slot.extra_act_ids[i] == activity_id) else {
            return 0;
        };
        if (slot.extra_act_leased[k] & ACT_STATE_MASK) != ACT_STATE_LEASED {
            return 0;
        }
        let dl_idx = slot.extra_act_dl_idx[k];
        if dl_idx == NO_DL_SLOT {
            return 0;
        }
        self.act_deadlines
            .get(dl_idx as u32)
            .map_or(0, |d| {
                if d.current_attempt_started_ms > 0 {
                    d.current_attempt_started_ms.min(now_ms)
                } else {
                    0
                }
            })
    }

    /// `TimeoutType` that ended the attempt before the current one, `0` if a worker failed it or
    /// the activity is on its first attempt.
    #[inline]
    fn last_retry_timeout_type(&self, slot_idx: u32, activity_id: u32) -> u8 {
        let Some(slot) = self.executions.get(slot_idx) else {
            return 0;
        };
        let c = slot.extra_act_count as usize;
        let Some(k) = (0..c).find(|&i| slot.extra_act_ids[i] == activity_id) else {
            return 0;
        };
        self.get_activity_deadline(slot.extra_act_dl_idx[k])
            .map_or(0, |d| d.last_timeout_type)
    }

    /// Operator and workflow requests standing against a pending activity.
    #[inline]
    pub fn pending_activity_control(
        &self,
        key: &ExecutionKey,
        activity_id: u32,
    ) -> Option<PendingActivityControl> {
        let slot = self.get_execution(key)?;
        let c = slot.extra_act_count as usize;
        let k = (0..c).find(|&i| slot.extra_act_ids[i] == activity_id)?;
        let state = slot.extra_act_leased[k];
        Some(PendingActivityControl {
            running: (state & ACT_STATE_MASK) == ACT_STATE_LEASED,
            paused: (state & ACT_FLAG_PAUSED) != 0,
            reset: (state & ACT_FLAG_RESET) != 0,
            cancel_requested: (state & ACT_FLAG_CANCEL_REQUESTED) != 0,
        })
    }

    #[inline]
    fn lookup_slot_idx(&self, key: &ExecutionKey) -> Option<u32> {
        self.exec_index.find(key)
    }

    #[inline]
    fn insert_exec_index(&mut self, key: ExecutionKey, slot_idx: u32) {
        let ok = self.exec_index.insert(key, slot_idx);
        assert!(ok, "FixedExecTable capacity exhausted");
    }

    #[inline]
    fn remove_exec_index(&mut self, key: &ExecutionKey) -> Option<u32> {
        self.exec_index.remove(key)
    }

    /// Encode payload inline (`<= 256B`, matching `HotStepEntry::inline_bytes`) or spill to
    /// `Blake3CasArena` (`> 256B`) returning a 40B `CasTicket` so payloads of any size are 100% lossless!
    /// Automatically recycles unpinned CAS sectors across epochs while keeping live workflows pinned.
    #[inline]
    fn prepare_payload<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
    ) -> io::Result<(Option<CasTicket>, u16)> {
        self.prepare_payload_with_pin(driver, payload, None)
    }

    #[inline]
    fn min_peer_durable_lsn(&self) -> Option<u64> {
        if self.cfg.cluster_size <= 1 {
            return self.wal.local_durable_lsn();
        }
        let mut min_lsn: Option<u64> = None;
        for r in 0..CLUSTER_REPLICAS {
            if r as u8 == self.cfg.replica_id {
                continue;
            }
            let peer_d = self.quorum.replica_durable_lsn(r as u8)?;
            min_lsn = Some(min_lsn.map_or(peer_d, |m| m.min(peer_d)));
        }
        min_lsn
    }

    #[inline]
    fn record_wal_cas_pin(&mut self, lsn: u64, ticket: CasTicket) {
        if self.cfg.cluster_size <= 1 {
            return;
        }
        let base_lsn = self.sb.data().base_lsn;
        let min_peer = self.min_peer_durable_lsn();
        while let Some(&(front_lsn, _)) = self.wal_cas_pins.front() {
            if front_lsn < base_lsn || min_peer.is_some_and(|mp| front_lsn <= mp) {
                let _ = self.wal_cas_pins.pop_front();
            } else {
                break;
            }
        }
        while self.wal_cas_pins.len() >= MAX_WAL_CAS_PINS {
            let _ = self.wal_cas_pins.pop_front();
        }
        self.wal_cas_pins.push_back((lsn, ticket));
    }

    #[allow(dead_code)]
    #[inline]
    fn record_reclaimed_cas_attestation(&mut self, term: u64, ticket: CasTicket) {
        if self.is_attested_reclaimed_cas(term, &ticket) {
            return;
        }
        const MAX_RECLAIMED_ATTESTATIONS: usize = 2048;
        if self.reclaimed_cas_attestations.len() < MAX_RECLAIMED_ATTESTATIONS {
            self.reclaimed_cas_attestations.push((term, ticket));
        } else {
            let idx = self.reclaimed_cas_cursor % MAX_RECLAIMED_ATTESTATIONS;
            self.reclaimed_cas_attestations[idx] = (term, ticket);
            self.reclaimed_cas_cursor = self.reclaimed_cas_cursor.wrapping_add(1);
        }
    }

    #[allow(dead_code)]
    #[inline]
    fn is_attested_reclaimed_cas(&self, term: u64, ticket: &CasTicket) -> bool {
        self.reclaimed_cas_attestations
            .iter()
            .any(|(t_term, t)| *t_term == term && t == ticket)
    }

    #[allow(dead_code)]
    #[inline]
    fn clear_reclaimed_cas_attestations(&mut self) {
        self.reclaimed_cas_attestations.clear();
        self.reclaimed_cas_cursor = 0;
    }

    /// Compact and evict closed terminal executions whose DAG lineage references any `CasTicket`
    /// already reclaimed by a `.flux.cas` wrap (`!self.cas.contains_ticket(&t)`), and invalidate
    /// reclaimed CAS references inside `ArchivedTerminalSummary`.
    fn evict_reclaimed_cas_terminals(&mut self) {
        let max_evictable_lsn = if self.cfg.cluster_size > 1 {
            self.quorum.committed_lsn()
        } else {
            self.wal.local_durable_lsn()
        };
        for slot_idx in 0..self.cfg.max_hot_executions {
            let Some(slot) = self.executions.get(slot_idx).cloned() else {
                continue;
            };
            if slot.status == ExecutionStatus::Pruned
                || !slot.status.is_terminal()
                || slot.in_wf_ready_queue
                || slot.in_act_ready_queue
                || slot.in_quorum_wakeup
                || slot.workflow_task_leased
            {
                continue;
            }
            if let Some(max_lsn) = max_evictable_lsn {
                if slot.pending_commit_lsn > max_lsn {
                    continue;
                }
            } else if self.cfg.cluster_size > 1 {
                continue;
            }

            let mut has_reclaimed_cas = false;
            let cas = &self.cas;
            self.dag
                .visit_lineage_steps(slot.dag_head_chunk_idx, |_, st| {
                    if st.is_cas_ticket {
                        let live = CasTicket::from_bytes(st.payload_slice())
                            .is_some_and(|t| cas.contains_ticket(&t));
                        if !live {
                            has_reclaimed_cas = true;
                        }
                    }
                });
            if !has_reclaimed_cas {
                continue;
            }

            let started_at_ms = self
                .dag
                .first_step_of_lineage(slot.dag_head_chunk_idx)
                .map(|s| s.timestamp_ms)
                .unwrap_or(slot.last_active_ms);
            let mut inline_bytes = [0u8; 256];
            let mut inline_len = 0u16;
            let mut is_cas_ticket = false;
            let mut payload_evicted = false;
            let mut closed_at_ms = slot.last_active_ms;
            let mut closed_lsn = slot.pending_commit_lsn;
            let mut wft_started_ms = slot.last_completed_wft_started_ms;
            if let Some(last_st) = self.dag.last_step_of_lineage(slot.dag_head_chunk_idx) {
                if last_st.is_cas_ticket {
                    if CasTicket::from_bytes(last_st.payload_slice())
                        .is_some_and(|t| self.cas.contains_ticket(&t))
                    {
                        inline_len = last_st.inline_len;
                        is_cas_ticket = true;
                        inline_bytes = last_st.inline_bytes;
                    } else {
                        payload_evicted = true;
                    }
                } else {
                    inline_len = last_st.inline_len;
                    is_cas_ticket = false;
                    inline_bytes = last_st.inline_bytes;
                }
                if last_st.timestamp_ms > 0 {
                    closed_at_ms = last_st.timestamp_ms;
                }
                if last_st.lsn > 0 {
                    closed_lsn = last_st.lsn;
                }
                if last_st.wft_started_ms > 0 {
                    wft_started_ms = last_st.wft_started_ms;
                }
            }

            self.term_lru.insert_archived(ArchivedTerminalSummary {
                key: slot.key,
                workflow_type_hash: slot.workflow_type_hash,
                created_lsn: slot.created_lsn,
                closed_lsn,
                started_at_ms,
                closed_at_ms,
                wft_started_ms,
                last_step_seq: slot.next_step_seq.saturating_sub(1),
                billable_step_count: slot.billable_step_count,
                inline_len,
                status_raw: slot.status as u8,
                is_cas_ticket,
                payload_evicted,
                inline_bytes,
            });

            self.term_lru
                .unlink(&mut self.executions, slot_idx, slot.in_term_lru);
            let _ = self.exec_index.remove(&slot.key);
            let _ = self.executions.remove(slot_idx);
            let _ = self.dag.release_branch_chain(slot.dag_head_chunk_idx);
            self.term_lru.evicted_total += 1;
        }
        self.term_lru.invalidate_reclaimed_cas(&self.cas);
    }

    /// Admission-priority payload helper for `start_workflow` and `signal_workflow`:
    /// refuses to consume the final 8% completion-only CAS headroom once at `hard_max_sectors`,
    /// guaranteeing in-flight workflows can always complete/terminate and release CAS space.
    #[inline]
    fn prepare_payload_admission<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
    ) -> io::Result<(Option<CasTicket>, u16)> {
        self.prepare_payload_with_pins_priority(driver, payload, &[], false)
    }

    #[inline]
    fn prepare_payload_with_pin<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        extra_pin: Option<CasTicket>,
    ) -> io::Result<(Option<CasTicket>, u16)> {
        match extra_pin {
            Some(ref pin) => {
                self.prepare_payload_with_pins(driver, payload, std::slice::from_ref(pin))
            }
            None => self.prepare_payload_with_pins(driver, payload, &[]),
        }
    }

    #[inline]
    pub fn prepare_payload_with_pins<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        extra_pins: &[CasTicket],
    ) -> io::Result<(Option<CasTicket>, u16)> {
        self.prepare_payload_with_pins_priority(driver, payload, extra_pins, true)
    }

    #[inline]
    fn prepare_payload_with_pins_priority<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        extra_pins: &[CasTicket],
        allow_headroom: bool,
    ) -> io::Result<(Option<CasTicket>, u16)> {
        if payload.len() > 256 {
            if let Some(ticket) = self.cas.lookup_existing(payload) {
                if self.cfg.cluster_size > 1 && self.quorum.role() == ReplicaRole::Leader {
                    let cur_lsn = self.wal.next_lsn();
                    let cur_term = self.quorum.term();
                    let cur_epoch = self.wal.segment_epoch();
                    let min_peer = self.min_peer_durable_lsn();
                    self.record_wal_cas_pin(cur_lsn, ticket);
                    if !self.cas.is_ticket_durable_on_all_peers(
                        &ticket, cur_term, cur_epoch, min_peer,
                    ) && !self.pending_cas_repl.iter().any(|(t, _)| *t == ticket)
                    {
                        self.pending_cas_repl.push((ticket, payload.to_vec()));
                        self.cas
                            .mark_ticket_replicated(&ticket, cur_term, cur_epoch, cur_lsn);
                    }
                }
                return Ok((Some(ticket), REC_FLAG_HAS_CAS_TICKET));
            }
            self.drain_wal_in_flight(driver)?;
            let max_lsn = self.max_evictable_lsn();
            let base_lsn = self.sb.data().base_lsn;
            let min_peer_next_lsn = if self.cfg.cluster_size > 1
                && self.quorum.role() == ReplicaRole::Leader
            {
                Some(self.min_peer_durable_lsn().map_or(0, |d| d.saturating_add(1)).max(base_lsn))
            } else {
                None
            };
            let uncommitted_floor_lsn = if self.cfg.cluster_size > 1
                && self.quorum.role() == ReplicaRole::Leader
            {
                Some(self.quorum.committed_lsn().map_or(0, |c| c.saturating_add(1)).max(base_lsn))
            } else {
                None
            };
            let executions = &mut self.executions;
            let exec_index = &mut self.exec_index;
            let dag = &mut self.dag;
            let term_lru = &mut self.term_lru;
            let pending_cas_repl = &self.pending_cas_repl;
            let wal_cas_pins = &self.wal_cas_pins;
            let app_meta_cas_pins = &self.app_meta_cas_pins;
            let external_cas_pins = &mut self.external_cas_pins;
            let mut unpinned_archived = false;

            let (ticket, newly_written) = self.cas.put_blob_tracked_with_gc_priority(
                driver,
                &mut self.pool,
                payload,
                allow_headroom,
                |bitmap, max_sectors, gc_pass| {
                    for ep in extra_pins {
                        let secs = (ep.byte_len as u64).div_ceil(4096).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bitmap,
                            ep.start_sector as u64,
                            secs,
                            max_sectors,
                        );
                    }
                    for amt in app_meta_cas_pins {
                        let secs = (amt.byte_len as u64).div_ceil(4096).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bitmap,
                            amt.start_sector as u64,
                            secs,
                            max_sectors,
                        );
                    }
                    if gc_pass <= 1 {
                        for &(_, ext_t) in external_cas_pins.iter() {
                            let secs = (ext_t.byte_len as u64).div_ceil(4096).max(1);
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bitmap,
                                ext_t.start_sector as u64,
                                secs,
                                max_sectors,
                            );
                        }
                    } else {
                        external_cas_pins.clear();
                    }
                    if gc_pass == 1 {
                        // Pass 1: incrementally compact only the oldest 25% of closed CAS-holding
                        // terminal runs while keeping the newest 32 closed runs hot in `dag` so
                        // immediate post-close `GetWorkflowExecutionHistory` / `Replayer` audits
                        // never lose intermediate DAG history during routine CAS arena wraps!
                        let target_evict = ((term_lru.count as usize) / 4).max(1);
                        let mut evicted = 0usize;
                        while evicted < target_evict && term_lru.count > 8 {
                            if !term_lru.evict_one_cas_holder_ready(
                                executions, exec_index, dag, max_lsn,
                            ) {
                                break;
                            }
                            evicted += 1;
                        }
                        term_lru.for_each_archived_cas_ticket(|t| {
                            let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bitmap,
                                t.start_sector as u64,
                                secs,
                                max_sectors,
                            );
                        });
                    } else if gc_pass == 2 {
                        // Pass 2: compact all remaining closed CAS-holding terminal runs from hot
                        // `dag` into `ArchivedTerminalSummary` AND unpin committed `wal_cas_pins`
                        // (`< uncommitted_floor_lsn`) BEFORE ever evicting `ArchivedTerminalSummary`
                        // close payloads when a 3rd cluster replica is offline!
                        while term_lru.count > 0 {
                            if !term_lru.evict_one_cas_holder_ready(
                                executions, exec_index, dag, max_lsn,
                            ) {
                                break;
                            }
                        }
                        term_lru.for_each_archived_cas_ticket(|t| {
                            let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bitmap,
                                t.start_sector as u64,
                                secs,
                                max_sectors,
                            );
                        });
                    } else if gc_pass >= 3 {
                        // Pass 3+: last-resort escape hatch allowing reclamation of archived
                        // terminal close payloads so live running workflows never starve.
                        unpinned_archived = true;
                        while term_lru.count > 0 {
                            if !term_lru.evict_one_cas_holder_ready(
                                executions, exec_index, dag, max_lsn,
                            ) {
                                break;
                            }
                        }
                    } else {
                        // Pass 0: sweep unreferenced intermediate CAS blobs without evicting
                        // hot terminal histories or archived terminal summaries.
                        term_lru.for_each_archived_cas_ticket(|t| {
                            let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bitmap,
                                t.start_sector as u64,
                                secs,
                                max_sectors,
                            );
                        });
                    }
                    let wal_pin_floor = if gc_pass <= 1 {
                        min_peer_next_lsn
                    } else {
                        uncommitted_floor_lsn
                    };
                    if let Some(floor_lsn) = wal_pin_floor {
                        for &(p_lsn, t) in wal_cas_pins {
                            if p_lsn >= floor_lsn {
                                let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                Blake3CasArena::mark_sector_range_in_bitmap(
                                    bitmap,
                                    t.start_sector as u64,
                                    secs,
                                    max_sectors,
                                );
                            }
                        }
                    }
                    dag.for_each_live_cas_ticket(|t| {
                        let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bitmap,
                            t.start_sector as u64,
                            secs,
                            max_sectors,
                        );
                    });
                    for (t, _) in pending_cas_repl {
                        let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bitmap,
                            t.start_sector as u64,
                            secs,
                            max_sectors,
                        );
                    }
                },
            )?;
            if unpinned_archived {
                self.term_lru.invalidate_reclaimed_cas(&self.cas);
            }
            if self.cfg.cluster_size > 1 && self.quorum.role() == ReplicaRole::Leader {
                let cur_lsn = self.wal.next_lsn();
                let cur_term = self.quorum.term();
                let cur_epoch = self.wal.segment_epoch();
                let min_peer = self.min_peer_durable_lsn();
                self.record_wal_cas_pin(cur_lsn, ticket);
                let needs_repl = newly_written
                    || !self.cas.is_ticket_durable_on_all_peers(
                        &ticket, cur_term, cur_epoch, min_peer,
                    );
                if needs_repl && !self.pending_cas_repl.iter().any(|(t, _)| *t == ticket) {
                    self.pending_cas_repl.push((ticket, payload.to_vec()));
                    self.cas
                        .mark_ticket_replicated(&ticket, cur_term, cur_epoch, cur_lsn);
                }
            }
            Ok((Some(ticket), REC_FLAG_HAS_CAS_TICKET))
        } else {
            Ok((None, 0))
        }
    }

    /// Pre-store a large payload in `Blake3CasArena` before multi-step transitions like
    /// `ContinueAsNew` so the subsequent `start_workflow` is guaranteed an `O(1)` CAS hit
    /// and never fails partway through closing the predecessor run.
    #[inline]
    pub fn prewarm_cas_payload<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
    ) -> io::Result<()> {
        let _ = self.prepare_payload_with_pins(driver, payload, &[])?;
        Ok(())
    }

    /// Pre-store `payload` in `Blake3CasArena` while keeping `extra_pin` protected across all GC passes.
    #[inline]
    pub fn prewarm_cas_payload_with_pin<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        extra_pin: Option<CasTicket>,
    ) -> io::Result<Option<CasTicket>> {
        match extra_pin {
            Some(ref pin) => {
                self.prewarm_cas_payload_with_pins(driver, payload, std::slice::from_ref(pin))
            }
            None => self.prewarm_cas_payload_with_pins(driver, payload, &[]),
        }
    }

    /// Pre-store `payload` in `Blake3CasArena` while keeping all `extra_pins` protected across all GC passes.
    #[inline]
    pub fn prewarm_cas_payload_with_pins<D: IoDriver>(
        &mut self,
        driver: &mut D,
        payload: &[u8],
        extra_pins: &[CasTicket],
    ) -> io::Result<Option<CasTicket>> {
        let (ticket_opt, _) = self.prepare_payload_with_pins(driver, payload, extra_pins)?;
        Ok(ticket_opt)
    }

    /// Append a record to `SegmentedWal`, automatically flushing the current 4 KiB staging buffer
    /// first if `StagingSectorFull` and writing a zero-allocation dense state checkpoint if `SegmentFull`.
    #[inline]
    fn seal_and_queue_pre_repl<D: IoDriver>(&mut self, driver: &mut D) -> io::Result<()> {
        if self.wal.maybe_seal_and_submit(driver, &mut self.pool)?.is_some() {
            self.pending_cas_repl.clear();
        }
        Ok(())
    }

    #[inline]
    fn stage_wal_record<D: IoDriver>(
        &mut self,
        driver: &mut D,
        kind: u16,
        flags: u16,
        record_bytes: &[u8],
    ) -> io::Result<u64> {
        let ts_ms = self.timers.cursor_ms();
        self.stage_wal_record_at(driver, kind, flags, ts_ms, record_bytes)
    }

    #[inline]
    fn stage_wal_record_at<D: IoDriver>(
        &mut self,
        driver: &mut D,
        kind: u16,
        mut flags: u16,
        ts_ms: u64,
        record_bytes: &[u8],
    ) -> io::Result<u64> {
        let is_non_step = matches!(
            kind,
            WAL_REC_LEADER_NOOP
                | WAL_REC_BRANCH_PRUNED
                | WAL_REC_ARCHIVED_TERMINAL
                | WAL_REC_APP_META
                | WAL_REC_DIRTY_WFT_WAKEUP
                | WAL_REC_ACTIVITY_STARTED
                | WAL_REC_ACTIVITY_LEASE_ABORTED
                | WAL_REC_ACTIVITY_RETRY
                | WAL_REC_FORK_COMMITTED
        );
        let is_terminal_close = matches!(
            kind,
            WAL_REC_WORKFLOW_COMPLETED
                | WAL_REC_WORKFLOW_FAILED
                | WAL_REC_WORKFLOW_CANCELED
                | WAL_REC_WORKFLOW_CONTINUED_AS_NEW
                | WAL_REC_WORKFLOW_TERMINATED
                | WAL_REC_WORKFLOW_TIMED_OUT
        );
        if !is_non_step {
            if is_terminal_close {
                if self.dag.steps_available() < 2 || self.dag.chunks_available() < 1 {
                    self.ensure_hot_headroom(0, 1, 2);
                }
                if self.dag.steps_available() == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "hot step slab full",
                    ));
                }
            } else {
                let close_reserve = if self.cfg.max_hot_steps >= 4096 {
                    256
                } else if self.cfg.max_hot_steps >= 256 {
                    8
                } else {
                    0
                };
                if self.dag.steps_available() <= close_reserve + 4
                    || self.dag.chunks_available() < 2
                {
                    self.ensure_hot_headroom(0, 2, close_reserve + 4);
                }
                if self.dag.steps_available() <= close_reserve {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "hot step slab full",
                    ));
                }
            }
        }
        if ts_ms > 0 {
            flags |= REC_FLAG_HAS_EPOCH_TS;
        }
        for _attempt in 0..3 {
            match self
                .wal
                .append_record_at_time(&mut self.pool, kind, flags, ts_ms, record_bytes)
            {
                Ok(lsn) => return Ok(lsn),
                Err(WalAppendError::StagingSectorFull) => {
                    self.seal_and_queue_pre_repl(driver)?;
                    if self.wal.is_flush_in_flight() {
                        self.drive_io_until_staging_free(driver)?;
                    }
                }
                Err(WalAppendError::SegmentFull) => {
                    if self.wal.has_staged_records() {
                        self.seal_and_queue_pre_repl(driver)?;
                    }
                    self.drive_io_until_staging_free(driver)?;
                    if self.cfg.cluster_size > 1 && self.quorum.role() == ReplicaRole::Leader {
                        if let Some(c) = self.quorum.committed_lsn() {
                            let max_uncommitted = (self.wal.max_sectors_per_segment() / 2).max(2);
                            let cur_next = self.wal.next_lsn();
                            let comm_next = c.saturating_add(1);
                            if cur_next.saturating_sub(comm_next) > max_uncommitted {
                                return Err(io::Error::new(
                                    io::ErrorKind::WouldBlock,
                                    "cluster leader refuses WAL segment rollover without quorum commit progress",
                                ));
                            }
                        }
                    }
                    let was_pure_committed = self.cfg.cluster_size == 1
                        || self.quorum.committed_lsn() == self.wal.local_durable_lsn();
                    let saved_ckpt_pure = self.checkpoint_pure_committed;
                    let seg_id = self.next_segment_id;
                    let saved_wal_anchor = self.wal.capture_active_state();
                    let saved_quorum = self.quorum;
                    let saved_pre_repl_len = self.pending_pre_repl.len();
                    let saved_last_ckpt_end = self.last_checkpoint_end_lsn;
                    self.next_segment_id = seg_id.wrapping_add(1);

                    // Crash-safe ping-pong shadow segment replacement:
                    // 1. Write & flush 100% of replacement checkpoint into inactive segment file (`wal` or `wal.1`)
                    //    WITHOUT touching the previous segment file or publishing a new `SuperBlock` yet!
                    let (_new_epoch, new_base_lsn, _new_genesis_mac) =
                        self.wal.begin_shadow_segment(seg_id);
                    if let Err(e) = self.write_rollover_checkpoint(driver) {
                        self.wal.abort_shadow_segment(driver, saved_wal_anchor);
                        let post_committed = self.quorum.committed_lsn();
                        self.quorum = saved_quorum;
                        self.quorum.seed_recovered_lsn(self.wal.local_durable_lsn());
                        if let Some(c) = post_committed {
                            self.quorum.advance_commit_floor(c);
                        }
                        self.next_segment_id = seg_id;
                        self.last_checkpoint_end_lsn = saved_last_ckpt_end;
                        self.checkpoint_pure_committed = saved_ckpt_pure;
                        self.pending_pre_repl.truncate(saved_pre_repl_len);
                        while self
                            .wal_cas_pins
                            .back()
                            .is_some_and(|&(p_lsn, _)| p_lsn >= new_base_lsn)
                        {
                            let _ = self.wal_cas_pins.pop_back();
                        }
                        return Err(e);
                    }
                    let ckpt_end_lsn =
                        (self.wal.next_lsn() > new_base_lsn).then(|| self.wal.next_lsn() - 1);
                    self.last_checkpoint_end_lsn = ckpt_end_lsn;

                    if self.crash_rollover_stage == 1 {
                        std::process::abort();
                    }

                    // 2. Atomically flip `SuperBlock` ONLY AFTER 100% of replacement sectors are durable!
                    if let Err(e) =
                        self.wal
                            .publish_shadow_superblock(driver, &mut self.pool, &mut self.sb)
                    {
                        self.wal.abort_shadow_segment(driver, saved_wal_anchor);
                        let post_committed = self.quorum.committed_lsn();
                        self.quorum = saved_quorum;
                        self.quorum.seed_recovered_lsn(self.wal.local_durable_lsn());
                        if let Some(c) = post_committed {
                            self.quorum.advance_commit_floor(c);
                        }
                        self.next_segment_id = seg_id;
                        self.last_checkpoint_end_lsn = saved_last_ckpt_end;
                        self.checkpoint_pure_committed = saved_ckpt_pure;
                        self.pending_pre_repl.truncate(saved_pre_repl_len);
                        while self
                            .wal_cas_pins
                            .back()
                            .is_some_and(|&(p_lsn, _)| p_lsn >= new_base_lsn)
                        {
                            let _ = self.wal_cas_pins.pop_back();
                        }
                        return Err(e);
                    }
                    self.pending_snapshot_end_lsn = None;
                    self.checkpoint_pure_committed = was_pure_committed;
                    for skipped_idx in self.ckpt_skipped_term_slots.drain(..) {
                        self.term_lru.demote_slot_at(
                            skipped_idx,
                            &mut self.executions,
                            &mut self.exec_index,
                            &mut self.dag,
                        );
                    }
                    while self
                        .wal_cas_pins
                        .front()
                        .is_some_and(|&(p_lsn, _)| p_lsn < new_base_lsn)
                    {
                        let _ = self.wal_cas_pins.pop_front();
                    }

                    if self.crash_rollover_stage == 2 {
                        std::process::abort();
                    }
                }
            }
        }
        Err(io::Error::new(
            io::ErrorKind::StorageFull,
            "WAL record staging failed after segment recycle",
        ))
    }

    #[inline]
    fn find_root_chunk_idx(&self, mut chunk_idx: u32) -> u32 {
        let max_depth = self.dag.chunks_capacity();
        let mut guard = 0u32;
        while chunk_idx != INVALID_SLAB_IDX && guard <= max_depth {
            let Some(node) = self.dag.get_chunk(chunk_idx) else {
                break;
            };
            if node.parent_slab_idx == INVALID_SLAB_IDX {
                return chunk_idx;
            }
            chunk_idx = node.parent_slab_idx;
            guard += 1;
        }
        INVALID_SLAB_IDX
    }

    #[inline]
    fn append_checkpoint_raw_record<D: IoDriver>(
        &mut self,
        driver: &mut D,
        rec_kind: u16,
        rflags: u16,
        ts_ms: u64,
        payload: &[u8],
    ) -> io::Result<()> {
        loop {
            match self
                .wal
                .append_record_at_time(&mut self.pool, rec_kind, rflags, ts_ms, payload)
            {
                Ok(_) => return Ok(()),
                Err(WalAppendError::StagingSectorFull) => {
                    self.seal_and_queue_pre_repl(driver)?;
                    if !self.wal.can_pipeline_submit() && self.wal.is_flush_in_flight() {
                        self.drive_io_until_staging_free(driver)?;
                    }
                }
                Err(WalAppendError::SegmentFull) => {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        "checkpoint exceeded shadow WAL segment capacity",
                    ));
                }
            }
        }
    }

    fn emit_hot_slot_activity_retries<D: IoDriver>(
        &mut self,
        driver: &mut D,
        slot: &ExecutionSlot,
    ) -> io::Result<()> {
        for k in 0..(slot.extra_act_count as usize) {
            let att = slot.extra_act_attempts[k].max(1);
            let is_leased = (slot.extra_act_leased[k] & ACT_STATE_MASK) == ACT_STATE_LEASED;
            let was_started = (slot.extra_act_leased[k] & ACT_FLAG_WAS_STARTED) != 0;
            let dl_idx = slot.extra_act_dl_idx[k];
            let (due, last_to, started_ms) = if dl_idx != NO_DL_SLOT {
                self.act_deadlines
                    .get(dl_idx as u32)
                    .map(|d| (d.retry_due_ms, d.last_timeout_type, d.current_attempt_started_ms))
                    .unwrap_or((0, 0, 0))
            } else {
                (0, 0, 0)
            };
            if is_leased {
                let mut sbuf = [0u8; 32];
                sbuf[0..4].copy_from_slice(&slot.key.namespace_id.to_le_bytes());
                sbuf[4..20].copy_from_slice(&slot.key.root_exec_id.to_le_bytes());
                sbuf[20..24].copy_from_slice(&slot.key.branch_id.to_le_bytes());
                sbuf[24..28].copy_from_slice(&slot.extra_act_ids[k].to_le_bytes());
                sbuf[28..32].copy_from_slice(&att.to_le_bytes());
                let sflags = if started_ms > 0 { REC_FLAG_HAS_EPOCH_TS } else { 0 };
                self.append_checkpoint_raw_record(
                    driver,
                    WAL_REC_ACTIVITY_STARTED,
                    sflags,
                    started_ms,
                    &sbuf,
                )?;
            } else if was_started || att > 1 || due > 0 || last_to > 0 {
                let mut rbuf = [0u8; 40];
                rbuf[0..4].copy_from_slice(&slot.key.namespace_id.to_le_bytes());
                rbuf[4..20].copy_from_slice(&slot.key.root_exec_id.to_le_bytes());
                rbuf[20..24].copy_from_slice(&slot.key.branch_id.to_le_bytes());
                rbuf[24..28].copy_from_slice(&slot.extra_act_ids[k].to_le_bytes());
                rbuf[28..32].copy_from_slice(&att.to_le_bytes());
                rbuf[32..40].copy_from_slice(&0u64.to_le_bytes());
                let mut rflags = if due > 0 { REC_FLAG_HAS_EPOCH_TS } else { 0 };
                if was_started {
                    rflags |= REC_FLAG_ACT_WAS_STARTED;
                }
                rflags |= ((last_to as u16) & 0x0F) << 4;
                self.append_checkpoint_raw_record(
                    driver,
                    WAL_REC_ACTIVITY_RETRY,
                    rflags,
                    due,
                    &rbuf,
                )?;
            }
        }
        if slot.status == ExecutionStatus::WorkflowTurnReady || slot.dirty_wft_wakeup {
            let mut wbuf = [0u8; 24];
            wbuf[0..4].copy_from_slice(&slot.key.namespace_id.to_le_bytes());
            wbuf[4..20].copy_from_slice(&slot.key.root_exec_id.to_le_bytes());
            wbuf[20..24].copy_from_slice(&slot.key.branch_id.to_le_bytes());
            self.append_checkpoint_raw_record(driver, WAL_REC_DIRTY_WFT_WAKEUP, 0, 0, &wbuf)?;
        }
        Ok(())
    }

    /// Emit a multi-branch Copy-on-Write DAG tree topologically once (`O(shared_steps + delta_steps)`
    /// with `0` heap allocations), preserving shared `DagChunkNode` ancestors across rollover via
    /// `WAL_REC_FORK_COMMITTED` + per-branch delta steps + `WAL_REC_BRANCH_PRUNED` for pruned carriers!
    #[allow(clippy::too_many_arguments)]
    fn emit_cow_tree_checkpoint<D: IoDriver>(
        &mut self,
        driver: &mut D,
        member_start: usize,
        member_end: usize,
        include_terminals: bool,
        record_cas_pins: bool,
        emit_repl: bool,
        repl_id: u8,
        repl_term: u64,
    ) -> io::Result<()> {
        if member_start >= member_end {
            return Ok(());
        }
        let root_chunk_idx = self.ckpt_forked_members[member_start].root_chunk_idx;
        let Some(root_node) = self.dag.get_chunk(root_chunk_idx).copied() else {
            return Ok(());
        };
        let ns_id = self.ckpt_forked_members[member_start].ns_id;
        let wf_type_hash = self.ckpt_forked_members[member_start].workflow_type_hash;
        let root_exec_id = root_node.root_exec_id;

        self.ckpt_tree_edges.clear();
        self.ckpt_tree_stack.clear();
        self.ckpt_touched_chunks.clear();

        let mark_visited = |words: &mut [u64], touched: &mut Vec<u32>, idx: u32| -> bool {
            let w_idx = (idx >> 6) as usize;
            if w_idx >= words.len() {
                return false;
            }
            let mask = 1u64 << (idx & 63);
            if (words[w_idx] & mask) != 0 {
                false
            } else {
                words[w_idx] |= mask;
                touched.push(idx);
                true
            }
        };

        let max_depth = self.dag.chunks_capacity();
        let mut selected_any = false;
        for m_idx in member_start..member_end {
            let m = self.ckpt_forked_members[m_idx];
            if m.is_terminal && !include_terminals {
                continue;
            }
            selected_any = true;
            let mut cur = m.head_chunk_idx;
            let mut guard = 0u32;
            while cur != INVALID_SLAB_IDX && guard <= max_depth {
                let newly_visited =
                    mark_visited(&mut self.ckpt_visited_words, &mut self.ckpt_touched_chunks, cur);
                if !newly_visited {
                    break;
                }
                let Some(c_node) = self.dag.get_chunk(cur).copied() else {
                    break;
                };
                if c_node.parent_slab_idx != INVALID_SLAB_IDX {
                    self.ckpt_tree_edges
                        .push((c_node.parent_slab_idx, c_node.branch_id, cur));
                }
                cur = c_node.parent_slab_idx;
                guard += 1;
            }
        }
        // Reset visited bits for all touched chunks before returning or traversing.
        for &c_idx in &self.ckpt_touched_chunks {
            let w_idx = (c_idx >> 6) as usize;
            if w_idx < self.ckpt_visited_words.len() {
                self.ckpt_visited_words[w_idx] &= !(1u64 << (c_idx & 63));
            }
        }
        if !selected_any {
            return Ok(());
        }

        // Check whether any non-continuation `child_bid` is reused across multiple fork edges in this tree.
        // (`sort_unstable` uses pattern-defeating quicksort + heapsort: `0` heap allocations!)
        self.ckpt_tree_edges.sort_unstable_by_key(|e| e.1);
        let mut has_reused_bid = false;
        let mut prev_fork_bid: Option<u32> = None;
        for &(p_idx, c_bid, _) in &self.ckpt_tree_edges {
            let p_bid = self.dag.get_chunk(p_idx).map_or(u32::MAX, |n| n.branch_id);
            if c_bid != p_bid {
                if c_bid == root_node.branch_id || prev_fork_bid == Some(c_bid) {
                    has_reused_bid = true;
                    break;
                }
                prev_fork_bid = Some(c_bid);
            }
        }
        self.ckpt_tree_edges
            .sort_unstable_by_key(|&(p_idx, c_bid, c_idx)| (p_idx, c_bid, c_idx));

        self.ckpt_tree_stack.push(CkptTreeOp::EnterChunk {
            chunk_idx: root_chunk_idx,
        });

        while let Some(op) = self.ckpt_tree_stack.pop() {
            match op {
                CkptTreeOp::ForkAndEnterChild {
                    parent_bid,
                    child_chunk,
                    child_bid,
                } => {
                    if child_bid > 0 && child_bid < u32::MAX {
                        let mut fbuf = [0u8; 32];
                        fbuf[0..4].copy_from_slice(&ns_id.to_le_bytes());
                        fbuf[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
                        fbuf[20..24].copy_from_slice(&parent_bid.to_le_bytes());
                        fbuf[24..28].copy_from_slice(&child_bid.to_le_bytes());
                        fbuf[28..32].copy_from_slice(&1u32.to_le_bytes());
                        self.append_checkpoint_raw_record(
                            driver,
                            WAL_REC_FORK_COMMITTED,
                            0,
                            0,
                            &fbuf,
                        )?;
                    }
                    self.ckpt_tree_stack.push(CkptTreeOp::EnterChunk {
                        chunk_idx: child_chunk,
                    });
                }
                CkptTreeOp::PruneCarrier { branch_id } => {
                    let mut pbuf = [0u8; 24];
                    pbuf[0..4].copy_from_slice(&ns_id.to_le_bytes());
                    pbuf[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
                    pbuf[20..24].copy_from_slice(&branch_id.to_le_bytes());
                    self.append_checkpoint_raw_record(driver, WAL_REC_BRANCH_PRUNED, 0, 0, &pbuf)?;
                }
                CkptTreeOp::EnterChunk { chunk_idx } => {
                    let Some(c_node) = self.dag.get_chunk(chunk_idx).copied() else {
                        continue;
                    };
                    let u_bid = c_node.branch_id;

                    // Locate surviving member owning `chunk_idx` as its leaf `head_chunk_idx` (if any).
                    let mut owner_member: Option<CkptForkMember> = None;
                    for m_idx in member_start..member_end {
                        let m = self.ckpt_forked_members[m_idx];
                        if m.is_terminal && !include_terminals {
                            continue;
                        }
                        if m.head_chunk_idx == chunk_idx {
                            owner_member = Some(m);
                            break;
                        }
                    }

                    let carrier_slot = owner_member
                        .and_then(|m| {
                            (m.hot_slot_idx != INVALID_SLAB_IDX)
                                .then(|| self.executions.get(m.hot_slot_idx).cloned())
                                .flatten()
                        })
                        .unwrap_or_else(|| {
                            ExecutionSlot::new_ready(
                                ExecutionKey {
                                    namespace_id: ns_id,
                                    root_exec_id,
                                    branch_id: u_bid,
                                },
                                wf_type_hash,
                                chunk_idx,
                                0,
                                0,
                                0,
                            )
                        });

                    let mut step_err: Option<io::Error> = None;
                    {
                        let wal = &mut self.wal;
                        let pool = &mut self.pool;
                        let cas = &self.cas;
                        let quorum = &mut self.quorum;
                        let pre_repl = &mut self.pending_pre_repl;
                        let wal_cas_pins = &mut self.wal_cas_pins;
                        let act_deadlines = &self.act_deadlines;
                        self.dag.visit_chunk_steps(chunk_idx, |step| {
                            if step_err.is_some() {
                                return;
                            }
                            if let Err(e) = Self::emit_checkpoint_step(
                                wal,
                                pool,
                                cas,
                                quorum,
                                pre_repl,
                                wal_cas_pins,
                                record_cas_pins,
                                emit_repl,
                                repl_id,
                                repl_term,
                                driver,
                                act_deadlines,
                                &carrier_slot,
                                step,
                            ) {
                                step_err = Some(e);
                            }
                        });
                    }
                    if let Some(e) = step_err {
                        return Err(e);
                    }

                    if let Some(m) = owner_member {
                        if !m.is_terminal && m.hot_slot_idx != INVALID_SLAB_IDX {
                            self.emit_hot_slot_activity_retries(driver, &carrier_slot)?;
                        }
                    }

                    let edge_lo = self
                        .ckpt_tree_edges
                        .partition_point(|&(p, _, _)| p < chunk_idx);
                    let edge_hi = self
                        .ckpt_tree_edges
                        .partition_point(|&(p, _, _)| p <= chunk_idx);

                    let mut cont_chunk: Option<u32> = None;
                    for e_idx in edge_lo..edge_hi {
                        let (_, c_bid, c_chunk) = self.ckpt_tree_edges[e_idx];
                        if c_bid == u_bid {
                            cont_chunk = Some(c_chunk);
                            break;
                        }
                    }

                    if !has_reused_bid {
                        // Coalesce contiguous `child_bid` runs (`<= 128`) into single `WAL_REC_FORK_COMMITTED` frames.
                        let mut e_idx = edge_lo;
                        while e_idx < edge_hi {
                            let (_, first_bid, _) = self.ckpt_tree_edges[e_idx];
                            if first_bid == u_bid || first_bid == 0 || first_bid == u32::MAX {
                                e_idx += 1;
                                continue;
                            }
                            let mut run_len = 1u32;
                            while (e_idx + (run_len as usize)) < edge_hi && run_len < 128 {
                                let (_, next_bid, _) =
                                    self.ckpt_tree_edges[e_idx + (run_len as usize)];
                                if next_bid != u_bid
                                    && next_bid < u32::MAX
                                    && next_bid == first_bid + run_len
                                {
                                    run_len += 1;
                                } else {
                                    break;
                                }
                            }
                            let mut fbuf = [0u8; 32];
                            fbuf[0..4].copy_from_slice(&ns_id.to_le_bytes());
                            fbuf[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
                            fbuf[20..24].copy_from_slice(&u_bid.to_le_bytes());
                            fbuf[24..28].copy_from_slice(&first_bid.to_le_bytes());
                            fbuf[28..32].copy_from_slice(&run_len.to_le_bytes());
                            self.append_checkpoint_raw_record(
                                driver,
                                WAL_REC_FORK_COMMITTED,
                                0,
                                0,
                                &fbuf,
                            )?;
                            e_idx += run_len as usize;
                        }

                        if cont_chunk.is_none() && owner_member.is_none() {
                            let mut pbuf = [0u8; 24];
                            pbuf[0..4].copy_from_slice(&ns_id.to_le_bytes());
                            pbuf[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
                            pbuf[20..24].copy_from_slice(&u_bid.to_le_bytes());
                            self.append_checkpoint_raw_record(
                                driver,
                                WAL_REC_BRANCH_PRUNED,
                                0,
                                0,
                                &pbuf,
                            )?;
                        }

                        if let Some(cc) = cont_chunk {
                            self.ckpt_tree_stack
                                .push(CkptTreeOp::EnterChunk { chunk_idx: cc });
                        }
                        for rev_idx in (edge_lo..edge_hi).rev() {
                            let (_, c_bid, c_chunk) = self.ckpt_tree_edges[rev_idx];
                            if c_bid != u_bid && c_bid > 0 && c_bid < u32::MAX {
                                self.ckpt_tree_stack.push(CkptTreeOp::EnterChunk {
                                    chunk_idx: c_chunk,
                                });
                            }
                        }
                    } else {
                        if let Some(cc) = cont_chunk {
                            self.ckpt_tree_stack
                                .push(CkptTreeOp::EnterChunk { chunk_idx: cc });
                        } else if owner_member.is_none() {
                            self.ckpt_tree_stack
                                .push(CkptTreeOp::PruneCarrier { branch_id: u_bid });
                        }
                        for rev_idx in (edge_lo..edge_hi).rev() {
                            let (_, c_bid, c_chunk) = self.ckpt_tree_edges[rev_idx];
                            if c_bid != u_bid && c_bid > 0 && c_bid < u32::MAX {
                                self.ckpt_tree_stack.push(CkptTreeOp::ForkAndEnterChild {
                                    parent_bid: u_bid,
                                    child_chunk: c_chunk,
                                    child_bid: c_bid,
                                });
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Zero-allocation two-pass rollover checkpoint: compacts all active/queued/sleeping workflows
    /// (Pass 1) and completed/failed/canceled/terminated workflows (Pass 2, up to 75% of the segment)
    /// into the shadow segment file BEFORE `publish_shadow_superblock` flips the active segment!
    fn write_rollover_checkpoint<D: IoDriver>(&mut self, driver: &mut D) -> io::Result<()> {
        self.evict_reclaimed_cas_terminals();
        let max_checkpoint_sectors = (self.wal.max_sectors_per_segment() * 3) / 4;
        let emit_repl = self.cfg.cluster_size > 1 && self.quorum.role() == ReplicaRole::Leader;
        let record_cas_pins = self.cfg.cluster_size > 1;
        let repl_id = self.cfg.replica_id;
        let repl_term = self.quorum.term();

        self.ckpt_forked_members.clear();

        // Pass 00: Emit unified `WAL_REC_APP_META` checkpoint frames (zero allocations when unused).
        if self.app_meta_checkpoint_cb.is_some()
            || !self.app_meta_checkpoint_frames.is_empty()
            || !self.app_meta_history.is_empty()
        {
            let frames: Vec<Vec<u8>> = if let Some(ref mut cb) = self.app_meta_checkpoint_cb {
                cb()
            } else if !self.app_meta_checkpoint_frames.is_empty() {
                self.app_meta_checkpoint_frames.clone()
            } else {
                self.app_meta_history.iter().map(|(_, b)| b.clone()).collect()
            };
            self.app_meta_cas_pins.clear();
            self.app_meta_history.clear();
            for frame_bytes in frames {
                let rec_lsn = if frame_bytes.len() <= APP_META_INLINE_MAX_BYTES {
                    self.append_checkpoint_raw_record(
                        driver,
                        WAL_REC_APP_META,
                        0,
                        0,
                        &frame_bytes,
                    )?;
                    self.wal.next_lsn()
                } else {
                    self.drain_wal_in_flight(driver)?;
                    let max_lsn = self.max_evictable_lsn();
                    let base_lsn = self.sb.data().base_lsn;
                    let min_peer_next_lsn = if self.cfg.cluster_size > 1
                        && self.quorum.role() == ReplicaRole::Leader
                    {
                        Some(
                            self.min_peer_durable_lsn()
                                .map_or(0, |d| d.saturating_add(1))
                                .max(base_lsn),
                        )
                    } else {
                        None
                    };
                    let uncommitted_floor_lsn = if self.cfg.cluster_size > 1
                        && self.quorum.role() == ReplicaRole::Leader
                    {
                        Some(
                            self.quorum
                                .committed_lsn()
                                .map_or(0, |c| c.saturating_add(1))
                                .max(base_lsn),
                        )
                    } else {
                        None
                    };
                    let executions = &mut self.executions;
                    let exec_index = &mut self.exec_index;
                    let dag = &mut self.dag;
                    let term_lru = &mut self.term_lru;
                    let app_meta_cas_pins = &self.app_meta_cas_pins;
                    let external_cas_pins = &mut self.external_cas_pins;
                    let wal_cas_pins = &self.wal_cas_pins;
                    let pending_cas_repl = &self.pending_cas_repl;
                    let mut unpinned_archived = false;
                    let (ticket, newly_written) = self.cas.put_blob_tracked_with_gc(
                        driver,
                        &mut self.pool,
                        &frame_bytes,
                        |bitmap, max_sectors, gc_pass| {
                            for amt in app_meta_cas_pins {
                                let secs = (amt.byte_len as u64).div_ceil(4096).max(1);
                                Blake3CasArena::mark_sector_range_in_bitmap(
                                    bitmap,
                                    amt.start_sector as u64,
                                    secs,
                                    max_sectors,
                                );
                            }
                            if gc_pass <= 1 {
                                for &(_, ext_t) in external_cas_pins.iter() {
                                    let secs = (ext_t.byte_len as u64).div_ceil(4096).max(1);
                                    Blake3CasArena::mark_sector_range_in_bitmap(
                                        bitmap,
                                        ext_t.start_sector as u64,
                                        secs,
                                        max_sectors,
                                    );
                                }
                            } else {
                                external_cas_pins.clear();
                            }
                            if gc_pass == 1 || gc_pass == 2 {
                                while term_lru.count > 0 {
                                    if !term_lru.evict_one_cas_holder_ready(
                                        executions, exec_index, dag, max_lsn,
                                    ) {
                                        break;
                                    }
                                }
                                term_lru.for_each_archived_cas_ticket(|t| {
                                    let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                    Blake3CasArena::mark_sector_range_in_bitmap(
                                        bitmap,
                                        t.start_sector as u64,
                                        secs,
                                        max_sectors,
                                    );
                                });
                            } else if gc_pass >= 3 {
                                unpinned_archived = true;
                                while term_lru.count > 0 {
                                    if !term_lru.evict_one_cas_holder_ready(
                                        executions, exec_index, dag, max_lsn,
                                    ) {
                                        break;
                                    }
                                }
                            } else {
                                term_lru.for_each_archived_cas_ticket(|t| {
                                    let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                    Blake3CasArena::mark_sector_range_in_bitmap(
                                        bitmap,
                                        t.start_sector as u64,
                                        secs,
                                        max_sectors,
                                    );
                                });
                            }
                            let wal_pin_floor = if gc_pass <= 1 {
                                min_peer_next_lsn
                            } else {
                                uncommitted_floor_lsn
                            };
                            if let Some(floor_lsn) = wal_pin_floor {
                                for &(p_lsn, t) in wal_cas_pins {
                                    if p_lsn >= floor_lsn {
                                        let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                        Blake3CasArena::mark_sector_range_in_bitmap(
                                            bitmap,
                                            t.start_sector as u64,
                                            secs,
                                            max_sectors,
                                        );
                                    }
                                }
                            }
                            dag.for_each_live_cas_ticket(|t| {
                                let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                Blake3CasArena::mark_sector_range_in_bitmap(
                                    bitmap,
                                    t.start_sector as u64,
                                    secs,
                                    max_sectors,
                                );
                            });
                            for (t, _) in pending_cas_repl {
                                let secs = (t.byte_len as u64).div_ceil(4096).max(1);
                                Blake3CasArena::mark_sector_range_in_bitmap(
                                    bitmap,
                                    t.start_sector as u64,
                                    secs,
                                    max_sectors,
                                );
                            }
                        },
                    )?;
                    if unpinned_archived {
                        self.term_lru.invalidate_reclaimed_cas(&self.cas);
                    }
                    if !self.app_meta_cas_pins.contains(&ticket) {
                        self.app_meta_cas_pins.push(ticket);
                    }
                    if emit_repl && (newly_written || !self.pending_cas_repl.iter().any(|(t, _)| *t == ticket)) {
                        self.pending_cas_repl.push((ticket, frame_bytes.clone()));
                    }
                    let tbytes = ticket.to_bytes();
                    self.append_checkpoint_raw_record(
                        driver,
                        WAL_REC_APP_META,
                        REC_FLAG_HAS_CAS_TICKET,
                        0,
                        &tbytes,
                    )?;
                    let lsn_here = self.wal.next_lsn();
                    if record_cas_pins {
                        while self.wal_cas_pins.len() >= MAX_WAL_CAS_PINS {
                            let _ = self.wal_cas_pins.pop_front();
                        }
                        self.wal_cas_pins.push_back((lsn_here, ticket));
                    }
                    lsn_here
                };
                self.app_meta_history.push((rec_lsn, frame_bytes));
            }
        }

        // Pass 0A: Emit un-forked active hot workflows directly, and collect any CoW-forked members.
        for slot_idx in 0..self.cfg.max_hot_executions {
            let Some(slot) = self.executions.get(slot_idx).cloned() else {
                continue;
            };
            if slot.status == ExecutionStatus::Pruned {
                continue;
            }
            let Some(hc) = self.dag.get_chunk(slot.dag_head_chunk_idx).copied() else {
                continue;
            };
            let is_forked = hc.parent_slab_idx != INVALID_SLAB_IDX || hc.ref_count > 1;
            if is_forked {
                let root_chunk_idx = self.find_root_chunk_idx(slot.dag_head_chunk_idx);
                if root_chunk_idx != INVALID_SLAB_IDX {
                    self.ckpt_forked_members.push(CkptForkMember {
                        root_chunk_idx,
                        head_chunk_idx: slot.dag_head_chunk_idx,
                        branch_id: slot.key.branch_id,
                        ns_id: slot.key.namespace_id,
                        workflow_type_hash: slot.workflow_type_hash,
                        hot_slot_idx: slot_idx,
                        is_terminal: slot.status.is_terminal(),
                    });
                }
                continue;
            }
            if slot.status.is_terminal() {
                continue;
            }

            let mut ckpt_err: Option<io::Error> = None;
            {
                let wal = &mut self.wal;
                let pool = &mut self.pool;
                let cas = &self.cas;
                let quorum = &mut self.quorum;
                let pre_repl = &mut self.pending_pre_repl;
                let wal_cas_pins = &mut self.wal_cas_pins;
                let act_deadlines = &self.act_deadlines;
                self.dag
                    .visit_lineage_steps(slot.dag_head_chunk_idx, |_chunk, step| {
                        if ckpt_err.is_some() {
                            return;
                        }
                        if let Err(e) = Self::emit_checkpoint_step(
                            wal,
                            pool,
                            cas,
                            quorum,
                            pre_repl,
                            wal_cas_pins,
                            record_cas_pins,
                            emit_repl,
                            repl_id,
                            repl_term,
                            driver,
                            act_deadlines,
                            &slot,
                            step,
                        ) {
                            ckpt_err = Some(e);
                        }
                    });
            }
            if let Some(e) = ckpt_err {
                return Err(e);
            }
            self.emit_hot_slot_activity_retries(driver, &slot)?;
        }

        // Pass 0B: Emit un-forked `.flux.cold` sleeping workflows, draining any in-flight WAL
        // sector write BEFORE every `cold.peek_sector` as defense-in-depth alongside CQE stashing!
        if self.cold.sleeping_count() > 0 {
            self.drain_wal_in_flight(driver)?;
            self.cold
                .collect_sector_offsets(&mut self.cold_secs_scratch);
            let mut cbuf = [0u8; COLD_SNAP_BUF_LEN];
            for c_idx in 0..self.cold_secs_scratch.len() {
                self.drain_wal_in_flight(driver)?;
                let sec = self.cold_secs_scratch[c_idx];
                let (ckey, clen) = match self.cold.peek_sector(driver, &mut self.pool, sec, &mut cbuf) {
                    Ok(v) => v,
                    Err(e) if e.kind() == io::ErrorKind::InvalidData => continue,
                    Err(e) => return Err(e),
                };
                if clen < 25 {
                    continue;
                }
                let slot = Self::decode_cold_slot(ckey, &cbuf[..clen], 0);
                let Some(hc) = self.dag.get_chunk(slot.dag_head_chunk_idx).copied() else {
                    continue;
                };
                if hc.parent_slab_idx != INVALID_SLAB_IDX || hc.ref_count > 1 {
                    let root_chunk_idx = self.find_root_chunk_idx(slot.dag_head_chunk_idx);
                    if root_chunk_idx != INVALID_SLAB_IDX {
                        self.ckpt_forked_members.push(CkptForkMember {
                            root_chunk_idx,
                            head_chunk_idx: slot.dag_head_chunk_idx,
                            branch_id: ckey.branch_id,
                            ns_id: ckey.namespace_id,
                            workflow_type_hash: slot.workflow_type_hash,
                            hot_slot_idx: INVALID_SLAB_IDX,
                            is_terminal: slot.status.is_terminal(),
                        });
                    }
                    continue;
                }

                let mut ckpt_err: Option<io::Error> = None;
                {
                    let wal = &mut self.wal;
                    let pool = &mut self.pool;
                    let cas = &self.cas;
                    let quorum = &mut self.quorum;
                    let pre_repl = &mut self.pending_pre_repl;
                    let wal_cas_pins = &mut self.wal_cas_pins;
                    let act_deadlines = &self.act_deadlines;
                    self.dag
                        .visit_lineage_steps(slot.dag_head_chunk_idx, |_chunk, step| {
                            if ckpt_err.is_some() {
                                return;
                            }
                            if let Err(e) = Self::emit_checkpoint_step(
                                wal,
                                pool,
                                cas,
                                quorum,
                                pre_repl,
                                wal_cas_pins,
                                record_cas_pins,
                                emit_repl,
                                repl_id,
                                repl_term,
                                driver,
                                act_deadlines,
                                &slot,
                                step,
                            ) {
                                ckpt_err = Some(e);
                            }
                        });
                }
                if let Some(e) = ckpt_err {
                    return Err(e);
                }
            }
        }

        // Group CoW-forked members by `root_chunk_idx` (`0` heap allocations).
        self.ckpt_forked_members
            .sort_unstable_by_key(|m| (m.root_chunk_idx, m.branch_id));

        // Pass 0C: Emit all CoW trees that contain at least one active (non-terminal) member.
        let total_forked = self.ckpt_forked_members.len();
        let mut g_start = 0usize;
        while g_start < total_forked {
            let root_idx = self.ckpt_forked_members[g_start].root_chunk_idx;
            let mut g_end = g_start + 1;
            let mut has_active = !self.ckpt_forked_members[g_start].is_terminal;
            while g_end < total_forked && self.ckpt_forked_members[g_end].root_chunk_idx == root_idx
            {
                if !self.ckpt_forked_members[g_end].is_terminal {
                    has_active = true;
                }
                g_end += 1;
            }
            if has_active {
                let include_terms = self.wal.next_sector_idx() < max_checkpoint_sectors;
                self.emit_cow_tree_checkpoint(
                    driver,
                    g_start,
                    g_end,
                    include_terms,
                    record_cas_pins,
                    emit_repl,
                    repl_id,
                    repl_term,
                )?;
            }
            g_start = g_end;
        }

        self.ckpt_skipped_term_slots.clear();
        // Pass 1A: Emit un-forked terminal hot workflows up to `max_checkpoint_sectors`, recording
        // any skipped terminal slots so Pass 1C emits `WAL_REC_ARCHIVED_TERMINAL` summaries for them!
        for slot_idx in 0..self.cfg.max_hot_executions {
            let Some(slot) = self.executions.get(slot_idx).cloned() else {
                continue;
            };
            if slot.status == ExecutionStatus::Pruned || !slot.status.is_terminal() {
                continue;
            };
            let Some(hc) = self.dag.get_chunk(slot.dag_head_chunk_idx).copied() else {
                continue;
            };
            if hc.parent_slab_idx != INVALID_SLAB_IDX || hc.ref_count > 1 {
                continue;
            }
            if self.wal.next_sector_idx() >= max_checkpoint_sectors {
                self.ckpt_skipped_term_slots.push(slot_idx);
                continue;
            }

            let mut ckpt_err: Option<io::Error> = None;
            {
                let wal = &mut self.wal;
                let pool = &mut self.pool;
                let cas = &self.cas;
                let quorum = &mut self.quorum;
                let pre_repl = &mut self.pending_pre_repl;
                let wal_cas_pins = &mut self.wal_cas_pins;
                let act_deadlines = &self.act_deadlines;
                self.dag
                    .visit_lineage_steps(slot.dag_head_chunk_idx, |_chunk, step| {
                        if ckpt_err.is_some() {
                            return;
                        }
                        if let Err(e) = Self::emit_checkpoint_step(
                            wal,
                            pool,
                            cas,
                            quorum,
                            pre_repl,
                            wal_cas_pins,
                            record_cas_pins,
                            emit_repl,
                            repl_id,
                            repl_term,
                            driver,
                            act_deadlines,
                            &slot,
                            step,
                        ) {
                            ckpt_err = Some(e);
                        }
                    });
            }
            if let Some(e) = ckpt_err {
                return Err(e);
            }
        }

        // Pass 1B: Emit purely-terminal CoW trees while below `max_checkpoint_sectors`.
        let mut t_start = 0usize;
        while t_start < total_forked {
            let root_idx = self.ckpt_forked_members[t_start].root_chunk_idx;
            let mut t_end = t_start + 1;
            let mut has_active = !self.ckpt_forked_members[t_start].is_terminal;
            while t_end < total_forked && self.ckpt_forked_members[t_end].root_chunk_idx == root_idx
            {
                if !self.ckpt_forked_members[t_end].is_terminal {
                    has_active = true;
                }
                t_end += 1;
            }
            if !has_active {
                if self.wal.next_sector_idx() >= max_checkpoint_sectors {
                    for m in &self.ckpt_forked_members[t_start..t_end] {
                        if m.hot_slot_idx != INVALID_SLAB_IDX {
                            self.ckpt_skipped_term_slots.push(m.hot_slot_idx);
                        }
                    }
                } else {
                    self.emit_cow_tree_checkpoint(
                        driver,
                        t_start,
                        t_end,
                        true,
                        record_cas_pins,
                        emit_repl,
                        repl_id,
                        repl_term,
                    )?;
                }
            }
            t_start = t_end;
        }

        // Pass 1C: Emit `ArchivedTerminalSummary` records for both Pass 1A/1B-skipped hot terminal
        // workflows AND existing `term_lru.archived` entries (`0` heap allocations!) up to
        // `max_summary_sectors` (leaving healthy segment headroom!) so closed workflows survive WAL rollover!
        let total_seg_sectors = self.wal.max_sectors_per_segment();
        let min_headroom = (total_seg_sectors / 4).clamp(2, 256);
        let max_summary_sectors = total_seg_sectors
            .saturating_sub(min_headroom)
            .max(max_checkpoint_sectors);
        for s_i in 0..self.ckpt_skipped_term_slots.len() {
            if self.wal.next_sector_idx() >= max_summary_sectors {
                break;
            }
            let slot_idx = self.ckpt_skipped_term_slots[s_i];
            let Some(slot) = self.executions.get(slot_idx).cloned() else {
                continue;
            };
            if slot.status == ExecutionStatus::Pruned || !slot.status.is_terminal() {
                continue;
            }
            let arch = ArchivedTerminalSummary::from_slot(&slot, &self.dag);
            self.emit_archived_checkpoint_summary(driver, &arch, record_cas_pins)?;
        }
        if self.term_lru.archived.cap > 0
            && self.term_lru.archived.occupied > 0
            && self.wal.next_sector_idx() < max_summary_sectors
        {
            let rem_sectors = max_summary_sectors.saturating_sub(self.wal.next_sector_idx());
            let conservative_fit = (rem_sectors as usize).saturating_mul(11);
            let min_lsn = self.term_lru.archived.min_closed_lsn;
            let max_lsn = self.term_lru.archived.max_closed_lsn;
            let span = max_lsn.saturating_sub(min_lsn);
            if self.term_lru.archived.occupied <= conservative_fit || span == 0 {
                let cap = self.term_lru.archived.cap;
                for a_idx in 0..cap {
                    if self.wal.next_sector_idx() >= max_summary_sectors {
                        break;
                    }
                    let arch = self.term_lru.archived.as_slice()[a_idx];
                    if !arch.is_occupied() {
                        continue;
                    }
                    self.emit_archived_checkpoint_summary(driver, &arch, record_cas_pins)?;
                }
            } else {
                // Prioritize the most recent `closed_lsn` entries via a zero-alloc 64-bin stack histogram!
                let bin_of = |lsn: u64| -> usize {
                    (((lsn.saturating_sub(min_lsn) as u128) * 63) / (span as u128)).min(63)
                        as usize
                };
                let mut hist = [0usize; 64];
                for entry in self.term_lru.archived.as_slice() {
                    if entry.is_occupied() {
                        hist[bin_of(entry.closed_lsn)] += 1;
                    }
                }
                let max_fit = (rem_sectors as usize).saturating_mul(48);
                let mut acc = 0usize;
                let mut high_bin = 0usize;
                let mut found_high = false;
                let mut low_bin = 0usize;
                for b in (0..64usize).rev() {
                    acc += hist[b];
                    if !found_high && acc >= conservative_fit {
                        high_bin = b;
                        found_high = true;
                    }
                    if acc >= max_fit {
                        low_bin = b;
                        break;
                    }
                }
                let cap = self.term_lru.archived.cap;
                // Tier 1: newest bins strictly above `high_bin` (guaranteed to fit).
                if high_bin < 63 {
                    for a_idx in 0..cap {
                        if self.wal.next_sector_idx() >= max_summary_sectors {
                            break;
                        }
                        let arch = self.term_lru.archived.as_slice()[a_idx];
                        if arch.is_occupied() && bin_of(arch.closed_lsn) > high_bin {
                            self.emit_archived_checkpoint_summary(driver, &arch, record_cas_pins)?;
                        }
                    }
                }
                // Tier 2: `high_bin` down to `low_bin` in coarse bands while sectors remain.
                let mut band_hi = high_bin;
                loop {
                    if self.wal.next_sector_idx() >= max_summary_sectors {
                        break;
                    }
                    let band_lo = band_hi.saturating_sub(3).max(low_bin);
                    for a_idx in 0..cap {
                        if self.wal.next_sector_idx() >= max_summary_sectors {
                            break;
                        }
                        let arch = self.term_lru.archived.as_slice()[a_idx];
                        if arch.is_occupied() {
                            let b = bin_of(arch.closed_lsn);
                            if b >= band_lo && b <= band_hi {
                                self.emit_archived_checkpoint_summary(
                                    driver,
                                    &arch,
                                    record_cas_pins,
                                )?;
                            }
                        }
                    }
                    if band_lo == low_bin {
                        break;
                    }
                    band_hi = band_lo - 1;
                }
            }
        }

        if self.wal.has_staged_records() {
            self.seal_and_queue_pre_repl(driver)?;
        }
        self.drive_io_until_staging_free(driver)?;
        Ok(())
    }

    fn emit_archived_checkpoint_summary<D: IoDriver>(
        &mut self,
        driver: &mut D,
        arch: &ArchivedTerminalSummary,
        record_cas_pins: bool,
    ) -> io::Result<()> {
        let live_cas = if arch.is_cas_ticket {
            CasTicket::from_bytes(arch.payload_slice()).filter(|t| self.cas.contains_ticket(t))
        } else {
            None
        };
        let (body_slice, has_cas, evicted_flag): (&[u8], bool, u8) = if arch.is_cas_ticket {
            if live_cas.is_some() {
                (arch.payload_slice(), true, u8::from(arch.payload_evicted))
            } else {
                (&[], false, 1u8)
            }
        } else {
            (arch.payload_slice(), false, u8::from(arch.payload_evicted))
        };
        let body_len = body_slice.len().min(256);
        let mut abuf = [0u8; 81 + 256 + 4];
        abuf[0..4].copy_from_slice(&arch.key.namespace_id.to_le_bytes());
        abuf[4..20].copy_from_slice(&arch.key.root_exec_id.to_le_bytes());
        abuf[20..24].copy_from_slice(&arch.key.branch_id.to_le_bytes());
        abuf[24..32].copy_from_slice(&arch.workflow_type_hash.to_le_bytes());
        abuf[32..40].copy_from_slice(&arch.created_lsn.to_le_bytes());
        abuf[40..48].copy_from_slice(&arch.closed_lsn.to_le_bytes());
        abuf[48..56].copy_from_slice(&arch.started_at_ms.to_le_bytes());
        abuf[56..64].copy_from_slice(&arch.closed_at_ms.to_le_bytes());
        abuf[64..68].copy_from_slice(&arch.last_step_seq.to_le_bytes());
        abuf[68] = arch.status_raw;
        abuf[69] = evicted_flag;
        abuf[70] = 1; // v1 trailer: trailing 4-byte `billable_step_count` after body
        abuf[71..79].copy_from_slice(&arch.wft_started_ms.to_le_bytes());
        abuf[79..81].copy_from_slice(&(body_len as u16).to_le_bytes());
        abuf[81..81 + body_len].copy_from_slice(&body_slice[..body_len]);
        abuf[81 + body_len..85 + body_len]
            .copy_from_slice(&arch.billable_step_count.to_le_bytes());
        let aflags = if has_cas { REC_FLAG_HAS_CAS_TICKET } else { 0 };
        let pin_lsn = self.wal.next_lsn();
        self.append_checkpoint_raw_record(
            driver,
            WAL_REC_ARCHIVED_TERMINAL,
            aflags,
            0,
            &abuf[..85 + body_len],
        )?;
        if record_cas_pins {
            if let Some(t) = live_cas {
                while self.wal_cas_pins.len() >= MAX_WAL_CAS_PINS {
                    let _ = self.wal_cas_pins.pop_front();
                }
                self.wal_cas_pins.push_back((pin_lsn, t));
            }
        }
        Ok(())
    }

    /// Encode `step` as the WAL record that recreates it under `slot.key` on replay. Shared by the
    /// rollover checkpoint and by `clone_execution_prefix`, so both write a step the same way.
    fn encode_step_record(
        cas: &Blake3CasArena,
        act_deadlines: &FixedSlab<ActivityDeadlineSlot>,
        slot: &ExecutionSlot,
        step: &HotStepEntry,
    ) -> EncodedStepRecord {
        let key = slot.key;
        let raw_body = step.payload_slice();
        let cas_live_ticket = if step.is_cas_ticket {
            CasTicket::from_bytes(raw_body).filter(|t| cas.contains_ticket(t))
        } else {
            None
        };
        let (body, is_live_cas): (&[u8], bool) = if step.is_cas_ticket {
            if cas_live_ticket.is_some() {
                (raw_body, true)
            } else {
                (&[], false)
            }
        } else {
            (raw_body, false)
        };
        let body_len = body.len();
        let mut flags = if is_live_cas {
            REC_FLAG_HAS_CAS_TICKET
        } else {
            0
        };
        if (step.aux_attempt_or_ms & STEP_AUX_SAME_TURN_CONT) != 0 {
            flags |= REC_FLAG_SAME_TURN_CONT;
        }
        if step.timestamp_ms > 0 {
            flags |= REC_FLAG_HAS_EPOCH_TS;
        }
        let wft_delta_flags = encode_wft_delta_flags(step.timestamp_ms, step.wft_started_ms);

        let mut buf = [0u8; 48 + 256];
        let (rec_kind, total_len) = match step.kind {
            FusedStepKind::WorkflowStarted if key.branch_id == 0 => {
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..28].copy_from_slice(&slot.workflow_type_hash.to_le_bytes());
                buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[32..32 + body_len].copy_from_slice(body);
                (WAL_REC_WORKFLOW_STARTED, 32 + body_len)
            }
            FusedStepKind::WorkflowStarted => {
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..32].copy_from_slice(&slot.workflow_type_hash.to_le_bytes());
                buf[32..36].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[36..36 + body_len].copy_from_slice(body);
                (WAL_REC_BRANCH_CHECKPOINT, 36 + body_len)
            }
            FusedStepKind::ActivityScheduled => {
                flags |= wft_delta_flags;
                let type_hash = if step.activity_type_hash != 0 {
                    step.activity_type_hash
                } else {
                    let c = slot.extra_act_count as usize;
                    (0..c)
                        .find(|&i| slot.extra_act_ids[i] == step.activity_or_timer_id)
                        .and_then(|i| {
                            let dl = slot.extra_act_dl_idx[i];
                            if dl != NO_DL_SLOT {
                                act_deadlines.get(dl as u32).map(|d| d.type_hash)
                            } else {
                                None
                            }
                        })
                        .unwrap_or(slot.pending_activity_type_hash)
                };
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                buf[28..32].copy_from_slice(&type_hash.to_le_bytes());
                buf[32..36].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[36..36 + body_len].copy_from_slice(body);
                (WAL_REC_TURN_SCHEDULE_ACTIVITY, 36 + body_len)
            }
            FusedStepKind::ActivityCompleted
            | FusedStepKind::ActivityFailed
            | FusedStepKind::ActivityTimedOut
            | FusedStepKind::ActivityCanceled => {
                let clean_att = step.aux_attempt_or_ms & !STEP_AUX_ACT_FLAG_BITS;
                let att = clean_att.clamp(1, 63) as u16;
                flags |= att << 8;
                if step.kind == FusedStepKind::ActivityFailed {
                    let retry_state = (step.aux_attempt_or_ms & STEP_AUX_ACT_RETRY_STATE_MASK)
                        >> STEP_AUX_ACT_RETRY_STATE_SHIFT;
                    flags |= (retry_state as u16) << REC_FLAG_ACT_RETRY_STATE_SHIFT;
                }
                if (step.aux_attempt_or_ms & STEP_AUX_ACT_WAS_STARTED) != 0 {
                    flags |= REC_FLAG_ACT_WAS_STARTED;
                }
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[32..32 + body_len].copy_from_slice(body);
                let mut end_off = 32 + body_len;
                if step.wft_started_ms > 0 {
                    flags |= REC_FLAG_HAS_ACT_STARTED_TS;
                    buf[end_off..end_off + 8].copy_from_slice(&step.wft_started_ms.to_le_bytes());
                    end_off += 8;
                }
                let k = match step.kind {
                    FusedStepKind::ActivityFailed => WAL_REC_ACTIVITY_FAILED,
                    FusedStepKind::ActivityTimedOut => WAL_REC_ACTIVITY_TIMED_OUT,
                    FusedStepKind::ActivityCanceled => WAL_REC_ACTIVITY_CANCELED,
                    _ => WAL_REC_ACTIVITY_COMPLETED,
                };
                (k, end_off)
            }
            FusedStepKind::ActivityCancelRequested => {
                flags |= wft_delta_flags;
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                (WAL_REC_ACTIVITY_CANCEL_REQUESTED, 28)
            }
            FusedStepKind::ChildWorkflowInitiated
            | FusedStepKind::ChildWorkflowStarted
            | FusedStepKind::ChildWorkflowStartFailed
            | FusedStepKind::ChildWorkflowCompleted
            | FusedStepKind::ChildWorkflowFailed
            | FusedStepKind::ChildWorkflowCanceled
            | FusedStepKind::ChildWorkflowTerminated
            | FusedStepKind::CancelExternalInitiated
            | FusedStepKind::ExternalWorkflowCancelRequested
            | FusedStepKind::SignalExternalInitiated
            | FusedStepKind::SignalExternalFailed
            | FusedStepKind::ExternalWorkflowSignaled
            | FusedStepKind::WorkflowUpdateAccepted
            | FusedStepKind::WorkflowUpdateCompleted
            | FusedStepKind::CancelExternalFailed
            | FusedStepKind::ChildWorkflowTimedOut => {
                if matches!(
                    step.kind,
                    FusedStepKind::ChildWorkflowInitiated
                        | FusedStepKind::CancelExternalInitiated
                        | FusedStepKind::SignalExternalInitiated
                        | FusedStepKind::WorkflowUpdateAccepted
                        | FusedStepKind::WorkflowUpdateCompleted
                ) {
                    flags |= wft_delta_flags;
                }
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[32..32 + body_len].copy_from_slice(body);
                let k = match step.kind {
                    FusedStepKind::ChildWorkflowInitiated => WAL_REC_CHILD_WORKFLOW_INITIATED,
                    FusedStepKind::ChildWorkflowStarted => WAL_REC_CHILD_WORKFLOW_STARTED,
                    FusedStepKind::ChildWorkflowStartFailed => WAL_REC_CHILD_WORKFLOW_START_FAILED,
                    FusedStepKind::ChildWorkflowCompleted => WAL_REC_CHILD_WORKFLOW_COMPLETED,
                    FusedStepKind::ChildWorkflowFailed => WAL_REC_CHILD_WORKFLOW_FAILED,
                    FusedStepKind::ChildWorkflowCanceled => WAL_REC_CHILD_WORKFLOW_CANCELED,
                    FusedStepKind::ChildWorkflowTerminated => WAL_REC_CHILD_WORKFLOW_TERMINATED,
                    FusedStepKind::ChildWorkflowTimedOut => WAL_REC_CHILD_WORKFLOW_TIMED_OUT,
                    FusedStepKind::CancelExternalInitiated => WAL_REC_CANCEL_EXTERNAL_INITIATED,
                    FusedStepKind::CancelExternalFailed => WAL_REC_CANCEL_EXTERNAL_FAILED,
                    FusedStepKind::SignalExternalInitiated => WAL_REC_SIGNAL_EXTERNAL_INITIATED,
                    FusedStepKind::SignalExternalFailed => WAL_REC_SIGNAL_EXTERNAL_FAILED,
                    FusedStepKind::ExternalWorkflowSignaled => WAL_REC_EXTERNAL_WORKFLOW_SIGNALED,
                    FusedStepKind::WorkflowUpdateAccepted => WAL_REC_WORKFLOW_UPDATE_ACCEPTED,
                    FusedStepKind::WorkflowUpdateCompleted => WAL_REC_WORKFLOW_UPDATE_COMPLETED,
                    _ => WAL_REC_EXTERNAL_CANCEL_REQUESTED,
                };
                (k, 32 + body_len)
            }
            FusedStepKind::TimerStarted => {
                flags |= wft_delta_flags;
                let dur_ms = step.timer_duration_ms();
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                buf[28..36].copy_from_slice(&dur_ms.to_le_bytes());
                (WAL_REC_TURN_START_TIMER, 36)
            }
            FusedStepKind::TimerFired => {
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                (WAL_REC_TIMER_FIRED, 28)
            }
            FusedStepKind::TimerCanceled => {
                flags |= wft_delta_flags;
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                (WAL_REC_TIMER_CANCELED, 28)
            }
            FusedStepKind::WorkflowSignaled => {
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&step.activity_or_timer_id.to_le_bytes());
                buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[32..32 + body_len].copy_from_slice(body);
                (WAL_REC_WORKFLOW_SIGNALED, 32 + body_len)
            }
            FusedStepKind::WorkflowTaskEmpty => {
                flags |= wft_delta_flags;
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                (WAL_REC_TURN_EMPTY, 24)
            }
            FusedStepKind::WorkflowCompleted
            | FusedStepKind::WorkflowFailed
            | FusedStepKind::WorkflowCancelRequested
            | FusedStepKind::WorkflowCanceled
            | FusedStepKind::WorkflowTerminated
            | FusedStepKind::WorkflowTimedOut
            | FusedStepKind::MarkerRecorded
            | FusedStepKind::UpsertSearchAttributes
            | FusedStepKind::WorkflowContinuedAsNew => {
                if !matches!(
                    step.kind,
                    FusedStepKind::WorkflowCancelRequested
                        | FusedStepKind::WorkflowTerminated
                        | FusedStepKind::WorkflowTimedOut
                ) {
                    flags |= wft_delta_flags;
                }
                buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
                buf[28..28 + body_len].copy_from_slice(body);
                let k = match step.kind {
                    FusedStepKind::WorkflowFailed => WAL_REC_WORKFLOW_FAILED,
                    FusedStepKind::WorkflowCancelRequested => WAL_REC_WORKFLOW_CANCEL_REQUESTED,
                    FusedStepKind::WorkflowCanceled => WAL_REC_WORKFLOW_CANCELED,
                    FusedStepKind::WorkflowTerminated => WAL_REC_WORKFLOW_TERMINATED,
                    FusedStepKind::WorkflowTimedOut => WAL_REC_WORKFLOW_TIMED_OUT,
                    FusedStepKind::MarkerRecorded => WAL_REC_MARKER_RECORDED,
                    FusedStepKind::UpsertSearchAttributes => WAL_REC_UPSERT_SEARCH_ATTRIBUTES,
                    FusedStepKind::WorkflowContinuedAsNew => WAL_REC_WORKFLOW_CONTINUED_AS_NEW,
                    _ => WAL_REC_WORKFLOW_COMPLETED,
                };
                (k, 28 + body_len)
            }
        };
        EncodedStepRecord {
            kind: rec_kind,
            flags,
            buf,
            len: total_len,
            cas_ticket: cas_live_ticket,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_checkpoint_step<D: IoDriver>(
        wal: &mut SegmentedWal,
        pool: &mut DmaBufferPool,
        cas: &Blake3CasArena,
        quorum: &mut LocalCommitTracker,
        pre_repl: &mut Vec<ReplicationMsg>,
        wal_cas_pins: &mut VecDeque<(u64, CasTicket)>,
        record_cas_pins: bool,
        emit_repl: bool,
        repl_id: u8,
        repl_term: u64,
        driver: &mut D,
        act_deadlines: &FixedSlab<ActivityDeadlineSlot>,
        slot: &ExecutionSlot,
        step: &HotStepEntry,
    ) -> io::Result<()> {
        let EncodedStepRecord {
            kind: rec_kind,
            flags,
            buf,
            len: total_len,
            cas_ticket: cas_live_ticket,
        } = Self::encode_step_record(cas, act_deadlines, slot, step);

        loop {
            match wal.append_record_at_time(
                pool,
                rec_kind,
                flags,
                step.timestamp_ms,
                &buf[..total_len],
            ) {
                Ok(rec_lsn) => {
                    if record_cas_pins {
                        if let Some(ticket) = cas_live_ticket {
                            while wal_cas_pins.len() >= MAX_WAL_CAS_PINS {
                                let _ = wal_cas_pins.pop_front();
                            }
                            wal_cas_pins.push_back((rec_lsn, ticket));
                        }
                    }
                    return Ok(());
                }
                Err(WalAppendError::StagingSectorFull) => {
                    let mut deferred = [IoCompletion {
                        user_data: 0,
                        result: 0,
                    }; 64];
                    let mut deferred_len = 0usize;
                    let mut deferred_overflow: Vec<IoCompletion> = Vec::new();
                    while !wal.can_pipeline_submit() {
                        let mut cqes = [IoCompletion {
                            user_data: 0,
                            result: 0,
                        }; 16];
                        let n = match driver.flush_and_reap(1, &mut cqes) {
                            Ok(n) => n,
                            Err(e) => {
                                for item in &deferred[..deferred_len] {
                                    driver.stash_completion(*item);
                                }
                                for item in deferred_overflow {
                                    driver.stash_completion(item);
                                }
                                return Err(e);
                            }
                        };
                        if n == 0 {
                            for item in &deferred[..deferred_len] {
                                driver.stash_completion(*item);
                            }
                            for item in deferred_overflow {
                                driver.stash_completion(item);
                            }
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "driver returned 0 completions while WAL pipeline was full",
                            ));
                        }
                        for (idx, cqe) in cqes[..n].iter().enumerate() {
                            if (cqe.user_data & WAL_COMPLETION_TAG_MASK) != WAL_WRITE_USER_DATA_TAG
                            {
                                if deferred_len < deferred.len() {
                                    deferred[deferred_len] = *cqe;
                                    deferred_len += 1;
                                } else {
                                    deferred_overflow.push(*cqe);
                                }
                                continue;
                            }
                            let prev_next_lsn = wal.next_lsn();
                            let done_opt = match wal.on_completion(*cqe, driver, pool) {
                                Ok(d) => d,
                                Err(e) => {
                                    for item in &deferred[..deferred_len] {
                                        driver.stash_completion(*item);
                                    }
                                    for item in deferred_overflow {
                                        driver.stash_completion(item);
                                    }
                                    for rem in &cqes[idx + 1..n] {
                                        driver.stash_completion(*rem);
                                    }
                                    return Err(e);
                                }
                            };
                            let _ = (emit_repl, repl_id, repl_term, &mut *pre_repl, prev_next_lsn);
                            if let Some(done_lsn) = done_opt {
                                let _ = quorum.on_local_durable(done_lsn);
                            }
                        }
                    }
                    for item in &deferred[..deferred_len] {
                        driver.stash_completion(*item);
                    }
                    for item in deferred_overflow {
                        driver.stash_completion(item);
                    }
                    if wal.has_staged_records() {
                        let _ = wal.maybe_seal_and_submit(driver, pool)?;
                    }
                }
                Err(WalAppendError::SegmentFull) => {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        "checkpoint exceeded shadow WAL segment capacity",
                    ));
                }
            }
        }
    }

    fn drive_io_until_staging_free<D: IoDriver>(&mut self, driver: &mut D) -> io::Result<()> {
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        let mut deferred = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 64];
        let mut deferred_len = 0usize;
        let mut deferred_overflow: Vec<IoCompletion> = Vec::new();
        while self.wal.is_flush_in_flight() {
            let n = match driver.flush_and_reap(1, &mut cqes) {
                Ok(n) => n,
                Err(e) => {
                    for item in &deferred[..deferred_len] {
                        driver.stash_completion(*item);
                    }
                    for item in deferred_overflow {
                        driver.stash_completion(item);
                    }
                    return Err(e);
                }
            };
            if n == 0 {
                for item in &deferred[..deferred_len] {
                    driver.stash_completion(*item);
                }
                for item in deferred_overflow {
                    driver.stash_completion(item);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "driver returned 0 completions while WAL flush was in flight",
                ));
            }
            for (idx, cqe) in cqes[..n].iter().enumerate() {
                if (cqe.user_data & WAL_COMPLETION_TAG_MASK) != WAL_WRITE_USER_DATA_TAG {
                    if deferred_len < deferred.len() {
                        deferred[deferred_len] = *cqe;
                        deferred_len += 1;
                    } else {
                        deferred_overflow.push(*cqe);
                    }
                    continue;
                }
                let prev_next_lsn = self.wal.next_lsn();
                let done_opt = match self.wal.on_completion(*cqe, driver, &mut self.pool) {
                    Ok(d) => d,
                    Err(e) => {
                        for item in &deferred[..deferred_len] {
                            driver.stash_completion(*item);
                        }
                        for item in deferred_overflow {
                            driver.stash_completion(item);
                        }
                        for rem in &cqes[idx + 1..n] {
                            driver.stash_completion(*rem);
                        }
                        return Err(e);
                    }
                };
                if self.wal.next_lsn() > prev_next_lsn {
                    self.pending_cas_repl.clear();
                }
                if let Some(done_lsn) = done_opt {
                    if let Some(committed) = self.quorum.on_local_durable(done_lsn) {
                        self.release_quorum_wakeups(committed);
                    }
                    self.refresh_snapshot_completeness();
                }
            }
        }
        for item in &deferred[..deferred_len] {
            driver.stash_completion(*item);
        }
        for item in deferred_overflow {
            driver.stash_completion(item);
        }
        Ok(())
    }

    #[inline]
    pub fn exec_index_capacity(&self) -> usize {
        self.exec_index.capacity()
    }

    #[inline]
    pub fn exec_index_len(&self) -> usize {
        self.exec_index.len()
    }

    #[inline]
    pub fn last_poll_visited_slots(&self) -> u32 {
        self.last_poll_visited_slots
    }

    #[inline]
    pub fn ready_workflow_namespace_count(&self) -> usize {
        self.wf_ready.active_namespace_count()
    }

    #[inline]
    pub fn ready_activity_namespace_count(&self) -> usize {
        self.act_ready.active_namespace_count()
    }

    #[inline]
    pub fn set_workflow_task_queue_hash(&mut self, key: ExecutionKey, tq_hash: u32) {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return;
        };
        let (was_queued, changed) = match self.executions.get_mut(slot_idx) {
            Some(slot) => {
                let ch = slot.wf_tq_hash != tq_hash;
                slot.wf_tq_hash = tq_hash;
                (slot.in_wf_ready_queue, ch)
            }
            None => return,
        };
        if was_queued && changed {
            // SAFETY: `slot_idx < cfg.max_hot_executions` and `self` is exclusively borrowed.
            let links = unsafe { self.wf_links.as_mut() };
            self.wf_ready
                .reclassify_queued_slot(slot_idx, key.namespace_id, tq_hash, links);
        }
    }

    #[inline]
    pub fn record_activity_task_queue_hash(&mut self, key: ExecutionKey, tq_hash: u32) {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return;
        };
        let (was_queued, eff_hash) = match self.executions.get_mut(slot_idx) {
            Some(slot) => {
                let new_hash = if slot.extra_act_count <= 1 {
                    tq_hash
                } else if slot.act_tq_hash == UNCLASSIFIED_TQ_HASH {
                    UNCLASSIFIED_TQ_HASH
                } else if slot.act_tq_hash == tq_hash {
                    tq_hash
                } else {
                    MIXED_TQ_HASH
                };
                slot.act_tq_dirty = false;
                slot.act_tq_hash = new_hash;
                (slot.in_act_ready_queue, new_hash)
            }
            None => return,
        };
        if was_queued {
            // SAFETY: `slot_idx < cfg.max_hot_executions` and `self` is exclusively borrowed.
            let links = unsafe { self.act_links.as_mut() };
            self.act_ready
                .reclassify_queued_slot(slot_idx, key.namespace_id, eff_hash, links);
        }
    }

    #[inline]
    fn push_wf_ready(&mut self, slot_idx: u32) {
        let Some(slot) = self.executions.get_mut(slot_idx) else {
            return;
        };
        if slot.in_wf_ready_queue {
            return;
        }
        slot.in_wf_ready_queue = true;
        let ns_id = slot.key.namespace_id;
        let tq_hash = slot.wf_tq_hash;
        // SAFETY: `slot_idx < cfg.max_hot_executions` and `self` is exclusively borrowed.
        let links = unsafe { self.wf_links.as_mut() };
        self.wf_ready.push(slot_idx, ns_id, tq_hash, links);
    }

    #[inline]
    #[allow(dead_code)]
    fn pop_wf_ready(&mut self) -> Option<u32> {
        // SAFETY: Exclusive `&mut self` access over `wf_links`.
        let links = unsafe { self.wf_links.as_mut() };
        let head = self.wf_ready.pop_round_robin(links)?;
        if let Some(slot) = self.executions.get_mut(head) {
            slot.in_wf_ready_queue = false;
        }
        Some(head)
    }

    #[inline]
    fn unlink_wf_ready(&mut self, slot_idx: u32, was_queued: bool) {
        if !was_queued {
            return;
        }
        // SAFETY: `slot_idx < cfg.max_hot_executions`.
        let links = unsafe { self.wf_links.as_mut() };
        self.wf_ready.unlink(slot_idx, true, links);
    }

    #[inline]
    fn push_act_ready(&mut self, slot_idx: u32) {
        let Some(slot) = self.executions.get_mut(slot_idx) else {
            return;
        };
        if slot.in_act_ready_queue {
            return;
        }
        slot.in_act_ready_queue = true;
        let ns_id = slot.key.namespace_id;
        let tq_hash = if slot.act_tq_dirty {
            UNCLASSIFIED_TQ_HASH
        } else {
            slot.act_tq_hash
        };
        // SAFETY: `slot_idx < cfg.max_hot_executions`.
        let links = unsafe { self.act_links.as_mut() };
        self.act_ready.push(slot_idx, ns_id, tq_hash, links);
    }

    #[inline]
    #[allow(dead_code)]
    fn pop_act_ready(&mut self) -> Option<u32> {
        // SAFETY: Exclusive `&mut self` access over `act_links`.
        let links = unsafe { self.act_links.as_mut() };
        let head = self.act_ready.pop_round_robin(links)?;
        if let Some(slot) = self.executions.get_mut(head) {
            slot.in_act_ready_queue = false;
        }
        Some(head)
    }

    #[inline]
    fn unlink_act_ready(&mut self, slot_idx: u32, was_queued: bool) {
        if !was_queued {
            return;
        }
        // SAFETY: `slot_idx < cfg.max_hot_executions`.
        let links = unsafe { self.act_links.as_mut() };
        self.act_ready.unlink(slot_idx, true, links);
    }

    #[inline]
    fn enqueue_on_quorum(
        &mut self,
        required_lsn: u64,
        slot_idx: u32,
        wake_workflow_queue: bool,
        wake_activity_queue: bool,
    ) {
        if !wake_workflow_queue && !wake_activity_queue {
            return;
        }
        if self.quorum.committed_lsn().is_some_and(|c| c >= required_lsn) {
            if wake_workflow_queue {
                self.push_wf_ready(slot_idx);
            }
            if wake_activity_queue {
                self.push_act_ready(slot_idx);
            }
        } else if let Some(slot) = self.executions.get_mut(slot_idx) {
            let key = slot.key;
            slot.in_quorum_wakeup = true;
            self.pending_quorum_wakeups.push_back(PendingQuorumWakeup {
                required_lsn,
                slot_idx,
                key,
                wake_workflow_queue,
                wake_activity_queue,
            });
        }
    }

    #[inline]
    fn release_quorum_wakeups(&mut self, committed_lsn: u64) {
        while let Some(&front) = self.pending_quorum_wakeups.front() {
            if front.required_lsn <= committed_lsn {
                let item = self.pending_quorum_wakeups.pop_front().unwrap();
                let (can_wake_wf, can_wake_act, relink_term) =
                    if let Some(slot) = self.executions.get_mut(item.slot_idx) {
                        if slot.key == item.key {
                            slot.in_quorum_wakeup = false;
                            if slot.status == ExecutionStatus::Pruned {
                                (false, false, false)
                            } else if slot.status.is_terminal() {
                                (false, false, true)
                            } else {
                                (
                                    item.wake_workflow_queue
                                        && slot.status == ExecutionStatus::WorkflowTurnReady
                                        && !slot.workflow_task_leased,
                                    item.wake_activity_queue && slot.has_unleased_activity(),
                                    false,
                                )
                            }
                        } else {
                            (false, false, false)
                        }
                    } else {
                        (false, false, false)
                    };
                if relink_term {
                    self.term_lru.push(&mut self.executions, item.slot_idx);
                } else {
                    if can_wake_wf {
                        self.push_wf_ready(item.slot_idx);
                    }
                    if can_wake_act {
                        self.push_act_ready(item.slot_idx);
                    }
                }
            } else {
                break;
            }
        }
    }

    #[inline]
    fn emit_dirty_wft_wakeup_record<D: IoDriver>(
        &mut self,
        driver: &mut D,
        slot_idx: u32,
        key: ExecutionKey,
        now_ms: u64,
    ) -> io::Result<u64> {
        let mut wbuf = [0u8; 24];
        wbuf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        wbuf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        wbuf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        let wake_lsn =
            self.stage_wal_record_at(driver, WAL_REC_DIRTY_WFT_WAKEUP, 0, now_ms, &wbuf)?;
        if let Some(s) = self.executions.get_mut(slot_idx) {
            s.pending_commit_lsn = wake_lsn;
        }
        Ok(wake_lsn)
    }

    // ========================================================================
    // Core Workflow & Speculative `fork(N)` Operations (Zero Heap Allocation!)
    // ========================================================================

    /// Start a new root workflow (`branch_id = 0`) and stage `WAL_REC_WORKFLOW_STARTED`.
    /// Returns the WAL `lsn` whose quorum commit releases the initial workflow task to workers.
    pub fn start_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        namespace_id: u32,
        root_exec_id: u128,
        workflow_type_hash: u64,
        input_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        let key = ExecutionKey {
            namespace_id,
            root_exec_id,
            branch_id: 0,
        };
        if self.lookup_slot_idx(&key).is_some()
            || self.cold.contains(&key)
            || self.term_lru.get_archived(&key).is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "workflow already exists",
            ));
        }
        self.ensure_hot_headroom(2, 2, 16);
        if self.executions.available() == 0 {
            let _ = self.try_evict_sleeping_to_cold(driver, 2);
        }
        if self.executions.available() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "execution slab full",
            ));
        }
        if self.dag.chunks_available() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "DAG chunk slab full",
            ));
        }
        if self.dag.steps_available() < 2 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "hot step slab full",
            ));
        }

        let (cas_ticket, rec_flags) = self.prepare_payload_admission(driver, input_payload)?;
        let body_slice: &[u8] = if let Some(ref t) = cas_ticket {
            &t.to_bytes()
        } else {
            input_payload
        };

        // Pack fixed 32-byte header + body into stack buffer (`<= 2080B`, zero heap alloc!).
        let mut buf = [0u8; 32 + MAX_INLINE_PAYLOAD_BYTES];
        let total_len = 32 + body_slice.len();
        buf[0..4].copy_from_slice(&namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
        buf[20..28].copy_from_slice(&workflow_type_hash.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_slice.len() as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..total_len].copy_from_slice(input_payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_WORKFLOW_STARTED,
            rec_flags,
            now_ms,
            &buf[..total_len],
        )?;

        let root_chunk = self
            .dag
            .alloc_root_chunk(root_exec_id, 0, lsn as u32)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "DAG chunk slab full"))?;
        let step_entry = HotStepEntry::from_payload(
            0,
            FusedStepKind::WorkflowStarted,
            0,
            input_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(root_chunk, step_entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let mut slot = ExecutionSlot::new_ready(key, workflow_type_hash, root_chunk, 1, now_ms, lsn);
        slot.billable_step_count = u32::from(FusedStepKind::WorkflowStarted.is_billable_step());
        let slot_idx = self
            .executions
            .insert(slot)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "execution slab full"))?;
        self.insert_exec_index(key, slot_idx);
        self.enqueue_on_quorum(lsn, slot_idx, true, false);
        Ok(lsn)
    }

    #[inline]
    fn lease_ready_workflow_slot(
        &mut self,
        cur: u32,
        key: ExecutionKey,
        advance_global_rr: bool,
        lease_timeout_ms: u64,
        now_ms: u64,
    ) -> Option<DispatchedWorkflowTask> {
        let has_existing_timer = self
            .executions
            .get(cur)
            .is_some_and(|s| s.active_timer.is_some());
        if !has_existing_timer && self.timers.available_timers() == 0 {
            return None;
        }
        let b_idx = self.wf_ready.slot_bucket_of(cur);
        if advance_global_rr {
            self.wf_ready.advance_cursors_for_bucket(b_idx);
        } else {
            self.wf_ready.advance_ns_tq_cursor_for_bucket(b_idx);
        }
        self.unlink_wf_ready(cur, true);
        let (wf_type, seq, epoch, old_lease) = {
            let slot = self.executions.get_mut(cur).unwrap();
            let old = slot.active_timer;
            slot.active_timer = TimerHandle::NONE;
            slot.in_wf_ready_queue = false;
            slot.workflow_task_leased = true;
            slot.leased_wft_started_ms = now_ms;
            slot.leased_wft_epoch = slot.leased_wft_epoch.wrapping_add(1).max(1);
            slot.leased_wft_step_seq = slot.next_step_seq;
            slot.last_active_ms = now_ms;
            (
                slot.workflow_type_hash,
                slot.next_step_seq,
                slot.leased_wft_epoch,
                old,
            )
        };
        let _ = self.timers.cancel(old_lease);
        let timer = self
            .timers
            .schedule_for_key(
                now_ms.saturating_add(lease_timeout_ms),
                cur,
                key,
                epoch,
                TimerKind::WorkflowTaskLease,
            )
            .unwrap_or(TimerHandle::NONE);
        if let Some(s) = self.executions.get_mut(cur) {
            s.active_timer = timer;
        }
        Some(DispatchedWorkflowTask {
            key,
            workflow_type_hash: wf_type,
            step_seq: seq,
            lease_epoch: epoch,
        })
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn scan_wf_bucket<F: Fn(&ExecutionKey) -> bool>(
        &mut self,
        tq_idx: u32,
        head_only: bool,
        skip_head: bool,
        advance_global_rr: bool,
        lease_timeout_ms: u64,
        now_ms: u64,
        predicate: &F,
    ) -> (Option<DispatchedWorkflowTask>, bool) {
        let mut cur = self.wf_ready.bucket_head(tq_idx);
        if skip_head && cur != INVALID_SLAB_IDX {
            // SAFETY: `cur < cfg.max_hot_executions`.
            cur = unsafe { self.wf_links.as_ref()[cur as usize].1 };
        }
        while cur != INVALID_SLAB_IDX {
            self.last_poll_visited_slots = self.last_poll_visited_slots.saturating_add(1);
            // SAFETY: `cur < cfg.max_hot_executions`.
            let next = unsafe { self.wf_links.as_ref()[cur as usize].1 };
            let candidate_key = match self.executions.get(cur) {
                Some(s)
                    if s.status == ExecutionStatus::WorkflowTurnReady && !s.workflow_task_leased =>
                {
                    Some(s.key)
                }
                _ => {
                    self.unlink_wf_ready(cur, true);
                    if let Some(s) = self.executions.get_mut(cur) {
                        s.in_wf_ready_queue = false;
                    }
                    None
                }
            };
            if let Some(key) = candidate_key {
                if predicate(&key) {
                    return match self.lease_ready_workflow_slot(
                        cur,
                        key,
                        advance_global_rr,
                        lease_timeout_ms,
                        now_ms,
                    ) {
                        Some(task) => (Some(task), false),
                        None => (None, true),
                    };
                }
                if head_only {
                    break;
                }
            }
            cur = next;
        }
        (None, false)
    }

    /// Pop a quorum-committed ready workflow task in RAM via Round-Robin across active namespaces
    /// and arm an ephemeral in-memory lease timer (**Event Fusion: ZERO disk writes for `WorkflowTaskStarted`!**).
    #[inline]
    pub fn poll_workflow_task(
        &mut self,
        lease_timeout_ms: u64,
        now_ms: u64,
    ) -> Option<DispatchedWorkflowTask> {
        self.poll_workflow_task_matching(lease_timeout_ms, now_ms, |_| true)
    }

    /// O(1) namespace-isolated workflow task poll: inspects ONLY ready slots belonging to
    /// `namespace_id` (zero linear scan across unrelated noisy-neighbor namespaces).
    pub fn poll_workflow_task_in_namespace<F: Fn(&ExecutionKey) -> bool>(
        &mut self,
        namespace_id: u32,
        lease_timeout_ms: u64,
        now_ms: u64,
        predicate: F,
    ) -> Option<DispatchedWorkflowTask> {
        self.last_poll_visited_slots = 0;
        let ns_idx = self.wf_ready.lookup_ns_node(namespace_id)?;
        let first_b = self.wf_ready.ns_tq_cursor(ns_idx);
        if first_b == INVALID_SLAB_IDX {
            return None;
        }
        let (task_opt, halted) = self.scan_wf_bucket(
            first_b,
            true,
            false,
            false,
            lease_timeout_ms,
            now_ms,
            &predicate,
        );
        if task_opt.is_some() || halted {
            return task_opt;
        }
        let mut buckets = std::mem::take(&mut self.ready_bucket_scratch);
        self.wf_ready.collect_ns_buckets(namespace_id, &mut buckets);
        for &b_idx in &buckets {
            if b_idx == first_b {
                continue;
            }
            let (t_opt, h) = self.scan_wf_bucket(
                b_idx,
                true,
                false,
                false,
                lease_timeout_ms,
                now_ms,
                &predicate,
            );
            if t_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return t_opt;
            }
        }
        for &b_idx in &buckets {
            let (t_opt, h) = self.scan_wf_bucket(
                b_idx,
                false,
                true,
                false,
                lease_timeout_ms,
                now_ms,
                &predicate,
            );
            if t_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return t_opt;
            }
        }
        self.ready_bucket_scratch = buckets;
        None
    }

    /// Strict O(1) per-`(namespace_id, tq_hash)` workflow task poll with automatic lazy
    /// classification of any cold-woken / post-recovery slots in `(namespace_id, 0)`.
    pub fn poll_workflow_task_for_queue<R, F>(
        &mut self,
        namespace_id: u32,
        tq_hash: u32,
        lease_timeout_ms: u64,
        now_ms: u64,
        resolve_tq_hash: R,
        predicate: F,
    ) -> Option<DispatchedWorkflowTask>
    where
        R: Fn(&ExecutionKey) -> u32,
        F: Fn(&ExecutionKey) -> bool,
    {
        self.last_poll_visited_slots = 0;
        if tq_hash != UNCLASSIFIED_TQ_HASH {
            if let Some(unclass_idx) =
                self.wf_ready.lookup_bucket(namespace_id, UNCLASSIFIED_TQ_HASH)
            {
                let mut reclass = std::mem::take(&mut self.reclassify_slot_scratch);
                reclass.clear();
                let mut cur = self.wf_ready.bucket_head(unclass_idx);
                while cur != INVALID_SLAB_IDX {
                    // SAFETY: `cur < cfg.max_hot_executions`.
                    let next = unsafe { self.wf_links.as_ref()[cur as usize].1 };
                    if let Some(s) = self.executions.get_mut(cur) {
                        if s.status == ExecutionStatus::WorkflowTurnReady && !s.workflow_task_leased
                        {
                            let h = resolve_tq_hash(&s.key);
                            if h != UNCLASSIFIED_TQ_HASH {
                                s.wf_tq_hash = h;
                                reclass.push((cur, s.key.namespace_id, h));
                            }
                        } else {
                            reclass.push((cur, 0, UNCLASSIFIED_TQ_HASH));
                        }
                    } else {
                        reclass.push((cur, 0, UNCLASSIFIED_TQ_HASH));
                    }
                    cur = next;
                }
                {
                    let links = unsafe { self.wf_links.as_mut() };
                    for &(s_idx, ns_id, new_h) in &reclass {
                        if new_h == UNCLASSIFIED_TQ_HASH {
                            self.wf_ready.unlink(s_idx, true, links);
                            if let Some(s) = self.executions.get_mut(s_idx) {
                                s.in_wf_ready_queue = false;
                            }
                        } else {
                            self.wf_ready.reclassify_queued_slot(s_idx, ns_id, new_h, links);
                        }
                    }
                }
                self.reclassify_slot_scratch = reclass;
            }
        }
        if let Some(b_idx) = self.wf_ready.lookup_bucket(namespace_id, tq_hash) {
            let (t_opt, _) = self.scan_wf_bucket(
                b_idx,
                false,
                false,
                false,
                lease_timeout_ms,
                now_ms,
                &predicate,
            );
            return t_opt;
        }
        None
    }

    /// Pop the first ready workflow task matching `predicate`, visiting active namespaces in
    /// Round-Robin order so noisy tenants never starve sibling namespaces.
    #[inline]
    pub fn poll_workflow_task_matching<F: Fn(&ExecutionKey) -> bool>(
        &mut self,
        lease_timeout_ms: u64,
        now_ms: u64,
        predicate: F,
    ) -> Option<DispatchedWorkflowTask> {
        self.last_poll_visited_slots = 0;
        let first_ns = self.wf_ready.ns_cursor();
        if first_ns == INVALID_SLAB_IDX {
            return None;
        }
        let first_b = self.wf_ready.ns_tq_cursor(first_ns);
        if first_b == INVALID_SLAB_IDX {
            return None;
        }
        let (fast_opt, halted) = self.scan_wf_bucket(
            first_b,
            true,
            false,
            true,
            lease_timeout_ms,
            now_ms,
            &predicate,
        );
        if fast_opt.is_some() || halted {
            return fast_opt;
        }

        let mut buckets = std::mem::take(&mut self.ready_bucket_scratch);
        self.wf_ready.collect_all_buckets_interleaved(&mut buckets);
        for &b_idx in &buckets {
            if b_idx == first_b {
                continue;
            }
            let (t_opt, h) = self.scan_wf_bucket(
                b_idx,
                true,
                false,
                true,
                lease_timeout_ms,
                now_ms,
                &predicate,
            );
            if t_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return t_opt;
            }
        }
        for &b_idx in &buckets {
            let (t_opt, h) = self.scan_wf_bucket(
                b_idx,
                false,
                true,
                true,
                lease_timeout_ms,
                now_ms,
                &predicate,
            );
            if t_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return t_opt;
            }
        }
        self.ready_bucket_scratch = buckets;
        None
    }

    /// Lease a newly created workflow's first workflow task eagerly during `StartWorkflowExecution`
    /// (`request_eager_execution = true`). Because `start_workflow` defers `wf_ready` insertion until
    /// quorum commit (`pending_quorum_wakeups`), `poll_workflow_task_matching` cannot see the slot
    /// yet; leasing directly marks `workflow_task_leased = true` so `release_quorum_wakeups` will not
    /// expose it to background pollers while `StartWorkflowExecutionResponse` still waits for quorum.
    #[inline]
    pub fn lease_workflow_task_eager(
        &mut self,
        key: ExecutionKey,
        lease_timeout_ms: u64,
        now_ms: u64,
    ) -> Option<DispatchedWorkflowTask> {
        let cur = self.lookup_slot_idx(&key)?;
        let (was_in_ready, has_existing_timer) = {
            let s = self.executions.get(cur)?;
            if s.status != ExecutionStatus::WorkflowTurnReady || s.workflow_task_leased {
                return None;
            }
            (s.in_wf_ready_queue, s.active_timer.is_some())
        };
        if !has_existing_timer && self.timers.available_timers() == 0 {
            return None;
        }
        self.unlink_wf_ready(cur, was_in_ready);
        let (wf_type, seq, epoch, old_lease) = {
            let slot = self.executions.get_mut(cur).unwrap();
            let old = slot.active_timer;
            slot.active_timer = TimerHandle::NONE;
            slot.in_wf_ready_queue = false;
            slot.workflow_task_leased = true;
            slot.leased_wft_started_ms = now_ms;
            slot.leased_wft_epoch = slot.leased_wft_epoch.wrapping_add(1).max(1);
            slot.leased_wft_step_seq = slot.next_step_seq;
            slot.last_active_ms = now_ms;
            (
                slot.workflow_type_hash,
                slot.next_step_seq,
                slot.leased_wft_epoch,
                old,
            )
        };
        let _ = self.timers.cancel(old_lease);
        let timer = self
            .timers
            .schedule_for_key(
                now_ms.saturating_add(lease_timeout_ms),
                cur,
                key,
                epoch,
                TimerKind::WorkflowTaskLease,
            )
            .unwrap_or(TimerHandle::NONE);
        if let Some(s) = self.executions.get_mut(cur) {
            s.active_timer = timer;
        }
        Some(DispatchedWorkflowTask {
            key,
            workflow_type_hash: wf_type,
            step_seq: seq,
            lease_epoch: epoch,
        })
    }

    #[inline]
    pub fn set_leased_wft_timeout(
        &mut self,
        key: &ExecutionKey,
        custom_timeout_ms: u64,
        now_ms: u64,
    ) {
        if custom_timeout_ms == 0 {
            return;
        }
        let Some(slot_idx) = self.lookup_slot_idx(key) else {
            return;
        };
        let Some((old_timer, epoch)) = self.executions.get_mut(slot_idx).and_then(|slot| {
            if !slot.workflow_task_leased {
                return None;
            }
            let old = slot.active_timer;
            slot.active_timer = TimerHandle::NONE;
            Some((old, slot.leased_wft_epoch))
        }) else {
            return;
        };
        let _ = self.timers.cancel(old_timer);
        let timer = self
            .timers
            .schedule_for_key(
                now_ms.saturating_add(custom_timeout_ms),
                slot_idx,
                *key,
                epoch,
                TimerKind::WorkflowTaskLease,
            )
            .unwrap_or(TimerHandle::NONE);
        if let Some(slot) = self.executions.get_mut(slot_idx) {
            slot.active_timer = timer;
        }
    }

    #[inline]
    pub fn expired_wft_leases(&self) -> &[ExpiredWftLease] {
        &self.expired_wft_scratch
    }

    #[inline]
    pub fn clear_expired_wft_leases(&mut self) {
        self.expired_wft_scratch.clear();
        self.last_public_tick_wft_len = 0;
    }

    #[inline]
    pub fn validate_wft_lease(&self, key: &ExecutionKey, lease_epoch: u32) -> bool {
        self.get_execution(key)
            .is_some_and(|s| s.workflow_task_leased && s.leased_wft_epoch == lease_epoch)
    }

    #[inline]
    fn effective_same_turn_cont(&self, slot_idx: u32, same_turn_cont: bool) -> bool {
        if !same_turn_cont {
            return false;
        }
        let Some(s) = self.executions.get(slot_idx) else {
            return false;
        };
        !s.in_multi_cmd_batch || s.batch_has_step
    }

    #[inline]
    fn resolve_turn_wft_started_ms(&self, slot_idx: u32, same_turn_cont: bool, now_ms: u64) -> u64 {
        let Some(s) = self.executions.get(slot_idx) else {
            return now_ms;
        };
        if s.workflow_task_leased && s.leased_wft_started_ms > 0 {
            s.leased_wft_started_ms
        } else if same_turn_cont && s.last_completed_wft_started_ms > 0 {
            s.last_completed_wft_started_ms
        } else if s.leased_wft_started_ms > 0 {
            s.leased_wft_started_ms
        } else {
            now_ms
        }
    }

    /// Begin a multi-command `RespondWorkflowTaskCompleted` batch so `workflow_task_leased` stays
    /// `true` and immediate server reactions (`ActivityCanceled`, `TimerFired(0)`) defer until all
    /// commands in the batch are contiguously appended to the DAG.
    pub fn begin_multi_cmd_batch(&mut self, key: ExecutionKey) {
        if let Some(slot_idx) = self.lookup_slot_idx(&key) {
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.in_multi_cmd_batch = true;
                slot.batch_has_step = false;
            }
        }
    }

    pub fn abort_multi_cmd_batch(&mut self, key: ExecutionKey) {
        if let Some(slot_idx) = self.lookup_slot_idx(&key) {
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.in_multi_cmd_batch = false;
                slot.batch_has_step = false;
            }
        }
    }

    /// Finalize a multi-command `RespondWorkflowTaskCompleted` batch: release the WFT lease,
    /// emit any deferred unleased `ActivityCanceled` reactions, fire due `0ms` user timers, and
    /// enqueue quorum wakeup if the workflow remains ready.
    pub fn finish_multi_cmd_batch<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        deferred_unleased_cancels: &[u32],
        has_zero_ms_timer: bool,
        now_ms: u64,
    ) -> io::Result<(Option<u64>, bool)> {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return Ok((None, false));
        };
        let mut emitted_lsn: Option<u64> = None;
        let (old_lease, mut wake_wf, mut pending_lsn, is_closed, consumed_dirty_wakeup) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            slot.in_multi_cmd_batch = false;
            slot.batch_has_step = false;
            slot.active_timer = TimerHandle::NONE;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            let closed = slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned;
            let (wake, consumed_dirty) = if closed {
                slot.dirty_wft_wakeup = false;
                (false, false)
            } else if slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else {
                (slot.status == ExecutionStatus::WorkflowTurnReady, false)
            };
            (old, wake, slot.pending_commit_lsn, closed, consumed_dirty)
        };
        let _ = self.timers.cancel(old_lease);

        if is_closed {
            return Ok((None, false));
        }
        if consumed_dirty_wakeup {
            let w_lsn = self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?;
            pending_lsn = w_lsn;
            emitted_lsn = Some(w_lsn);
        }

        for &activity_id in deferred_unleased_cancels {
            let (has_act, final_att, act_th, dl_idx, was_started, no_more_unleased, was_in_act_q, chunk_idx, c_seq) = {
                let slot = self.executions.get_mut(slot_idx).unwrap();
                if !slot.has_activity(activity_id) || slot.has_leased_activity(activity_id) {
                    (false, 1, TimerHandle::NONE, NO_DL_SLOT, false, false, false, 0, 0)
                } else {
                    let (att, th, dl, ws) = slot.remove_pending_activity_full(activity_id);
                    let no_more = !slot.has_unleased_activity();
                    let was_q = slot.in_act_ready_queue;
                    let s = slot.alloc_step_seq(FusedStepKind::ActivityCanceled);
                    slot.status = ExecutionStatus::WorkflowTurnReady;
                    (true, att, th, dl, ws, no_more, was_q, slot.dag_head_chunk_idx, s)
                }
            };
            if !has_act {
                continue;
            }
            let _ = self.timers.cancel(act_th);
            if dl_idx != NO_DL_SLOT {
                let _ = self.act_deadlines.remove(dl_idx as u32);
            }
            if no_more_unleased && was_in_act_q {
                self.unlink_act_ready(slot_idx, true);
                if let Some(s) = self.executions.get_mut(slot_idx) {
                    s.in_act_ready_queue = false;
                }
            }
            let mut c_buf = [0u8; 32];
            c_buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
            c_buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
            c_buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
            c_buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
            c_buf[28..32].copy_from_slice(&0u32.to_le_bytes());
            let mut c_flags = (final_att.clamp(1, 63) as u16) << 8;
            if was_started {
                c_flags |= REC_FLAG_ACT_WAS_STARTED;
            }
            let c_lsn = self.stage_wal_record_at(
                driver,
                WAL_REC_ACTIVITY_CANCELED,
                c_flags,
                now_ms,
                &c_buf,
            )?;
            if let Some(s) = self.executions.get_mut(slot_idx) {
                s.pending_commit_lsn = c_lsn;
            }
            let c_aux = final_att
                | if was_started {
                    STEP_AUX_ACT_WAS_STARTED
                } else {
                    0
                };
            let c_entry = HotStepEntry::from_payload_with_aux(
                c_seq,
                FusedStepKind::ActivityCanceled,
                activity_id,
                c_aux,
                &[],
                None,
            )
            .with_ts(now_ms)
            .with_lsn(c_lsn);
            self.dag
                .append_step(chunk_idx, c_entry)
                .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
            pending_lsn = c_lsn;
            emitted_lsn = Some(c_lsn);
            wake_wf = true;
        }

        if has_zero_ms_timer
            && (self.cfg.cluster_size == 1 || self.quorum.role() == ReplicaRole::Leader)
        {
            let fired = self.tick_timers_internal(driver, now_ms)?;
            if fired > 0 {
                if let Some(s) = self.executions.get(slot_idx) {
                    pending_lsn = s.pending_commit_lsn;
                    emitted_lsn = Some(pending_lsn);
                    wake_wf |= s.status == ExecutionStatus::WorkflowTurnReady;
                }
            }
        }

        if wake_wf {
            self.enqueue_on_quorum(pending_lsn, slot_idx, true, false);
        }
        Ok((emitted_lsn, wake_wf))
    }

    /// Explicitly release a failed workflow task lease (`RespondWorkflowTaskFailed`) without
    /// advancing the shard's global timing wheel clock!
    pub fn release_workflow_task_lease(&mut self, key: ExecutionKey) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let (old_lease, should_push, pending_lsn) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            slot.in_multi_cmd_batch = false;
            slot.batch_has_step = false;
            slot.active_timer = TimerHandle::NONE;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            slot.dirty_wft_wakeup = false;
            if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (old, true, slot.pending_commit_lsn)
            } else {
                (old, false, 0)
            }
        };
        let _ = self.timers.cancel(old_lease);
        if should_push {
            // An event recorded while the task was out may not be committed yet, and the next
            // task's worker must not be shown one that could still be rolled back.
            self.enqueue_on_quorum(pending_lsn, slot_idx, true, false);
        }
        should_push
    }

    /// Schedule an immediate speculative workflow task wakeup for `@workflow.update` or
    /// `force_create_new_workflow_task` (`0` disk writes until the update is accepted).
    pub fn wake_workflow_for_update(&mut self, key: ExecutionKey) -> io::Result<bool> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        let push_now = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            }
        };
        if push_now {
            self.push_wf_ready(slot_idx);
        }
        Ok(push_now)
    }

    /// Durably mark an open workflow execution ready for a workflow task (`WAL_REC_DIRTY_WFT_WAKEUP`)
    /// without appending a synthetic DAG step — used by `UnpauseWorkflowExecution` so waking a paused
    /// run replicates across VSR followers and survives crash recovery.
    pub fn ensure_wf_ready_durable<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        let push_now = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            slot.last_active_ms = now_ms;
            if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            }
        };
        let lsn = self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?;
        if push_now {
            self.push_wf_ready(slot_idx);
        }
        Ok(lsn)
    }

    /// Discard a speculative workflow task lease when an `@workflow.update` validator rejects
    /// the update with zero emitted commands (preserving zero history bloat!).
    pub fn discard_speculative_wft_lease(&mut self, key: ExecutionKey) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let (old_lease, push_again) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            slot.active_timer = TimerHandle::NONE;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                slot.dirty_wft_wakeup = false;
                (old, false)
            } else if slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (old, true)
            } else {
                slot.status = ExecutionStatus::WaitingActivity;
                (old, false)
            }
        };
        let _ = self.timers.cancel(old_lease);
        if push_again {
            self.push_wf_ready(slot_idx);
        }
        push_again
    }

    /// Complete a workflow turn by scheduling an Activity/Tool call (Event Fusion: fuses
    /// `WorkflowTaskCompleted` + `ActivityTaskScheduled` into ONE WAL record + O(1) lease cancel!).
    #[allow(clippy::too_many_arguments)]
    pub fn complete_turn_schedule_activity<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        activity_type_hash: u32,
        activity_input: &[u8],
        schedule_to_close_timeout_ms: u64,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.schedule_activity_in_turn(
            driver,
            key,
            activity_id,
            activity_type_hash,
            activity_input,
            schedule_to_close_timeout_ms,
            false,
            now_ms,
        )
    }

    /// Schedule an Activity inside a single- or multi-command workflow turn (`asyncio.gather` fan-out).
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_activity_in_turn<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        activity_type_hash: u32,
        activity_input: &[u8],
        schedule_to_close_timeout_ms: u64,
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.schedule_activity_in_turn_with_specs(
            driver,
            key,
            activity_id,
            activity_type_hash,
            activity_input,
            ActivityDeadlineSpec {
                start_to_close_ms: schedule_to_close_timeout_ms,
                scheduled_at_ms: now_ms,
                ..Default::default()
            },
            same_turn_cont,
            now_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn schedule_activity_in_turn_with_specs<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        activity_type_hash: u32,
        activity_input: &[u8],
        specs: ActivityDeadlineSpec,
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        let mut frees_wft_lease = false;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            if s.has_activity(activity_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "duplicate in-flight activity_id in workflow execution",
                ));
            }
            if (s.extra_act_count as usize) >= MAX_PARALLEL_ACTIVITIES_PER_EXEC {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "maximum concurrent activities per workflow execution exceeded (64)",
                ));
            }
            frees_wft_lease = !s.in_multi_cmd_batch && s.active_timer.is_some();
        }
        if (specs.schedule_to_start_ms > 0 || specs.schedule_to_close_ms > 0)
            && !frees_wft_lease
            && self.timers.available_timers() == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "timer wheel capacity exhausted",
            ));
        }
        if self.act_deadlines.available() == 0 || self.dag.steps_available() == 0 {
            self.ensure_hot_headroom(1, 1, 2);
        }
        if self.act_deadlines.available() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "activity deadline slab full",
            ));
        }
        if self.dag.steps_available() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "hot step slab full",
            ));
        }

        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);
        let (cas_ticket, mut rec_flags) = self.prepare_payload(driver, activity_input)?;
        if same_turn_cont {
            rec_flags |= REC_FLAG_SAME_TURN_CONT;
        }
        rec_flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            activity_input.len()
        };

        let mut buf = [0u8; 36 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&activity_type_hash.to_le_bytes());
        buf[32..36].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[36..76].copy_from_slice(&t.to_bytes());
        } else {
            buf[36..36 + body_len].copy_from_slice(activity_input);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_TURN_SCHEDULE_ACTIVITY,
            rec_flags,
            now_ms,
            &buf[..36 + body_len],
        )?;

        let sched_at = if specs.scheduled_at_ms > 0 {
            specs.scheduled_at_ms
        } else {
            now_ms
        };
        let dl_node = ActivityDeadlineSlot {
            type_hash: activity_type_hash,
            max_attempts: specs.max_attempts,
            scheduled_at_ms: sched_at,
            attempt_queued_at_ms: sched_at,
            current_attempt_started_ms: 0,
            retry_due_ms: 0,
            schedule_to_close_ms: specs.schedule_to_close_ms,
            schedule_to_start_ms: specs.schedule_to_start_ms,
            start_to_close_ms: specs.start_to_close_ms,
            heartbeat_ms: specs.heartbeat_ms,
            last_heartbeat_ms: 0,
            initial_backoff_ms: specs.initial_backoff_ms,
            max_backoff_ms: specs.max_backoff_ms,
            backoff_coeff_x100: specs.backoff_coeff_x100,
            last_timeout_type: 0,
        };
        let queue_due_opt = Self::queue_deadline_for(&dl_node);
        let dl_idx = self
            .act_deadlines
            .insert(dl_node)
            .map(|x| x.min((NO_DL_SLOT - 1) as u32) as u16)
            .unwrap_or(NO_DL_SLOT);

        let queue_timer = if let Some(q_due) = queue_due_opt {
            self.timers
                .schedule_for_key(
                    q_due.max(self.timers.cursor_ms().saturating_add(1)),
                    slot_idx,
                    key,
                    activity_id,
                    TimerKind::ActivityTimeout,
                )
                .unwrap_or(TimerHandle::NONE)
        } else {
            TimerHandle::NONE
        };

        let (old_timer, chunk_idx, step_seq, wake_wf_too, consumed_dirty, reset_act_tq) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_batch = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_batch;
            let old = if in_batch {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            let mark_dirty = if slot.extra_act_count == 0 {
                slot.act_tq_hash = UNCLASSIFIED_TQ_HASH;
                slot.act_tq_dirty = false;
                false
            } else {
                slot.act_tq_dirty = true;
                slot.act_tq_hash != UNCLASSIFIED_TQ_HASH
            };
            slot.push_pending_activity_full(
                activity_id,
                activity_type_hash,
                queue_timer,
                dl_idx,
            );
            let (wake_wf, cd) = if !in_batch && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_batch, false)
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityScheduled);
            (
                old,
                slot.dag_head_chunk_idx,
                seq,
                wake_wf,
                cd,
                mark_dirty && slot.in_act_ready_queue,
            )
        };
        if reset_act_tq {
            let links = unsafe { self.act_links.as_mut() };
            self.act_ready.reclassify_queued_slot(
                slot_idx,
                key.namespace_id,
                UNCLASSIFIED_TQ_HASH,
                links,
            );
        }
        let _ = self.timers.cancel(old_timer);

        let aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT | 1
        } else {
            1
        };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::ActivityScheduled,
            activity_id,
            aux,
            activity_input,
            cas_ticket,
        )
        .with_activity_type_hash(activity_type_hash)
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        self.enqueue_on_quorum(eff_lsn, slot_idx, wake_wf_too, true);
        Ok(eff_lsn)
    }

    #[inline]
    fn scan_act_bucket<F: Fn(&ExecutionKey, u32) -> bool>(
        &mut self,
        tq_idx: u32,
        head_only: bool,
        skip_head: bool,
        advance_global_rr: bool,
        now_ms: u64,
        predicate: &F,
    ) -> (Option<DispatchedActivityTask>, bool) {
        let mut cur = self.act_ready.bucket_head(tq_idx);
        if skip_head && cur != INVALID_SLAB_IDX {
            // SAFETY: `cur < cfg.max_hot_executions`.
            cur = unsafe { self.act_links.as_ref()[cur as usize].1 };
        }
        while cur != INVALID_SLAB_IDX {
            self.last_poll_visited_slots = self.last_poll_visited_slots.saturating_add(1);
            // SAFETY: `cur < cfg.max_hot_executions`.
            let next = unsafe { self.act_links.as_ref()[cur as usize].1 };
            let candidate_key = match self.executions.get(cur) {
                Some(s)
                    if !s.status.is_terminal()
                        && s.status != ExecutionStatus::Pruned
                        && s.has_unleased_activity() =>
                {
                    Some(s.key)
                }
                _ => {
                    self.unlink_act_ready(cur, true);
                    if let Some(s) = self.executions.get_mut(cur) {
                        s.in_act_ready_queue = false;
                    }
                    None
                }
            };
            if let Some(key) = candidate_key {
                let picked = {
                    let slot = self.executions.get_mut(cur).unwrap();
                    let c = slot.extra_act_count as usize;
                    (0..c).find(|&i| {
                        (slot.extra_act_leased[i] & (ACT_STATE_MASK | ACT_FLAG_PAUSED))
                            == ACT_STATE_QUEUED
                            && predicate(&key, slot.extra_act_ids[i])
                    })
                };
                if let Some(k) = picked {
                    return match self.lease_queued_activity_ext(
                        cur,
                        k,
                        Some(advance_global_rr),
                        now_ms,
                    ) {
                        Some(act) => (Some(act), false),
                        None => (None, true),
                    };
                }
                if head_only {
                    break;
                }
            }
            cur = next;
        }
        (None, false)
    }

    /// Pop a quorum-committed ready activity task in RAM via Round-Robin across active namespaces (**0 disk writes**).
    #[inline]
    pub fn poll_activity_task(&mut self, now_ms: u64) -> Option<DispatchedActivityTask> {
        self.poll_activity_task_matching(now_ms, |_| true)
    }

    /// O(1) namespace-isolated activity task poll: inspects ONLY ready slots belonging to `namespace_id`.
    #[inline]
    pub fn poll_activity_task_in_namespace(
        &mut self,
        namespace_id: u32,
        now_ms: u64,
    ) -> Option<DispatchedActivityTask> {
        self.poll_activity_task_in_namespace_with_id(namespace_id, now_ms, |_, _| true)
    }

    /// O(1) namespace-isolated activity task poll with activity-id predicate.
    pub fn poll_activity_task_in_namespace_with_id<F: Fn(&ExecutionKey, u32) -> bool>(
        &mut self,
        namespace_id: u32,
        now_ms: u64,
        predicate: F,
    ) -> Option<DispatchedActivityTask> {
        self.last_poll_visited_slots = 0;
        let ns_idx = self.act_ready.lookup_ns_node(namespace_id)?;
        let first_b = self.act_ready.ns_tq_cursor(ns_idx);
        if first_b == INVALID_SLAB_IDX {
            return None;
        }
        let (act_opt, halted) =
            self.scan_act_bucket(first_b, true, false, false, now_ms, &predicate);
        if act_opt.is_some() || halted {
            return act_opt;
        }
        let mut buckets = std::mem::take(&mut self.ready_bucket_scratch);
        self.act_ready.collect_ns_buckets(namespace_id, &mut buckets);
        for &b_idx in &buckets {
            if b_idx == first_b {
                continue;
            }
            let (a_opt, h) = self.scan_act_bucket(b_idx, true, false, false, now_ms, &predicate);
            if a_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return a_opt;
            }
        }
        for &b_idx in &buckets {
            let (a_opt, h) = self.scan_act_bucket(b_idx, false, true, false, now_ms, &predicate);
            if a_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return a_opt;
            }
        }
        self.ready_bucket_scratch = buckets;
        None
    }

    /// Strict O(1) per-`(namespace_id, tq_hash)` activity task poll with automatic lazy
    /// classification of `(namespace_id, 0)` slots and multi-queue (`MIXED_TQ_HASH`) fallback.
    pub fn poll_activity_task_for_queue_with_id<R, F>(
        &mut self,
        namespace_id: u32,
        tq_hash: u32,
        now_ms: u64,
        resolve_act_tq_hash: R,
        predicate: F,
    ) -> Option<DispatchedActivityTask>
    where
        R: Fn(&ExecutionKey, u32) -> u32,
        F: Fn(&ExecutionKey, u32) -> bool,
    {
        self.last_poll_visited_slots = 0;
        if tq_hash != UNCLASSIFIED_TQ_HASH {
            if let Some(unclass_idx) =
                self.act_ready.lookup_bucket(namespace_id, UNCLASSIFIED_TQ_HASH)
            {
                let mut reclass = std::mem::take(&mut self.reclassify_slot_scratch);
                reclass.clear();
                let mut cur = self.act_ready.bucket_head(unclass_idx);
                while cur != INVALID_SLAB_IDX {
                    // SAFETY: `cur < cfg.max_hot_executions`.
                    let next = unsafe { self.act_links.as_ref()[cur as usize].1 };
                    if let Some(s) = self.executions.get_mut(cur) {
                        if !s.status.is_terminal()
                            && s.status != ExecutionStatus::Pruned
                            && s.has_unleased_activity()
                        {
                            let c = s.extra_act_count as usize;
                            let mut combined = UNCLASSIFIED_TQ_HASH;
                            for i in 0..c {
                                if (s.extra_act_leased[i] & (ACT_STATE_MASK | ACT_FLAG_PAUSED))
                                    == ACT_STATE_QUEUED
                                {
                                    let h = resolve_act_tq_hash(&s.key, s.extra_act_ids[i]);
                                    if h != UNCLASSIFIED_TQ_HASH {
                                        if combined == UNCLASSIFIED_TQ_HASH || combined == h {
                                            combined = h;
                                        } else {
                                            combined = MIXED_TQ_HASH;
                                        }
                                    }
                                }
                            }
                            if combined != UNCLASSIFIED_TQ_HASH {
                                s.act_tq_dirty = false;
                                s.act_tq_hash = combined;
                                reclass.push((cur, s.key.namespace_id, combined));
                            }
                        } else {
                            reclass.push((cur, 0, UNCLASSIFIED_TQ_HASH));
                        }
                    } else {
                        reclass.push((cur, 0, UNCLASSIFIED_TQ_HASH));
                    }
                    cur = next;
                }
                {
                    let links = unsafe { self.act_links.as_mut() };
                    for &(s_idx, ns_id, new_h) in &reclass {
                        if new_h == UNCLASSIFIED_TQ_HASH {
                            self.act_ready.unlink(s_idx, true, links);
                            if let Some(s) = self.executions.get_mut(s_idx) {
                                s.in_act_ready_queue = false;
                            }
                        } else {
                            self.act_ready
                                .reclassify_queued_slot(s_idx, ns_id, new_h, links);
                        }
                    }
                }
                self.reclassify_slot_scratch = reclass;
            }
        }
        if let Some(b_idx) = self.act_ready.lookup_bucket(namespace_id, tq_hash) {
            let (a_opt, halted) =
                self.scan_act_bucket(b_idx, false, false, false, now_ms, &predicate);
            if a_opt.is_some() || halted {
                return a_opt;
            }
        }
        if tq_hash != MIXED_TQ_HASH {
            if let Some(mixed_idx) = self.act_ready.lookup_bucket(namespace_id, MIXED_TQ_HASH) {
                let (a_opt, _) =
                    self.scan_act_bucket(mixed_idx, false, false, false, now_ms, &predicate);
                if a_opt.is_some() {
                    return a_opt;
                }
            }
        }
        None
    }

    /// Pop the first ready activity task matching `predicate` (supporting up to 64 concurrent parallel
    /// `asyncio.gather` activities per workflow + strict multi-task-queue isolation + exact execution deadlines).
    #[inline]
    pub fn poll_activity_task_matching<F: Fn(&ExecutionKey) -> bool>(
        &mut self,
        now_ms: u64,
        predicate: F,
    ) -> Option<DispatchedActivityTask> {
        self.poll_activity_task_matching_with_id(now_ms, |k, _| predicate(k))
    }

    #[inline]
    pub fn poll_activity_task_matching_with_id<F: Fn(&ExecutionKey, u32) -> bool>(
        &mut self,
        now_ms: u64,
        predicate: F,
    ) -> Option<DispatchedActivityTask> {
        self.last_poll_visited_slots = 0;
        let first_ns = self.act_ready.ns_cursor();
        if first_ns == INVALID_SLAB_IDX {
            return None;
        }
        let first_b = self.act_ready.ns_tq_cursor(first_ns);
        if first_b == INVALID_SLAB_IDX {
            return None;
        }
        let (fast_opt, halted) =
            self.scan_act_bucket(first_b, true, false, true, now_ms, &predicate);
        if fast_opt.is_some() || halted {
            return fast_opt;
        }

        let mut buckets = std::mem::take(&mut self.ready_bucket_scratch);
        self.act_ready.collect_all_buckets_interleaved(&mut buckets);
        for &b_idx in &buckets {
            if b_idx == first_b {
                continue;
            }
            let (a_opt, h) = self.scan_act_bucket(b_idx, true, false, true, now_ms, &predicate);
            if a_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return a_opt;
            }
        }
        for &b_idx in &buckets {
            let (a_opt, h) = self.scan_act_bucket(b_idx, false, true, true, now_ms, &predicate);
            if a_opt.is_some() || h {
                self.ready_bucket_scratch = buckets;
                return a_opt;
            }
        }
        self.ready_bucket_scratch = buckets;
        None
    }

    /// Hands the queued activity at index `k` of slot `cur` to a worker: marks it started and
    /// arms its execution deadline. `None` when no timer is left to arm.
    #[inline]
    fn lease_queued_activity(
        &mut self,
        cur: u32,
        k: usize,
        now_ms: u64,
    ) -> Option<DispatchedActivityTask> {
        self.lease_queued_activity_ext(cur, k, None, now_ms)
    }

    fn lease_queued_activity_ext(
        &mut self,
        cur: u32,
        k: usize,
        advance_rr: Option<bool>,
        now_ms: u64,
    ) -> Option<DispatchedActivityTask> {
        let has_existing_act_timer = self
            .executions
            .get(cur)
            .is_some_and(|s| s.extra_act_timers[k].is_some());
        if !has_existing_act_timer && self.timers.available_timers() == 0 {
            return None;
        }
        if let Some(global_rr) = advance_rr {
            let b_idx = self.act_ready.slot_bucket_of(cur);
            if global_rr {
                self.act_ready.advance_cursors_for_bucket(b_idx);
            } else {
                self.act_ready.advance_ns_tq_cursor_for_bucket(b_idx);
            }
        }
        let (act_id, prev_th, dl_idx, attempt, exec_key, step_seq, fallback_hash) = {
            let slot = self.executions.get_mut(cur).unwrap();
            let aid = slot.extra_act_ids[k];
            let prev = slot.extra_act_timers[k];
            let dl = slot.extra_act_dl_idx[k];
            let att = slot.extra_act_attempts[k].max(1);
            let keep_flags = slot.extra_act_leased[k]
                & (ACT_FLAG_CANCEL_REQUESTED | ACT_FLAG_PAUSED);
            slot.extra_act_leased[k] =
                keep_flags | ACT_FLAG_WAS_STARTED | ACT_STATE_LEASED;
            slot.last_active_ms = now_ms;
            if !slot.has_unleased_activity() {
                slot.activity_task_leased = true;
            }
            (
                aid,
                prev,
                dl,
                att,
                slot.key,
                slot.next_step_seq,
                slot.pending_activity_type_hash,
            )
        };
        let _ = self.timers.cancel(prev_th);

        let (act_hash, exec_due) = if dl_idx != NO_DL_SLOT {
            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                d.current_attempt_started_ms = now_ms;
                d.last_heartbeat_ms = now_ms;
                (d.type_hash, Self::exec_deadline_for(d, now_ms))
            } else {
                (fallback_hash, now_ms.saturating_add(30_000))
            }
        } else {
            (fallback_hash, now_ms.saturating_add(30_000))
        };

        let exec_th = self
            .timers
            .schedule_for_key(
                exec_due.max(self.timers.cursor_ms().saturating_add(1)),
                cur,
                exec_key,
                act_id,
                TimerKind::ActivityTimeout,
            )
            .unwrap_or(TimerHandle::NONE);

        let still_has_more = if let Some(slot) = self.executions.get_mut(cur) {
            if (k < slot.extra_act_count as usize) && slot.extra_act_ids[k] == act_id {
                slot.extra_act_timers[k] = exec_th;
            }
            slot.has_unleased_activity()
        } else {
            false
        };

        if !still_has_more {
            // A slot leased from before its quorum wakeup is not linked yet.
            let was_queued = self
                .executions
                .get(cur)
                .is_some_and(|slot| slot.in_act_ready_queue);
            self.unlink_act_ready(cur, was_queued);
            if let Some(slot) = self.executions.get_mut(cur) {
                slot.in_act_ready_queue = false;
            }
        }
        Some(DispatchedActivityTask {
            key: exec_key,
            activity_id: act_id,
            activity_type_hash: act_hash,
            step_seq,
            attempt,
        })
    }

    /// Leases one specific queued activity without going through the ready queue: the activity
    /// a worker asked to run eagerly in the workflow task that scheduled it. `None` when it is
    /// gone, already out, paused or waiting out a backoff.
    pub fn lease_activity_eager(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
        now_ms: u64,
    ) -> Option<DispatchedActivityTask> {
        let slot_idx = self.lookup_slot_idx(&key)?;
        let slot = self.executions.get(slot_idx)?;
        if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
            return None;
        }
        let c = slot.extra_act_count as usize;
        let k = (0..c).find(|&i| {
            slot.extra_act_ids[i] == activity_id
                && (slot.extra_act_leased[i] & (ACT_STATE_MASK | ACT_FLAG_PAUSED)) == ACT_STATE_QUEUED
        })?;
        self.lease_queued_activity(slot_idx, k, now_ms)
    }

    /// Refresh an in-flight activity's heartbeat deadline; returns `None` if activity is not leased.
    pub fn record_activity_heartbeat(
        &mut self,
        key: ExecutionKey,
        act_id: u32,
        now_ms: u64,
    ) -> Option<bool> {
        let slot_idx = self.lookup_slot_idx(&key)?;
        let (k, prev_th, dl_idx, is_canceled) = {
            let slot = self.executions.get(slot_idx)?;
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return None;
            }
            let c = slot.extra_act_count as usize;
            let k = (0..c).find(|&i| slot.extra_act_ids[i] == act_id)?;
            if (slot.extra_act_leased[k] & ACT_STATE_MASK) != ACT_STATE_LEASED {
                return None;
            }
            (
                k,
                slot.extra_act_timers[k],
                slot.extra_act_dl_idx[k],
                (slot.extra_act_leased[k] & ACT_FLAG_CANCEL_REQUESTED) != 0
                    || slot.status == ExecutionStatus::Canceled,
            )
        };
        if dl_idx != NO_DL_SLOT {
            let new_due = if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                d.last_heartbeat_ms = now_ms;
                Some(Self::exec_deadline_for(d, now_ms))
            } else {
                None
            };
            if let Some(due) = new_due {
                let _ = self.timers.cancel(prev_th);
                let th = self
                    .timers
                    .schedule_for_key(
                        due.max(self.timers.cursor_ms().saturating_add(1)),
                        slot_idx,
                        key,
                        act_id,
                        TimerKind::ActivityTimeout,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(slot) = self.executions.get_mut(slot_idx) {
                    if (k < slot.extra_act_count as usize) && slot.extra_act_ids[k] == act_id {
                        slot.extra_act_timers[k] = th;
                    }
                }
            }
        }
        Some(is_canceled)
    }

    /// Commit an Activity result and immediately wake the next Workflow Turn once quorum commits.
    /// Rejects late/duplicate completions with `ErrorKind::NotFound` if the activity has already
    /// timed out, completed, or been canceled!
    /// Ensure a pending activity (`QUEUED` or `BACKOFF` or `LEASED`) is marked `LEASED | WAS_STARTED`
    /// so async `*ById` completions/failures (`RespondActivityTaskCompletedById`, `temporal activity complete`)
    /// succeed even if no worker polled the activity or if a Leader failover re-queued it!
    pub fn ensure_activity_leased_for_by_id(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
        now_ms: u64,
    ) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let mut unlink_act_q = false;
        let mut cancel_th = TimerHandle::NONE;
        let mut dl_to_touch: Option<u16> = None;
        let found = if let Some(slot) = self.executions.get_mut(slot_idx) {
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                false
            } else {
                let c = slot.extra_act_count as usize;
                if let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == activity_id) {
                    if (slot.extra_act_leased[i] & ACT_STATE_MASK) != ACT_STATE_LEASED {
                        cancel_th = slot.extra_act_timers[i];
                        slot.extra_act_timers[i] = TimerHandle::NONE;
                        slot.extra_act_leased[i] =
                            (slot.extra_act_leased[i] & !ACT_STATE_MASK)
                                | ACT_STATE_LEASED
                                | ACT_FLAG_WAS_STARTED;
                        if slot.extra_act_attempts[i] == 0 {
                            slot.extra_act_attempts[i] = 1;
                        }
                        dl_to_touch = Some(slot.extra_act_dl_idx[i]);
                        if !slot.has_unleased_activity() && slot.in_act_ready_queue {
                            slot.in_act_ready_queue = false;
                            unlink_act_q = true;
                        }
                        slot.activity_task_leased = !slot.has_unleased_activity();
                    }
                    true
                } else {
                    false
                }
            }
        } else {
            false
        };
        if cancel_th.is_some() {
            let _ = self.timers.cancel(cancel_th);
        }
        if let Some(dl) = dl_to_touch {
            if dl != NO_DL_SLOT {
                if let Some(d) = self.act_deadlines.get_mut(dl as u32) {
                    d.current_attempt_started_ms = now_ms;
                    d.last_heartbeat_ms = now_ms;
                    d.retry_due_ms = 0;
                }
            }
        }
        if unlink_act_q {
            self.unlink_act_ready(slot_idx, true);
        }
        found
    }

    /// Pause a pending activity so no new retry attempts are scheduled or dispatched until unpaused.
    pub fn pause_activity(&mut self, key: ExecutionKey, activity_id: u32) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let mut cancel_th = TimerHandle::NONE;
        let mut unlink_act_q = false;
        let found = if let Some(slot) = self.executions.get_mut(slot_idx) {
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                false
            } else {
                let c = slot.extra_act_count as usize;
                if let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == activity_id) {
                    slot.extra_act_leased[i] |= ACT_FLAG_PAUSED;
                    if (slot.extra_act_leased[i] & ACT_STATE_MASK) != ACT_STATE_LEASED {
                        cancel_th = slot.extra_act_timers[i];
                        slot.extra_act_timers[i] = TimerHandle::NONE;
                        slot.extra_act_leased[i] =
                            (slot.extra_act_leased[i] & !ACT_STATE_MASK) | ACT_STATE_QUEUED;
                    }
                    if !slot.has_unleased_activity() && slot.in_act_ready_queue {
                        slot.in_act_ready_queue = false;
                        unlink_act_q = true;
                    }
                    slot.activity_task_leased = !slot.has_unleased_activity();
                    true
                } else {
                    false
                }
            }
        } else {
            false
        };
        if cancel_th.is_some() {
            let _ = self.timers.cancel(cancel_th);
        }
        if unlink_act_q {
            self.unlink_act_ready(slot_idx, true);
        }
        found
    }

    /// Marks a pending activity as cancel-requested from an external `RequestCancelActivityExecution`
    /// RPC. Returns `Some(true)` if an attempt is currently leased on a worker, `Some(false)` if
    /// unleased (so the caller can cancel the standalone activity immediately), or `None` if absent.
    pub fn mark_activity_cancel_requested_external(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
    ) -> Option<bool> {
        let slot_idx = self.lookup_slot_idx(&key)?;
        let slot = self.executions.get_mut(slot_idx)?;
        if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
            return None;
        }
        let c = slot.extra_act_count as usize;
        let i = (0..c).find(|&idx| slot.extra_act_ids[idx] == activity_id)?;
        slot.extra_act_leased[i] |= ACT_FLAG_CANCEL_REQUESTED;
        Some((slot.extra_act_leased[i] & ACT_STATE_MASK) == ACT_STATE_LEASED)
    }

    /// Resume a paused pending activity (optionally resetting its attempt count).
    pub fn unpause_activity(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
        reset_attempts: bool,
        now_ms: u64,
    ) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let mut cancel_th = TimerHandle::NONE;
        let mut dl_idx_to_rearm: Option<(usize, u16)> = None;
        let mut found = false;
        if let Some(slot) = self.executions.get_mut(slot_idx) {
            if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                let c = slot.extra_act_count as usize;
                if let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == activity_id) {
                    found = true;
                    slot.extra_act_leased[i] &= !ACT_FLAG_PAUSED;
                    let is_leased =
                        (slot.extra_act_leased[i] & ACT_STATE_MASK) == ACT_STATE_LEASED;
                    if reset_attempts {
                        slot.extra_act_attempts[i] = if is_leased { 0 } else { 1 };
                    }
                    if !is_leased {
                        cancel_th = slot.extra_act_timers[i];
                        slot.extra_act_timers[i] = TimerHandle::NONE;
                        slot.extra_act_leased[i] =
                            (slot.extra_act_leased[i] & !ACT_STATE_MASK) | ACT_STATE_QUEUED;
                        slot.activity_task_leased = false;
                        dl_idx_to_rearm = Some((i, slot.extra_act_dl_idx[i]));
                    }
                }
            }
        }
        if !found {
            return false;
        }
        if cancel_th.is_some() {
            let _ = self.timers.cancel(cancel_th);
        }
        if let Some((i, dl_idx)) = dl_idx_to_rearm {
            let q_due_opt = if dl_idx != NO_DL_SLOT {
                if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                    d.retry_due_ms = 0;
                    d.attempt_queued_at_ms = now_ms;
                    d.last_timeout_type = 0;
                    Self::queue_deadline_for(d)
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(q_due) = q_due_opt {
                let q_th = self
                    .timers
                    .schedule_for_key(
                        q_due.max(self.timers.cursor_ms().saturating_add(1)),
                        slot_idx,
                        key,
                        activity_id,
                        TimerKind::ActivityTimeout,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(slot) = self.executions.get_mut(slot_idx) {
                    if i < (slot.extra_act_count as usize)
                        && slot.extra_act_ids[i] == activity_id
                    {
                        slot.extra_act_timers[i] = q_th;
                    }
                }
            }
            self.push_act_ready(slot_idx);
        }
        true
    }

    /// Reset a pending activity's retry attempt count back to 1 and clear any retry backoff.
    pub fn reset_activity(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
        keep_paused: bool,
        now_ms: u64,
    ) -> bool {
        let Some(slot_idx) = self.lookup_slot_idx(&key) else {
            return false;
        };
        let mut cancel_th = TimerHandle::NONE;
        let mut dl_idx_opt: Option<(usize, u16, bool)> = None;
        let mut unlink_act_q = false;
        let mut found = false;
        if let Some(slot) = self.executions.get_mut(slot_idx) {
            if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                let c = slot.extra_act_count as usize;
                if let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == activity_id) {
                    found = true;
                    if !keep_paused {
                        slot.extra_act_leased[i] &= !ACT_FLAG_PAUSED;
                    }
                    let still_paused = (slot.extra_act_leased[i] & ACT_FLAG_PAUSED) != 0;
                    let is_leased =
                        (slot.extra_act_leased[i] & ACT_STATE_MASK) == ACT_STATE_LEASED;
                    if is_leased {
                        slot.extra_act_attempts[i] = 0;
                        slot.extra_act_leased[i] |= ACT_FLAG_RESET;
                    } else {
                        cancel_th = slot.extra_act_timers[i];
                        slot.extra_act_timers[i] = TimerHandle::NONE;
                        slot.extra_act_attempts[i] = 1;
                        slot.extra_act_leased[i] =
                            (slot.extra_act_leased[i] & !ACT_STATE_MASK) | ACT_STATE_QUEUED;
                        dl_idx_opt = Some((i, slot.extra_act_dl_idx[i], still_paused));
                        if still_paused && !slot.has_unleased_activity() && slot.in_act_ready_queue {
                            slot.in_act_ready_queue = false;
                            unlink_act_q = true;
                        }
                        slot.activity_task_leased = !slot.has_unleased_activity();
                    }
                }
            }
        }
        if !found {
            return false;
        }
        if cancel_th.is_some() {
            let _ = self.timers.cancel(cancel_th);
        }
        if unlink_act_q {
            self.unlink_act_ready(slot_idx, true);
        }
        if let Some((i, dl_idx, still_paused)) = dl_idx_opt {
            let q_due_opt = if dl_idx != NO_DL_SLOT {
                if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                    d.retry_due_ms = 0;
                    d.attempt_queued_at_ms = now_ms;
                    if still_paused {
                        None
                    } else {
                        d.last_timeout_type = 0;
                        Self::queue_deadline_for(d)
                    }
                } else {
                    None
                }
            } else {
                None
            };
            if !still_paused {
                if let Some(q_due) = q_due_opt {
                    let q_th = self
                        .timers
                        .schedule_for_key(
                            q_due.max(self.timers.cursor_ms().saturating_add(1)),
                            slot_idx,
                            key,
                            activity_id,
                            TimerKind::ActivityTimeout,
                        )
                        .unwrap_or(TimerHandle::NONE);
                    if let Some(slot) = self.executions.get_mut(slot_idx) {
                        if i < (slot.extra_act_count as usize)
                            && slot.extra_act_ids[i] == activity_id
                        {
                            slot.extra_act_timers[i] = q_th;
                        }
                    }
                }
                self.push_act_ready(slot_idx);
            }
        }
        true
    }

    pub fn complete_activity_task<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        result_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if now_ms > self.timers.cursor_ms() {
            let _ = self.tick_timers_internal(driver, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal()
                || slot.status == ExecutionStatus::Pruned
                || !slot.has_leased_activity(activity_id)
            {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found or already timed out",
                ));
            }
        }

        let act_started_ms = self.active_leased_activity_started_ms(slot_idx, activity_id, now_ms);
        let (cas_ticket, rec_flags) = self.prepare_payload(driver, result_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            result_payload.len()
        };

        let mut buf = [0u8; 40 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(result_payload);
        }

        let cur_att = self
            .get_execution(&key)
            .map(|s| s.current_attempt_for_activity(activity_id))
            .unwrap_or(1)
            .clamp(1, 63) as u16;
        let mut wal_flags = rec_flags | (cur_att << 8);
        let mut total_len = 32 + body_len;
        if act_started_ms > 0 {
            wal_flags |= REC_FLAG_HAS_ACT_STARTED_TS;
            buf[total_len..total_len + 8].copy_from_slice(&act_started_ms.to_le_bytes());
            total_len += 8;
        }
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_COMPLETED,
            wal_flags,
            now_ms,
            &buf[..total_len],
        )?;

        let (act_timer, dl_idx, chunk_idx, step_seq, final_attempt, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (final_att, act_th, dl, _) = slot.remove_pending_activity_full(activity_id);
            let wake_now = if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityCompleted);
            (
                act_th,
                dl,
                slot.dag_head_chunk_idx,
                seq,
                final_att,
                wake_now,
            )
        };
        let _ = self.timers.cancel(act_timer);
        if dl_idx != NO_DL_SLOT {
            let _ = self.act_deadlines.remove(dl_idx as u32);
        }

        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::ActivityCompleted,
            activity_id,
            final_attempt,
            result_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(act_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Event-Fused Activity Retry: increment `activity_attempt += 1` in RAM and immediately
    /// re-enqueue the activity (`0` disk writes for transient retry attempts!).
    pub fn retry_failed_activity_in_ram(
        &mut self,
        key: ExecutionKey,
        now_ms: u64,
    ) -> io::Result<u32> {
        self.retry_specific_activity_in_ram(key, 0, now_ms)
    }

    pub fn retry_specific_activity_in_ram(
        &mut self,
        key: ExecutionKey,
        activity_id: u32,
        now_ms: u64,
    ) -> io::Result<u32> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        let (next_attempt, dl_idx) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            let target_aid = if activity_id == 0 {
                slot.pending_activity_id
            } else {
                activity_id
            };
            let c = slot.extra_act_count as usize;
            let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == target_aid && target_aid > 0)
            else {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found",
                ));
            };
            let dl = slot.extra_act_dl_idx[i];
            let att = slot.bump_retry_for_activity(target_aid);
            slot.last_active_ms = now_ms;
            (att, dl)
        };
        if dl_idx != NO_DL_SLOT {
            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                d.retry_due_ms = 0;
                d.attempt_queued_at_ms = now_ms;
                d.last_timeout_type = 0;
            }
        }
        self.push_act_ready(slot_idx);
        Ok(next_attempt)
    }

    /// Durable Activity Retry (`WAL_REC_ACTIVITY_RETRY`): persists the incremented attempt number
    /// and optional `RetryPolicy` backoff interval!
    pub fn retry_specific_activity_durable<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        backoff_ms: u64,
        now_ms: u64,
    ) -> io::Result<(u64, u32)> {
        self.retry_activity_with_timeout_type_durable(
            driver,
            key,
            activity_id,
            backoff_ms,
            0,
            now_ms,
        )
    }

    /// Durable Activity Retry recording `last_timeout_type` (`1` = `StartToClose`, `4` = `Heartbeat`,
    /// or `0` for explicit worker error retry) on `ActivityDeadlineSlot` and in `WAL_REC_ACTIVITY_RETRY`!
    pub fn retry_activity_with_timeout_type_durable<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        backoff_ms: u64,
        last_timeout_type: u8,
        now_ms: u64,
    ) -> io::Result<(u64, u32)> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;

        let (target_aid, next_attempt, was_started, is_paused, has_prev_timer, dl_idx_pre) = {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            let aid = if activity_id == 0 {
                slot.pending_activity_id
            } else {
                activity_id
            };
            let c = slot.extra_act_count as usize;
            let Some(i) = (0..c).find(|&idx| slot.extra_act_ids[idx] == aid && aid > 0) else {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found",
                ));
            };
            // `0` marks an attempt that `ResetActivity` found running: it counts as attempt 1.
            let next_att = slot.extra_act_attempts[i].max(1).saturating_add(1);
            (
                aid,
                next_att,
                (slot.extra_act_leased[i] & ACT_FLAG_WAS_STARTED) != 0,
                (slot.extra_act_leased[i] & ACT_FLAG_PAUSED) != 0,
                slot.extra_act_timers[i].is_some(),
                slot.extra_act_dl_idx[i],
            )
        };

        let eff_backoff_ms = if is_paused { 0 } else { backoff_ms };
        let due_ms = if eff_backoff_ms > 0 {
            self.timers
                .cursor_ms()
                .max(now_ms)
                .saturating_add(eff_backoff_ms)
        } else {
            0
        };
        let needs_timer_slot = !is_paused
            && (due_ms > 0
                || (dl_idx_pre != NO_DL_SLOT
                    && self
                        .act_deadlines
                        .get(dl_idx_pre as u32)
                        .is_some_and(|d| d.schedule_to_start_ms > 0 || d.schedule_to_close_ms > 0)));
        if needs_timer_slot && !has_prev_timer && self.timers.available_timers() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "timer wheel capacity exhausted",
            ));
        }

        // Stage `WAL_REC_ACTIVITY_RETRY` BEFORE mutating in-memory slot/timer state (`codex 11`),
        // so any WAL staging failure leaves the activity's current attempt and state intact!
        let mut rec = [0u8; 40];
        rec[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        rec[24..28].copy_from_slice(&target_aid.to_le_bytes());
        rec[28..32].copy_from_slice(&next_attempt.to_le_bytes());
        rec[32..40].copy_from_slice(&eff_backoff_ms.to_le_bytes());
        let mut retry_flags = if was_started {
            REC_FLAG_ACT_WAS_STARTED
        } else {
            0
        };
        retry_flags |= ((last_timeout_type as u16) & 0x0F) << 4;
        let lsn =
            self.stage_wal_record_at(driver, WAL_REC_ACTIVITY_RETRY, retry_flags, now_ms, &rec)?;

        let prev_th_to_cancel = self
            .executions
            .get_mut(slot_idx)
            .and_then(|s| {
                let c = s.extra_act_count as usize;
                (0..c)
                    .find(|&i| s.extra_act_ids[i] == target_aid)
                    .map(|i| std::mem::replace(&mut s.extra_act_timers[i], TimerHandle::NONE))
            })
            .unwrap_or(TimerHandle::NONE);
        let _ = self.timers.cancel(prev_th_to_cancel);

        let backoff_th = if !is_paused && due_ms > 0 {
            self.timers
                .schedule_for_key(
                    due_ms,
                    slot_idx,
                    key,
                    target_aid,
                    TimerKind::ActivityRetryBackoff,
                )
                .unwrap_or(TimerHandle::NONE)
        } else {
            TimerHandle::NONE
        };

        let dl_idx = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (_, _, dl) = slot.arm_retry_for_activity(target_aid, due_ms, backoff_th);
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            dl
        };

        if dl_idx != NO_DL_SLOT {
            let q_due_opt = if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                d.retry_due_ms = due_ms;
                d.last_timeout_type = last_timeout_type;
                if is_paused {
                    d.attempt_queued_at_ms = now_ms;
                    None
                } else if due_ms == 0 {
                    d.attempt_queued_at_ms = now_ms;
                    Self::queue_deadline_for(d)
                } else {
                    d.attempt_queued_at_ms = due_ms;
                    None
                }
            } else {
                None
            };
            if let Some(q_due) = q_due_opt {
                let q_th = self
                    .timers
                    .schedule_for_key(
                        q_due.max(self.timers.cursor_ms().saturating_add(1)),
                        slot_idx,
                        key,
                        target_aid,
                        TimerKind::ActivityTimeout,
                    )
                    .unwrap_or(TimerHandle::NONE);
                if let Some(slot) = self.executions.get_mut(slot_idx) {
                    let c = slot.extra_act_count as usize;
                    if let Some(k) = (0..c).find(|&i| slot.extra_act_ids[i] == target_aid) {
                        slot.extra_act_timers[k] = q_th;
                    }
                }
            }
        }

        if !is_paused && due_ms == 0 {
            self.enqueue_on_quorum(lsn, slot_idx, false, true);
        }
        Ok((lsn, next_attempt))
    }

    /// Fail an Activity terminally (`non_retryable=True` or `maximum_attempts` reached).
    pub fn fail_activity_task_terminally<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        failure_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        self.fail_activity_task_with_retry_state(driver, key, activity_id, failure_payload, 0, now_ms)
    }

    /// Fail an Activity terminally and record why no further attempt follows: `retry_state` is
    /// the `temporal.api.enums.v1.RetryState` value (`0` leaves it unrecorded).
    pub fn fail_activity_task_with_retry_state<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        failure_payload: &[u8],
        retry_state: u8,
        now_ms: u64,
    ) -> io::Result<u64> {
        let retry_state = retry_state & 0x0F;
        if now_ms > self.timers.cursor_ms() {
            let _ = self.tick_timers_internal(driver, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal()
                || slot.status == ExecutionStatus::Pruned
                || !slot.has_leased_activity(activity_id)
            {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found or already timed out",
                ));
            }
        }

        let act_started_ms = self.active_leased_activity_started_ms(slot_idx, activity_id, now_ms);
        let (cas_ticket, rec_flags) = self.prepare_payload(driver, failure_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            failure_payload.len()
        };

        let mut buf = [0u8; 40 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(failure_payload);
        }

        let cur_att = self
            .get_execution(&key)
            .map(|s| s.current_attempt_for_activity(activity_id))
            .unwrap_or(1)
            .clamp(1, 63) as u16;
        let mut wal_flags = rec_flags
            | (cur_att << 8)
            | ((retry_state as u16) << REC_FLAG_ACT_RETRY_STATE_SHIFT);
        let mut total_len = 32 + body_len;
        if act_started_ms > 0 {
            wal_flags |= REC_FLAG_HAS_ACT_STARTED_TS;
            buf[total_len..total_len + 8].copy_from_slice(&act_started_ms.to_le_bytes());
            total_len += 8;
        }
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_FAILED,
            wal_flags,
            now_ms,
            &buf[..total_len],
        )?;

        let (act_timer, dl_idx, chunk_idx, step_seq, final_attempt, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (final_att, act_th, dl, _) = slot.remove_pending_activity_full(activity_id);
            let wake_now = if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityFailed);
            (
                act_th,
                dl,
                slot.dag_head_chunk_idx,
                seq,
                final_att,
                wake_now,
            )
        };
        let _ = self.timers.cancel(act_timer);
        if dl_idx != NO_DL_SLOT {
            let _ = self.act_deadlines.remove(dl_idx as u32);
        }

        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::ActivityFailed,
            activity_id,
            (final_attempt & !STEP_AUX_ACT_FLAG_BITS)
                | ((retry_state as u32) << STEP_AUX_ACT_RETRY_STATE_SHIFT),
            failure_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(act_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Fail an Activity terminally due to queue or execution deadline expiry (`WAL_REC_ACTIVITY_TIMED_OUT`
    /// -> `EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT`).
    #[allow(clippy::too_many_arguments)]
    pub fn timeout_activity_terminally<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        timeout_type: i32,
        retry_state: i32,
        was_started: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal()
                || slot.status == ExecutionStatus::Pruned
                || !slot.has_activity(activity_id)
            {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found or workflow already closed",
                ));
            }
        }

        let act_started_ms = if was_started {
            self.active_leased_activity_started_ms(slot_idx, activity_id, now_ms)
        } else {
            0
        };

        // Bytes 0..8 are what every build reads. Byte 8 says how the attempt before this one
        // ended (`TimeoutType`, or `0` when a worker reported the failure or there was none), so
        // the event can name its cause after the deadline slot is gone.
        let prev_attempt_timeout_type = self.last_retry_timeout_type(slot_idx, activity_id);
        let mut meta_bytes = [0u8; ACT_TIMED_OUT_BODY_LEN];
        meta_bytes[0..4].copy_from_slice(&timeout_type.to_le_bytes());
        meta_bytes[4..8].copy_from_slice(&retry_state.to_le_bytes());
        meta_bytes[8] = prev_attempt_timeout_type;

        let mut buf = [0u8; 40 + ACT_TIMED_OUT_BODY_LEN];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(ACT_TIMED_OUT_BODY_LEN as u32).to_le_bytes());
        buf[32..32 + ACT_TIMED_OUT_BODY_LEN].copy_from_slice(&meta_bytes);

        let cur_att = self
            .get_execution(&key)
            .map(|s| s.current_attempt_for_activity(activity_id))
            .unwrap_or(1)
            .clamp(1, 63) as u16;
        let mut flags = cur_att << 8;
        if was_started {
            flags |= REC_FLAG_ACT_WAS_STARTED;
        }
        let mut total_len = 32 + ACT_TIMED_OUT_BODY_LEN;
        if act_started_ms > 0 {
            flags |= REC_FLAG_HAS_ACT_STARTED_TS;
            buf[total_len..total_len + 8].copy_from_slice(&act_started_ms.to_le_bytes());
            total_len += 8;
        }
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_TIMED_OUT,
            flags,
            now_ms,
            &buf[..total_len],
        )?;

        let (act_timer, dl_idx, chunk_idx, step_seq, final_attempt, no_more_unleased, was_in_act_q, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (final_att, act_th, dl, _) = slot.remove_pending_activity_full(activity_id);
            let no_more = !slot.has_unleased_activity();
            let was_q = slot.in_act_ready_queue;
            let wake_now = if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityTimedOut);
            (
                act_th,
                dl,
                slot.dag_head_chunk_idx,
                seq,
                final_att,
                no_more,
                was_q,
                wake_now,
            )
        };
        let _ = self.timers.cancel(act_timer);
        if dl_idx != NO_DL_SLOT {
            let _ = self.act_deadlines.remove(dl_idx as u32);
        }
        if no_more_unleased && was_in_act_q {
            self.unlink_act_ready(slot_idx, true);
            if let Some(s) = self.executions.get_mut(slot_idx) {
                s.in_act_ready_queue = false;
            }
        }

        let aux = final_attempt
            | if was_started {
                STEP_AUX_ACT_WAS_STARTED
            } else {
                0
            };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::ActivityTimedOut,
            activity_id,
            aux,
            &meta_bytes,
            None,
        )
        .with_ts(now_ms)
        .with_wft_started(act_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Handle `COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK` inside a workflow turn:
    /// - Always records `FusedStepKind::ActivityCancelRequested`.
    /// - If the activity is NOT currently leased on a worker (`ACT_STATE_QUEUED` or `ACT_STATE_BACKOFF`),
    ///   immediately cancels it (`FusedStepKind::ActivityCanceled`) and wakes the workflow!
    /// - If the activity IS leased (`ACT_STATE_LEASED`), sets `ACT_FLAG_CANCEL_REQUESTED` so the next
    ///   `RecordActivityTaskHeartbeat` returns `cancel_requested = true`!
    pub fn request_cancel_activity_in_turn<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<(u64, bool)> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        // An activity that closed while this workflow task was out is still open as far as the
        // task's worker knows. Its result is written after the task's events, so the request
        // is recorded like any other (Temporal writes `ActivityTaskCancelRequested` ahead of a
        // buffered result) and the worker's replay finds the event its command produced.
        let closed_unseen = self.executions.get(slot_idx).is_some_and(|s| {
            !s.has_activity(activity_id)
                && s.leased_wft_step_seq < s.next_step_seq
                && self.activity_closed_since(
                    s.dag_head_chunk_idx,
                    s.leased_wft_step_seq,
                    activity_id,
                )
        });

        // If the activity already completed, failed, timed out, or does not exist (`!has_activity`),
        // treat `RequestCancelActivityTask` as a clean no-op without writing `ActivityCancelRequested`
        // after terminal activity events (preventing `[TMPRL1100] NondeterminismError` on replay).
        let noop_res = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            if !slot.has_activity(activity_id) && !closed_unseen {
                let in_b = slot.in_multi_cmd_batch;
                let old = if in_b {
                    TimerHandle::NONE
                } else {
                    let o = slot.active_timer;
                    slot.active_timer = TimerHandle::NONE;
                    slot.workflow_task_leased = false;
                    slot.leased_wft_started_ms = 0;
                    o
                };
                slot.last_completed_wft_started_ms = wft_started_ms;
                slot.last_active_ms = now_ms;
                let (dw, cd) = if !in_b && slot.dirty_wft_wakeup {
                    slot.dirty_wft_wakeup = false;
                    slot.status = ExecutionStatus::WorkflowTurnReady;
                    (true, true)
                } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                    slot.status = ExecutionStatus::WaitingActivity;
                    (false, false)
                } else {
                    (!in_b, false)
                };
                Some((old, slot.pending_commit_lsn, dw, in_b, cd))
            } else {
                None
            }
        };
        if let Some((old_lease, cur_lsn, dirty_wake, in_b, cd)) = noop_res {
            let _ = self.timers.cancel(old_lease);
            let eff_lsn = if cd && !in_b {
                self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
            } else {
                cur_lsn
            };
            if dirty_wake && !in_b {
                self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
            }
            return Ok((eff_lsn, false));
        }

        let mut req_flags = encode_wft_delta_flags(now_ms, wft_started_ms);
        if same_turn_cont {
            req_flags |= REC_FLAG_SAME_TURN_CONT;
        }
        let mut req_buf = [0u8; 28];
        req_buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        req_buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        req_buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        req_buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        let req_lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_CANCEL_REQUESTED,
            req_flags,
            now_ms,
            &req_buf,
        )?;

        let (old_lease, chunk_idx, req_seq, immediate_unleased_cancel, dirty_wake, in_batch, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_b = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_b;
            let old = if in_b {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = req_lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityCancelRequested);

            let c = slot.extra_act_count as usize;
            let mut imm_cancel = false;
            if let Some(k) = (0..c).find(|&i| slot.extra_act_ids[i] == activity_id) {
                if (slot.extra_act_leased[k] & ACT_STATE_MASK) == ACT_STATE_LEASED {
                    slot.extra_act_leased[k] |= ACT_FLAG_CANCEL_REQUESTED;
                } else {
                    imm_cancel = true;
                }
            }
            let (dw, cd) = if imm_cancel {
                if !in_b {
                    slot.dirty_wft_wakeup = false;
                }
                (true, false)
            } else if !in_b && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_b, false)
            };
            (old, slot.dag_head_chunk_idx, seq, imm_cancel, dw, in_b, cd)
        };
        let _ = self.timers.cancel(old_lease);

        let req_aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let req_entry = HotStepEntry::from_payload_with_aux(
            req_seq,
            FusedStepKind::ActivityCancelRequested,
            activity_id,
            req_aux,
            &[],
            None,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(req_lsn);
        self.dag
            .append_step(chunk_idx, req_entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if !immediate_unleased_cancel {
            let eff_lsn = if consumed_dirty && !in_batch {
                self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
            } else {
                req_lsn
            };
            if dirty_wake && !in_batch {
                self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
            }
            return Ok((eff_lsn, false));
        }
        if in_batch {
            // Defer `ActivityCanceled` emission until `finish_multi_cmd_batch` so all commands
            // in `req.commands` remain contiguous under one `WorkflowTaskCompleted`!
            return Ok((req_lsn, true));
        }

        let (final_att, act_th, dl_idx, was_started, no_more_unleased, was_in_act_q, c_seq) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (att, th, dl, ws) = slot.remove_pending_activity_full(activity_id);
            let no_more = !slot.has_unleased_activity();
            let was_q = slot.in_act_ready_queue;
            let s = slot.alloc_step_seq(FusedStepKind::ActivityCanceled);
            slot.status = ExecutionStatus::WorkflowTurnReady;
            (att, th, dl, ws, no_more, was_q, s)
        };
        let _ = self.timers.cancel(act_th);
        if dl_idx != NO_DL_SLOT {
            let _ = self.act_deadlines.remove(dl_idx as u32);
        }
        if no_more_unleased && was_in_act_q {
            self.unlink_act_ready(slot_idx, true);
            if let Some(s) = self.executions.get_mut(slot_idx) {
                s.in_act_ready_queue = false;
            }
        }

        let mut c_buf = [0u8; 32];
        c_buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        c_buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        c_buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        c_buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        c_buf[28..32].copy_from_slice(&0u32.to_le_bytes());
        let mut c_flags = (final_att.clamp(1, 63) as u16) << 8;
        if was_started {
            c_flags |= REC_FLAG_ACT_WAS_STARTED;
        }
        let c_lsn =
            self.stage_wal_record_at(driver, WAL_REC_ACTIVITY_CANCELED, c_flags, now_ms, &c_buf)?;
        if let Some(s) = self.executions.get_mut(slot_idx) {
            s.pending_commit_lsn = c_lsn;
        }
        let c_aux = final_att
            | if was_started {
                STEP_AUX_ACT_WAS_STARTED
            } else {
                0
            };
        let c_entry = HotStepEntry::from_payload_with_aux(
            c_seq,
            FusedStepKind::ActivityCanceled,
            activity_id,
            c_aux,
            &[],
            None,
        )
        .with_ts(now_ms)
        .with_lsn(c_lsn);
        self.dag
            .append_step(chunk_idx, c_entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
        self.enqueue_on_quorum(c_lsn, slot_idx, true, false);
        Ok((c_lsn, true))
    }

    /// Record worker-acknowledged activity cancellation (`RespondActivityTaskCanceled`).
    pub fn cancel_activity_task<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        details_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if now_ms > self.timers.cursor_ms() {
            let _ = self.tick_timers_internal(driver, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal()
                || slot.status == ExecutionStatus::Pruned
                || !slot.has_leased_activity(activity_id)
            {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "activity task not found or already closed",
                ));
            }
        }

        let act_started_ms = self.active_leased_activity_started_ms(slot_idx, activity_id, now_ms);
        let (cas_ticket, rec_flags) = self.prepare_payload(driver, details_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            details_payload.len()
        };
        let mut buf = [0u8; 40 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(details_payload);
        }

        let cur_att = self
            .get_execution(&key)
            .map(|s| s.current_attempt_for_activity(activity_id))
            .unwrap_or(1)
            .clamp(1, 63) as u16;
        let mut wal_flags = rec_flags | REC_FLAG_ACT_WAS_STARTED | (cur_att << 8);
        let mut total_len = 32 + body_len;
        if act_started_ms > 0 {
            wal_flags |= REC_FLAG_HAS_ACT_STARTED_TS;
            buf[total_len..total_len + 8].copy_from_slice(&act_started_ms.to_le_bytes());
            total_len += 8;
        }
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_CANCELED,
            wal_flags,
            now_ms,
            &buf[..total_len],
        )?;

        let (act_timer, dl_idx, chunk_idx, step_seq, final_attempt, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let (final_att, act_th, dl, _) = slot.remove_pending_activity_full(activity_id);
            let wake_now = if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::ActivityCanceled);
            (
                act_th,
                dl,
                slot.dag_head_chunk_idx,
                seq,
                final_att,
                wake_now,
            )
        };
        let _ = self.timers.cancel(act_timer);
        if dl_idx != NO_DL_SLOT {
            let _ = self.act_deadlines.remove(dl_idx as u32);
        }

        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::ActivityCanceled,
            activity_id,
            final_attempt | STEP_AUX_ACT_WAS_STARTED,
            details_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(act_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Whether a step at or after `from_seq` closed `activity_id`.
    fn activity_closed_since(&self, head_chunk_idx: u32, from_seq: u32, activity_id: u32) -> bool {
        let mut closed = false;
        self.dag.visit_lineage_steps(head_chunk_idx, |_, step| {
            closed |= step.step_seq >= from_seq
                && step.activity_or_timer_id == activity_id
                && matches!(
                    step.kind,
                    FusedStepKind::ActivityCompleted
                        | FusedStepKind::ActivityFailed
                        | FusedStepKind::ActivityTimedOut
                        | FusedStepKind::ActivityCanceled
                );
        });
        closed
    }

    /// Record a sequenced command inside a workflow turn (`ChildWorkflowInitiated` or `CancelExternalInitiated`).
    #[allow(clippy::too_many_arguments)]
    pub fn record_seq_command_in_turn<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        seq_id: u32,
        payload: &[u8],
        same_turn_cont: bool,
        wal_kind: u16,
        step_kind: FusedStepKind,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        let (cas_ticket, mut rec_flags) = self.prepare_payload(driver, payload)?;
        if same_turn_cont {
            rec_flags |= REC_FLAG_SAME_TURN_CONT;
        }
        rec_flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            payload.len()
        };

        let mut buf = [0u8; 32 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&seq_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(payload);
        }

        let lsn =
            self.stage_wal_record_at(driver, wal_kind, rec_flags, now_ms, &buf[..32 + body_len])?;
        let (old_lease, chunk_idx, step_seq, wake_wf, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_batch = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_batch;
            let old = if in_batch {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            let (req_wf, cd) = if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                (false, false)
            } else if !in_batch && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_batch, false)
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(step_kind);
            (old, slot.dag_head_chunk_idx, seq, req_wf, cd)
        };
        let _ = self.timers.cancel(old_lease);

        let aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            step_kind,
            seq_id,
            aux,
            payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        if wake_wf {
            self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
        }
        Ok(eff_lsn)
    }

    /// Record an asynchronous child/external callback (`ChildWorkflowStarted`, `ChildWorkflowCompleted`,
    /// `ChildWorkflowFailed`, `ChildWorkflowCanceled`, `ChildWorkflowTerminated`, `ExternalWorkflowCancelRequested`)
    /// and wake the parent workflow for its next turn!
    #[allow(clippy::too_many_arguments)]
    pub fn record_external_seq_event<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        seq_id: u32,
        payload: &[u8],
        wal_kind: u16,
        step_kind: FusedStepKind,
        now_ms: u64,
    ) -> io::Result<u64> {
        if self.lookup_slot_idx(&key).is_none() && self.cold.contains(&key) {
            self.wake_workflow_from_cold(driver, key, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "parent execution not found"))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "parent execution already closed",
                ));
            }
        }

        let (cas_ticket, rec_flags) = self.prepare_payload(driver, payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            payload.len()
        };
        let mut buf = [0u8; 32 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&seq_id.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(payload);
        }

        let lsn =
            self.stage_wal_record_at(driver, wal_kind, rec_flags, now_ms, &buf[..32 + body_len])?;
        let (chunk_idx, step_seq, wake_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let wn = if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(step_kind);
            (slot.dag_head_chunk_idx, seq, wn)
        };
        let entry = HotStepEntry::from_payload(step_seq, step_kind, seq_id, payload, cas_ticket)
            .with_ts(now_ms)
            .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
        if wake_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Deliver an external Signal (`SignalWorkflowExecution`) durably into the workflow's WAL + DAG,
    /// waking `await workflow.wait_condition(...)` while preserving any armed `user_sleep_timer`!
    pub fn signal_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        signal_seq: u32,
        signal_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if self.lookup_slot_idx(&key).is_none() && self.cold.contains(&key) {
            self.wake_workflow_from_cold(driver, key, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            if self.cfg.max_hot_steps >= 2048
                && s.next_step_seq >= (self.cfg.max_hot_steps / 4).clamp(512, 32_768)
            {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "workflow history step limit reached; call continue_as_new",
                ));
            }
        }

        let (cas_ticket, rec_flags) = self.prepare_payload_admission(driver, signal_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            signal_payload.len()
        };

        let mut buf = [0u8; 32 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&signal_seq.to_le_bytes());
        buf[28..32].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[32..72].copy_from_slice(&t.to_bytes());
        } else {
            buf[32..32 + body_len].copy_from_slice(signal_payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_WORKFLOW_SIGNALED,
            rec_flags,
            now_ms,
            &buf[..32 + body_len],
        )?;

        let (chunk_idx, step_seq, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let wake_now = if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                false
            } else if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::WorkflowSignaled);
            (slot.dag_head_chunk_idx, seq, wake_now)
        };

        let entry = HotStepEntry::from_payload(
            step_seq,
            FusedStepKind::WorkflowSignaled,
            signal_seq,
            signal_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    /// Complete a workflow turn by starting a durable user timer (`workflow.sleep(duration_ms)`).
    pub fn complete_turn_start_timer<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        timer_id: u32,
        duration_ms: u64,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.complete_turn_start_timer_ext(driver, key, timer_id, duration_ms, false, now_ms)
    }

    pub fn complete_turn_start_timer_ext<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        timer_id: u32,
        duration_ms: u64,
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        let mut replacing_existing_timer = false;
        let mut frees_wft_lease = false;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            frees_wft_lease = !s.in_multi_cmd_batch && s.active_timer.is_some();
            if let Some(pos) = s.user_timer_ids[..s.user_timer_count as usize]
                .iter()
                .position(|&id| id == timer_id)
            {
                replacing_existing_timer = s.user_timer_handles[pos].is_some();
            } else if (s.user_timer_count as usize) >= MAX_USER_TIMERS_PER_EXEC {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "maximum concurrent user timers per workflow execution exceeded (32)",
                ));
            }
        }
        if !replacing_existing_timer
            && !frees_wft_lease
            && self.timers.available_timers() == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "timer wheel capacity exhausted",
            ));
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        let mut rec = [0u8; 36];
        rec[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        rec[24..28].copy_from_slice(&timer_id.to_le_bytes());
        rec[28..36].copy_from_slice(&duration_ms.to_le_bytes());

        let mut flags = if same_turn_cont {
            REC_FLAG_SAME_TURN_CONT
        } else {
            0
        };
        flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let lsn =
            self.stage_wal_record_at(driver, WAL_REC_TURN_START_TIMER, flags, now_ms, &rec)?;

        let (old_lease_timer, chunk_idx, step_seq, wake_wf_too, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_batch = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_batch;
            let old = if in_batch {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            let (wake_wf, cd) = if !in_batch && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_batch, false)
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::TimerStarted);
            (old, slot.dag_head_chunk_idx, seq, wake_wf, cd)
        };
        let _ = self.timers.cancel(old_lease_timer);

        let dur_u32 = (duration_ms.min(0x3FFF_FFFF) as u32)
            | if same_turn_cont {
                STEP_AUX_SAME_TURN_CONT
            } else {
                0
            };
        let dur_le = duration_ms.to_le_bytes();
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::TimerStarted,
            timer_id,
            dur_u32,
            &dur_le,
            None,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if replacing_existing_timer {
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                let prev_same_id = slot.remove_user_timer(timer_id);
                let _ = self.timers.cancel(prev_same_id);
            }
        }
        let deadline = self.timers.cursor_ms().max(now_ms).saturating_add(duration_ms);
        let sleep_timer = self
            .timers
            .schedule_for_key(deadline, slot_idx, key, timer_id, TimerKind::UserSleep)
            .unwrap_or(TimerHandle::NONE);
        if let Some(slot) = self.executions.get_mut(slot_idx) {
            let prev_same_id = slot.upsert_user_timer(timer_id, sleep_timer);
            let _ = self.timers.cancel(prev_same_id);
        }
        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        if wake_wf_too {
            self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
        }
        Ok(eff_lsn)
    }

    /// Cancel an armed user sleep timer (`COMMAND_TYPE_CANCEL_TIMER` from `asyncio.wait_for`),
    /// canceling ONLY `timer_id` in O(1) while leaving any sibling timers armed!
    pub fn cancel_user_timer<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        timer_id: u32,
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        let mut rec = [0u8; 28];
        rec[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        rec[24..28].copy_from_slice(&timer_id.to_le_bytes());

        let mut flags = if same_turn_cont {
            REC_FLAG_SAME_TURN_CONT
        } else {
            0
        };
        flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let lsn =
            self.stage_wal_record_at(driver, WAL_REC_TIMER_CANCELED, flags, now_ms, &rec)?;

        let (old_lease_timer, sleep_timer, chunk_idx, step_seq, wake_wf_too, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_batch = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_batch;
            let sleep_t = slot.remove_user_timer(timer_id);
            let old_lease = if in_batch {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            let (wake_wf, cd) = if !in_batch && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_batch, false)
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::TimerCanceled);
            (old_lease, sleep_t, slot.dag_head_chunk_idx, seq, wake_wf, cd)
        };
        let _ = self.timers.cancel(old_lease_timer);
        let _ = self.timers.cancel(sleep_timer);

        let aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            FusedStepKind::TimerCanceled,
            timer_id,
            aux,
            &[],
            None,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        if wake_wf_too {
            self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
        }
        Ok(eff_lsn)
    }

    /// Commit an intermediate zero-command workflow turn (`RespondWorkflowTaskCompleted(commands=[])`).
    pub fn finish_workflow_turn_no_commands<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        now_ms: u64,
    ) -> io::Result<(u64, bool)> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
            if self.cfg.max_hot_steps >= 2048
                && s.next_step_seq >= (self.cfg.max_hot_steps / 4).clamp(512, 32_768)
            {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "workflow history step limit reached; call continue_as_new",
                ));
            }
        }
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, false, now_ms);

        let mut rec = [0u8; 24];
        rec[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        let flags = encode_wft_delta_flags(now_ms, wft_started_ms);
        let lsn = self.stage_wal_record_at(driver, WAL_REC_TURN_EMPTY, flags, now_ms, &rec)?;

        let (old_lease, chunk_idx, step_seq, requeue_wf, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            slot.active_timer = TimerHandle::NONE;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            slot.last_completed_wft_started_ms = wft_started_ms;
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::WorkflowTaskEmpty);
            let (req_wf, cd) = if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                (false, false)
            } else if slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            };
            (old, slot.dag_head_chunk_idx, seq, req_wf, cd)
        };
        let _ = self.timers.cancel(old_lease);

        let entry = HotStepEntry::from_payload(
            step_seq,
            FusedStepKind::WorkflowTaskEmpty,
            0,
            &[],
            None,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        if requeue_wf {
            self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
        }
        Ok((eff_lsn, requeue_wf))
    }

    /// Complete a workflow execution terminally.
    pub fn complete_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        result_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        self.complete_workflow_ext(driver, key, result_payload, false, now_ms)
    }

    pub fn complete_workflow_ext<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        result_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.finish_workflow_terminal_inner(
            driver,
            key,
            result_payload,
            same_turn_cont,
            ExecutionStatus::Completed,
            WAL_REC_WORKFLOW_COMPLETED,
            FusedStepKind::WorkflowCompleted,
            now_ms,
        )
    }

    pub fn fail_workflow_ext<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        failure_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.finish_workflow_terminal_inner(
            driver,
            key,
            failure_payload,
            same_turn_cont,
            ExecutionStatus::Failed,
            WAL_REC_WORKFLOW_FAILED,
            FusedStepKind::WorkflowFailed,
            now_ms,
        )
    }

    pub fn cancel_workflow_ext<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        details_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.finish_workflow_terminal_inner(
            driver,
            key,
            details_payload,
            same_turn_cont,
            ExecutionStatus::Canceled,
            WAL_REC_WORKFLOW_CANCELED,
            FusedStepKind::WorkflowCanceled,
            now_ms,
        )
    }

    pub fn continue_as_new_ext<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        can_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.finish_workflow_terminal_inner(
            driver,
            key,
            can_payload,
            same_turn_cont,
            ExecutionStatus::ContinuedAsNew,
            WAL_REC_WORKFLOW_CONTINUED_AS_NEW,
            FusedStepKind::WorkflowContinuedAsNew,
            now_ms,
        )
    }

    /// Terminate an open workflow externally (`TerminateWorkflowExecution` or `TERMINATE_EXISTING`),
    /// recording `WAL_REC_WORKFLOW_TERMINATED` -> `EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED` without
    /// synthesizing a `WorkflowTaskCompleted` wrapper!
    pub fn terminate_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        term_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if self.lookup_slot_idx(&key).is_none() && self.cold.contains(&key) {
            self.wake_workflow_from_cold(driver, key, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }

        let (cas_ticket, rec_flags) = self.prepare_payload(driver, term_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            term_payload.len()
        };
        let mut buf = [0u8; 28 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[28..68].copy_from_slice(&t.to_bytes());
        } else {
            buf[28..28 + body_len].copy_from_slice(term_payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_WORKFLOW_TERMINATED,
            rec_flags,
            now_ms,
            &buf[..28 + body_len],
        )?;

        let (old_timer, act_timers, act_dls, act_cnt, was_wf_q, was_act_q, chunk_idx, step_seq) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            let ats = std::mem::replace(
                &mut slot.extra_act_timers,
                SmallBuf::filled(TimerHandle::NONE),
            );
            let adls = std::mem::replace(
                &mut slot.extra_act_dl_idx,
                SmallBuf::filled(NO_DL_SLOT),
            );
            let ac = slot.extra_act_count as usize;
            let wf_q = slot.in_wf_ready_queue;
            let act_q = slot.in_act_ready_queue;
            slot.in_wf_ready_queue = false;
            slot.in_act_ready_queue = false;
            slot.active_timer = TimerHandle::NONE;
            slot.cancel_all_user_timers(&mut self.timers);
            slot.extra_act_ids = SmallBuf::filled(0);
            slot.extra_act_attempts = SmallBuf::filled(0);
            slot.extra_act_leased = SmallBuf::filled(ACT_STATE_QUEUED);
            slot.pending_activity_id = 0;
            slot.pending_activity_type_hash = 0;
            slot.activity_attempt = 0;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            slot.activity_task_leased = false;
            slot.extra_act_count = 0;
            slot.dirty_wft_wakeup = false;
            slot.status = ExecutionStatus::Terminated;
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::WorkflowTerminated);
            (
                old,
                ats,
                adls,
                ac,
                wf_q,
                act_q,
                slot.dag_head_chunk_idx,
                seq,
            )
        };
        self.unlink_wf_ready(slot_idx, was_wf_q);
        self.unlink_act_ready(slot_idx, was_act_q);
        let _ = self.timers.cancel(old_timer);
        for k in 0..act_cnt {
            let _ = self.timers.cancel(act_timers[k]);
            if act_dls[k] != NO_DL_SLOT {
                let _ = self.act_deadlines.remove(act_dls[k] as u32);
            }
        }

        let entry = HotStepEntry::from_payload(
            step_seq,
            FusedStepKind::WorkflowTerminated,
            0,
            term_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
        self.term_lru.push(&mut self.executions, slot_idx);
        Ok(lsn)
    }

    /// Close a running workflow when `workflow_run_timeout` or `workflow_execution_timeout`
    /// expires, recording `WAL_REC_WORKFLOW_TIMED_OUT` -> `EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT`.
    pub fn timeout_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        timeout_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if self.lookup_slot_idx(&key).is_none() && self.cold.contains(&key) {
            self.wake_workflow_from_cold(driver, key, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        {
            let slot = self.executions.get(slot_idx).unwrap();
            if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }

        let (cas_ticket, rec_flags) = self.prepare_payload(driver, timeout_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            timeout_payload.len()
        };
        let mut buf = [0u8; 28 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[28..68].copy_from_slice(&t.to_bytes());
        } else {
            buf[28..28 + body_len].copy_from_slice(timeout_payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_WORKFLOW_TIMED_OUT,
            rec_flags,
            now_ms,
            &buf[..28 + body_len],
        )?;

        let (old_timer, act_timers, act_dls, act_cnt, was_wf_q, was_act_q, chunk_idx, step_seq) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            let ats = std::mem::replace(
                &mut slot.extra_act_timers,
                SmallBuf::filled(TimerHandle::NONE),
            );
            let adls = std::mem::replace(
                &mut slot.extra_act_dl_idx,
                SmallBuf::filled(NO_DL_SLOT),
            );
            let ac = slot.extra_act_count as usize;
            let wf_q = slot.in_wf_ready_queue;
            let act_q = slot.in_act_ready_queue;
            slot.in_wf_ready_queue = false;
            slot.in_act_ready_queue = false;
            slot.active_timer = TimerHandle::NONE;
            slot.cancel_all_user_timers(&mut self.timers);
            slot.extra_act_ids = SmallBuf::filled(0);
            slot.extra_act_attempts = SmallBuf::filled(0);
            slot.extra_act_leased = SmallBuf::filled(ACT_STATE_QUEUED);
            slot.pending_activity_id = 0;
            slot.pending_activity_type_hash = 0;
            slot.activity_attempt = 0;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            slot.activity_task_leased = false;
            slot.extra_act_count = 0;
            slot.dirty_wft_wakeup = false;
            slot.status = ExecutionStatus::TimedOut;
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::WorkflowTimedOut);
            (
                old,
                ats,
                adls,
                ac,
                wf_q,
                act_q,
                slot.dag_head_chunk_idx,
                seq,
            )
        };
        self.unlink_wf_ready(slot_idx, was_wf_q);
        self.unlink_act_ready(slot_idx, was_act_q);
        let _ = self.timers.cancel(old_timer);
        for k in 0..act_cnt {
            let _ = self.timers.cancel(act_timers[k]);
            if act_dls[k] != NO_DL_SLOT {
                let _ = self.act_deadlines.remove(act_dls[k] as u32);
            }
        }

        let entry = HotStepEntry::from_payload(
            step_seq,
            FusedStepKind::WorkflowTimedOut,
            0,
            timeout_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
        self.term_lru.push(&mut self.executions, slot_idx);
        Ok(lsn)
    }

    /// Record a deterministic search-attribute upsert (`COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES`
    /// -> `EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES`, e.g. `TemporalChangeVersion` from `workflow.patched`).
    pub fn upsert_search_attributes_in_turn<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        sa_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.record_in_turn_generic(
            driver,
            key,
            sa_payload,
            same_turn_cont,
            WAL_REC_UPSERT_SEARCH_ATTRIBUTES,
            FusedStepKind::UpsertSearchAttributes,
            now_ms,
        )
    }

    /// Record a deterministic version/side-effect marker (`COMMAND_TYPE_RECORD_MARKER` ->
    /// `EVENT_TYPE_MARKER_RECORDED`, e.g. `workflow.patched("v2")`) inside the current workflow turn!
    pub fn record_marker_in_turn<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        marker_payload: &[u8],
        same_turn_cont: bool,
        now_ms: u64,
    ) -> io::Result<u64> {
        self.record_in_turn_generic(
            driver,
            key,
            marker_payload,
            same_turn_cont,
            WAL_REC_MARKER_RECORDED,
            FusedStepKind::MarkerRecorded,
            now_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_in_turn_generic<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        payload: &[u8],
        same_turn_cont: bool,
        wal_kind: u16,
        step_kind: FusedStepKind,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        let (cas_ticket, mut rec_flags) = self.prepare_payload(driver, payload)?;
        if same_turn_cont {
            rec_flags |= REC_FLAG_SAME_TURN_CONT;
        }
        rec_flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            payload.len()
        };

        let mut buf = [0u8; 28 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[28..68].copy_from_slice(&t.to_bytes());
        } else {
            buf[28..28 + body_len].copy_from_slice(payload);
        }

        let lsn =
            self.stage_wal_record_at(driver, wal_kind, rec_flags, now_ms, &buf[..28 + body_len])?;

        let (old_lease, chunk_idx, step_seq, wake_wf, consumed_dirty) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let in_batch = slot.in_multi_cmd_batch;
            slot.batch_has_step = in_batch;
            let old = if in_batch {
                TimerHandle::NONE
            } else {
                let o = slot.active_timer;
                slot.active_timer = TimerHandle::NONE;
                slot.workflow_task_leased = false;
                slot.leased_wft_started_ms = 0;
                o
            };
            slot.last_completed_wft_started_ms = wft_started_ms;
            let (req_wf, cd) = if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                (false, false)
            } else if !in_batch && slot.dirty_wft_wakeup {
                slot.dirty_wft_wakeup = false;
                slot.status = ExecutionStatus::WorkflowTurnReady;
                (true, true)
            } else if slot.status != ExecutionStatus::WorkflowTurnReady || !same_turn_cont {
                slot.status = ExecutionStatus::WaitingActivity;
                (false, false)
            } else {
                (!in_batch, false)
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(step_kind);
            (old, slot.dag_head_chunk_idx, seq, req_wf, cd)
        };
        let _ = self.timers.cancel(old_lease);

        let aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            step_kind,
            0,
            aux,
            payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        let eff_lsn = if consumed_dirty {
            self.emit_dirty_wft_wakeup_record(driver, slot_idx, key, now_ms)?
        } else {
            lsn
        };
        if wake_wf {
            self.enqueue_on_quorum(eff_lsn, slot_idx, true, false);
        }
        Ok(eff_lsn)
    }

    /// Record an external cancellation request (`RequestCancelWorkflowExecution` ->
    /// `EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED`), waking the workflow to raise `CancelledError`!
    pub fn request_cancel_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        cause_payload: &[u8],
        now_ms: u64,
    ) -> io::Result<u64> {
        if self.lookup_slot_idx(&key).is_none() && self.cold.contains(&key) {
            self.wake_workflow_from_cold(driver, key, now_ms)?;
        }
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }

        let (cas_ticket, rec_flags) = self.prepare_payload(driver, cause_payload)?;
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            cause_payload.len()
        };

        let mut buf = [0u8; 28 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[28..68].copy_from_slice(&t.to_bytes());
        } else {
            buf[28..28 + body_len].copy_from_slice(cause_payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_WORKFLOW_CANCEL_REQUESTED,
            rec_flags,
            now_ms,
            &buf[..28 + body_len],
        )?;

        let (chunk_idx, step_seq, wake_wf_now) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let wake_now = if slot.status.is_terminal() || slot.status == ExecutionStatus::Pruned {
                false
            } else if slot.workflow_task_leased {
                slot.dirty_wft_wakeup = true;
                false
            } else {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                true
            };
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(FusedStepKind::WorkflowCancelRequested);
            (slot.dag_head_chunk_idx, seq, wake_now)
        };

        let entry = HotStepEntry::from_payload(
            step_seq,
            FusedStepKind::WorkflowCancelRequested,
            0,
            cause_payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;

        if wake_wf_now {
            self.enqueue_on_quorum(lsn, slot_idx, true, false);
        }
        Ok(lsn)
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_workflow_terminal_inner<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        payload: &[u8],
        same_turn_cont: bool,
        term_status: ExecutionStatus,
        wal_kind: u16,
        step_kind: FusedStepKind,
        now_ms: u64,
    ) -> io::Result<u64> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, ExecutionRefusal::NotFound))?;
        if let Some(s) = self.executions.get(slot_idx) {
            if s.status.is_terminal() || s.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    ExecutionRefusal::Closed,
                ));
            }
        }
        let same_turn_cont = self.effective_same_turn_cont(slot_idx, same_turn_cont);
        let wft_started_ms = self.resolve_turn_wft_started_ms(slot_idx, same_turn_cont, now_ms);

        let (cas_ticket, mut rec_flags) = self.prepare_payload(driver, payload)?;
        if same_turn_cont {
            rec_flags |= REC_FLAG_SAME_TURN_CONT;
        }
        rec_flags |= encode_wft_delta_flags(now_ms, wft_started_ms);
        let body_len = if cas_ticket.is_some() {
            40
        } else {
            payload.len()
        };

        let mut buf = [0u8; 28 + MAX_INLINE_PAYLOAD_BYTES];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&(body_len as u32).to_le_bytes());
        if let Some(t) = cas_ticket {
            buf[28..68].copy_from_slice(&t.to_bytes());
        } else {
            buf[28..28 + body_len].copy_from_slice(payload);
        }

        let lsn = self.stage_wal_record_at(
            driver,
            wal_kind,
            rec_flags,
            now_ms,
            &buf[..28 + body_len],
        )?;

        let (old_timer, act_timers, act_dls, act_cnt, was_wf_q, was_act_q, chunk_idx, step_seq) = {
            let slot = self.executions.get_mut(slot_idx).unwrap();
            let old = slot.active_timer;
            let ats = std::mem::replace(
                &mut slot.extra_act_timers,
                SmallBuf::filled(TimerHandle::NONE),
            );
            let adls = std::mem::replace(
                &mut slot.extra_act_dl_idx,
                SmallBuf::filled(NO_DL_SLOT),
            );
            let ac = slot.extra_act_count as usize;
            let wf_q = slot.in_wf_ready_queue;
            let act_q = slot.in_act_ready_queue;
            slot.in_multi_cmd_batch = false;
            slot.batch_has_step = false;
            slot.in_wf_ready_queue = false;
            slot.in_act_ready_queue = false;
            slot.active_timer = TimerHandle::NONE;
            slot.cancel_all_user_timers(&mut self.timers);
            slot.extra_act_ids = SmallBuf::filled(0);
            slot.extra_act_attempts = SmallBuf::filled(0);
            slot.extra_act_leased = SmallBuf::filled(ACT_STATE_QUEUED);
            slot.pending_activity_id = 0;
            slot.pending_activity_type_hash = 0;
            slot.activity_attempt = 0;
            slot.workflow_task_leased = false;
            slot.leased_wft_started_ms = 0;
            slot.last_completed_wft_started_ms = wft_started_ms;
            slot.activity_task_leased = false;
            slot.extra_act_count = 0;
            slot.dirty_wft_wakeup = false;
            slot.status = term_status;
            slot.last_active_ms = now_ms;
            slot.pending_commit_lsn = lsn;
            let seq = slot.alloc_step_seq(step_kind);
            (
                old,
                ats,
                adls,
                ac,
                wf_q,
                act_q,
                slot.dag_head_chunk_idx,
                seq,
            )
        };
        self.unlink_wf_ready(slot_idx, was_wf_q);
        self.unlink_act_ready(slot_idx, was_act_q);
        let _ = self.timers.cancel(old_timer);
        for k in 0..act_cnt {
            let _ = self.timers.cancel(act_timers[k]);
            if act_dls[k] != NO_DL_SLOT {
                let _ = self.act_deadlines.remove(act_dls[k] as u32);
            }
        }

        let aux = if same_turn_cont {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let entry = HotStepEntry::from_payload_with_aux(
            step_seq,
            step_kind,
            0,
            aux,
            payload,
            cas_ticket,
        )
        .with_ts(now_ms)
        .with_wft_started(wft_started_ms)
        .with_lsn(lsn);
        self.dag
            .append_step(chunk_idx, entry)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "hot step slab full"))?;
        self.term_lru.push(&mut self.executions, slot_idx);
        Ok(lsn)
    }

    /// **Killer Wedge Primitive (`workflow.fork(N)`)**:
    /// Zero-copy branch `parent_key` into `out_new_branch_ids.len()` isolated parallel executions
    /// sharing the exact ancestor `DagChunkNode` prefix on the same CPU core in ~1–2 microseconds!
    ///
    /// Writes ONLY ONE compact 32-byte `WAL_REC_FORK_COMMITTED` frame regardless of `N`!
    pub fn fork_workflow<D: IoDriver>(
        &mut self,
        driver: &mut D,
        parent_key: ExecutionKey,
        first_branch_id: u32,
        now_ms: u64,
        out_new_branch_ids: &mut [u32],
    ) -> io::Result<u64> {
        self.fork_workflow_with_options(
            driver,
            parent_key,
            first_branch_id,
            false,
            now_ms,
            out_new_branch_ids,
        )
    }

    pub fn fork_workflow_with_options<D: IoDriver>(
        &mut self,
        driver: &mut D,
        parent_key: ExecutionKey,
        first_branch_id: u32,
        wake_sleeping_timers: bool,
        now_ms: u64,
        out_new_branch_ids: &mut [u32],
    ) -> io::Result<u64> {
        let n = out_new_branch_ids.len();
        if n == 0 || n > 128 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fork(N) supports 1..=128 branches per call",
            ));
        }
        if first_branch_id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fork(N) first_branch_id must be >= 1",
            ));
        }
        let Some(end_branch_id) = first_branch_id.checked_add(n as u32) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fork(N) branch_id range overflows u32",
            ));
        };

        if (n as u32) >= self.cfg.max_hot_executions {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fork(N) branch_count exceeds shard max_hot_executions capacity",
            ));
        }

        // Pre-validate parent existence & state and target branch non-existence BEFORE mutating state!
        if let Some(p_idx) = self.lookup_slot_idx(&parent_key) {
            let p_snap = self.executions.get(p_idx).unwrap().clone();
            if p_snap.status == ExecutionStatus::Pruned {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "parent workflow not found",
                ));
            }
            if p_snap.status.is_terminal() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot fork a terminal workflow execution",
                ));
            }
            if p_snap.workflow_task_leased {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot fork workflow while workflow task is leased",
                ));
            }
        } else if self.term_lru.get_archived(&parent_key).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot fork a terminal workflow execution",
            ));
        } else if !self.cold.contains(&parent_key) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "parent workflow not found",
            ));
        }

        for bid in first_branch_id..end_branch_id {
            let cand_key = ExecutionKey {
                namespace_id: parent_key.namespace_id,
                root_exec_id: parent_key.root_exec_id,
                branch_id: bid,
            };
            if self.lookup_slot_idx(&cand_key).is_some()
                || self.cold.contains(&cand_key)
                || self.term_lru.get_archived(&cand_key).is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "fork(N) target branch_id already exists",
                ));
            }
        }

        if self.lookup_slot_idx(&parent_key).is_none() && self.cold.contains(&parent_key) {
            self.wake_workflow_from_cold(driver, parent_key, now_ms)?;
        }

        let step_headroom = if wake_sleeping_timers {
            ((n as u32) * 16) + 16
        } else {
            ((n as u32) * 4) + 16
        };
        self.ensure_hot_headroom(
            (n as u32) + 2,
            (n as u32) + 2,
            step_headroom,
        );
        if self.executions.available() < (n as u32) {
            let need = n.saturating_sub(self.executions.available() as usize) + 2;
            let _ = self.try_evict_sleeping_to_cold_except(driver, need, Some(parent_key));
        }
        if self.executions.available() < (n as u32) {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "execution slab lacks capacity for fork(N)",
            ));
        }

        let parent_slot_idx = self
            .lookup_slot_idx(&parent_key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "parent workflow not found"))?;
        let parent_snapshot = self.executions.get(parent_slot_idx).unwrap().clone();
        if parent_snapshot.status == ExecutionStatus::Pruned {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "parent workflow not found",
            ));
        }
        if parent_snapshot.status.is_terminal() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot fork a terminal workflow execution",
            ));
        }
        if parent_snapshot.workflow_task_leased {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot fork workflow while workflow task is leased",
            ));
        }

        // Check if parent's current head chunk is an empty 0-step continuation chunk created by an
        // earlier fork at this exact step: if so, fork the `N` new branches directly off its
        // already-sealed ancestor `parent_slab_idx` so 2,000,000+ repeated forks at the same step
        // allocate `0` extra trunk continuation chunks!
        let (reuse_empty_cont, ancestor_to_fork, needed_child_chunks) = {
            let hc = self
                .dag
                .get_chunk(parent_snapshot.dag_head_chunk_idx)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing parent chunk"))?;
            if hc.step_count == 0 && hc.parent_slab_idx != INVALID_SLAB_IDX {
                (true, hc.parent_slab_idx, n)
            } else {
                (false, parent_snapshot.dag_head_chunk_idx, n + 1)
            }
        };
        if !self.dag.can_fork_chunk(ancestor_to_fork, needed_child_chunks) {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "DAG chunk slab or ref_count capacity exhausted during fork(N)",
            ));
        }

        // Preserve ordinary active timers/deadlines across `fork(N)` by default (`Issue #25`),
        // including when the parent is `WorkflowTurnReady` as well as `WaitingActivity` (`codex 64` / `claude 6.3`):
        // only synthesize `TimerFired` on forked children when the caller explicitly passes
        // `wake_sleeping_timers = true` as a fork barrier!
        let mut inherited_timers =
            SmallBuf::<(u32, u64, u64), 32, MAX_USER_TIMERS_PER_EXEC>::filled((0, 0, 0));
        let mut inherited_timer_cnt = 0usize;
        if matches!(
            parent_snapshot.status,
            ExecutionStatus::WaitingActivity | ExecutionStatus::WorkflowTurnReady
        ) && (wake_sleeping_timers || parent_snapshot.user_timer_count > 0)
        {
            self.dag.visit_lineage_steps(ancestor_to_fork, |_, st| match st.kind {
                FusedStepKind::TimerStarted => {
                    let tid = st.activity_or_timer_id;
                    let dur = st.timer_duration_ms();
                    let ts = st.timestamp_ms;
                    if let Some(existing) = inherited_timers[..inherited_timer_cnt]
                        .iter_mut()
                        .find(|e| e.0 == tid)
                    {
                        *existing = (tid, dur, ts);
                    } else if inherited_timer_cnt < MAX_USER_TIMERS_PER_EXEC {
                        inherited_timers[inherited_timer_cnt] = (tid, dur, ts);
                        inherited_timer_cnt += 1;
                    }
                }
                FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                    let tid = st.activity_or_timer_id;
                    if let Some(pos) = inherited_timers[..inherited_timer_cnt]
                        .iter()
                        .position(|e| e.0 == tid)
                    {
                        inherited_timers[pos] = inherited_timers[inherited_timer_cnt - 1];
                        inherited_timer_cnt -= 1;
                    }
                }
                _ => {}
            });
        }
        let act_cnt = parent_snapshot.extra_act_count as usize;
        let mut parent_dl_cnt = 0usize;
        let mut pending_acts_with_deadlines = 0usize;
        for k in 0..act_cnt {
            let p_dl_idx = parent_snapshot.extra_act_dl_idx[k];
            if p_dl_idx != NO_DL_SLOT {
                if let Some(d) = self.act_deadlines.get(p_dl_idx as u32) {
                    parent_dl_cnt += 1;
                    if d.schedule_to_start_ms > 0 || d.schedule_to_close_ms > 0 {
                        pending_acts_with_deadlines += 1;
                    }
                }
            }
        }
        if parent_dl_cnt > 0 {
            let req_dls = (n * parent_dl_cnt) as u32;
            if self.act_deadlines.available() < req_dls {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "activity deadline slab capacity exhausted during fork(N)",
                ));
            }
        }
        if wake_sleeping_timers && inherited_timer_cnt > 0 {
            let req_steps = (n * inherited_timer_cnt) as u32;
            if self.dag.steps_available() < req_steps {
                self.ensure_hot_headroom(0, 1, req_steps.saturating_add(16));
            }
            if self.dag.steps_available() < req_steps {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "DAG hot step slab full during fork(N)",
                ));
            }
        }
        let user_timers_per_child = if wake_sleeping_timers {
            0
        } else {
            inherited_timer_cnt
        };
        let timers_per_child = user_timers_per_child + pending_acts_with_deadlines;
        if timers_per_child > 0 {
            let req_timers = (n * timers_per_child) as u32;
            if self.timers.available_timers() < req_timers {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "timer wheel capacity exhausted during fork(N)",
                ));
            }
        }

        let mut rec = [0u8; 32];
        rec[0..4].copy_from_slice(&parent_key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&parent_key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&parent_key.branch_id.to_le_bytes());
        rec[24..28].copy_from_slice(&first_branch_id.to_le_bytes());
        rec[28..32].copy_from_slice(&(n as u32).to_le_bytes());

        let fork_flags = if wake_sleeping_timers {
            REC_FLAG_WAKE_FORK_TIMERS
        } else {
            0
        };
        let lsn =
            self.stage_wal_record_at(driver, WAL_REC_FORK_COMMITTED, fork_flags, now_ms, &rec)?;

        let mut child_chunks = [INVALID_SLAB_IDX; 129];
        if reuse_empty_cont {
            if !self.dag.fork_chunk(
                ancestor_to_fork,
                first_branch_id,
                0,
                lsn as u32,
                &mut child_chunks[1..n + 1],
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "DAG chunk slab full during fork(N)",
                ));
            }
        } else {
            if !self.dag.fork_chunk_with_trunk(
                ancestor_to_fork,
                parent_key.branch_id,
                first_branch_id,
                0,
                lsn as u32,
                &mut child_chunks[..n + 1],
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "DAG chunk slab full during fork(N)",
                ));
            }
            let parent_continuation_chunk = child_chunks[0];
            if let Some(p_slot) = self.executions.get_mut(parent_slot_idx) {
                p_slot.dag_head_chunk_idx = parent_continuation_chunk;
            }
            let _ = self
                .dag
                .release_branch_chain_single_ref_adjust(ancestor_to_fork);
        }

        let min_wheel_deadline = self.timers.cursor_ms().saturating_add(1);
        for i in 0..n {
            let branch_id = first_branch_id + (i as u32);
            out_new_branch_ids[i] = branch_id;
            let child_key = ExecutionKey {
                namespace_id: parent_key.namespace_id,
                root_exec_id: parent_key.root_exec_id,
                branch_id,
            };
            let mut child_next_seq = parent_snapshot.next_step_seq;
            let child_ready_now = if wake_sleeping_timers && inherited_timer_cnt > 0 {
                for &(tid, _, _) in &inherited_timers[..inherited_timer_cnt] {
                    let _ = self.dag.append_step(
                        child_chunks[i + 1],
                        HotStepEntry::from_payload(
                            child_next_seq,
                            FusedStepKind::TimerFired,
                            tid,
                            &[],
                            None,
                        )
                        .with_ts(now_ms)
                        .with_lsn(lsn),
                    );
                    child_next_seq += 1;
                }
                true
            } else {
                parent_snapshot.status == ExecutionStatus::WorkflowTurnReady
            };

            let mut child_slot = ExecutionSlot::new_ready(
                child_key,
                parent_snapshot.workflow_type_hash,
                child_chunks[i + 1],
                child_next_seq,
                now_ms,
                lsn,
            );
            child_slot.billable_step_count = parent_snapshot.billable_step_count;
            child_slot.wf_tq_hash = parent_snapshot.wf_tq_hash;
            if act_cnt > 0 {
                child_slot.act_tq_hash = parent_snapshot.act_tq_hash;
                child_slot.act_tq_dirty = parent_snapshot.act_tq_dirty;
            }
            if !child_ready_now {
                child_slot.status = ExecutionStatus::WaitingActivity;
            }
            let child_slot_idx = self.executions.insert(child_slot).unwrap();
            self.insert_exec_index(child_key, child_slot_idx);

            if !wake_sleeping_timers && inherited_timer_cnt > 0 {
                for &(tid, dur_ms, start_ts) in &inherited_timers[..inherited_timer_cnt] {
                    let raw_due = if start_ts > 0 {
                        start_ts.saturating_add(dur_ms)
                    } else {
                        now_ms.saturating_add(dur_ms.max(10))
                    };
                    let th = self
                        .timers
                        .schedule_for_key(
                            raw_due.max(min_wheel_deadline),
                            child_slot_idx,
                            child_key,
                            tid,
                            TimerKind::UserSleep,
                        )
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::OutOfMemory,
                                "timer wheel capacity exhausted during fork(N)",
                            )
                        })?;
                    if let Some(s) = self.executions.get_mut(child_slot_idx) {
                        let prev = s.upsert_user_timer(tid, th);
                        let _ = self.timers.cancel(prev);
                    }
                }
            }
            if act_cnt > 0 {
                for k in 0..act_cnt {
                    let act_id = parent_snapshot.extra_act_ids[k];
                    let cancel_bit = parent_snapshot.extra_act_leased[k] & ACT_FLAG_CANCEL_REQUESTED;
                    let p_dl_idx = parent_snapshot.extra_act_dl_idx[k];
                    let parent_dl_opt = (p_dl_idx != NO_DL_SLOT)
                        .then(|| self.act_deadlines.get(p_dl_idx as u32).copied())
                        .flatten();
                    let (type_hash, child_dl_idx, queue_timer) = if let Some(mut d) = parent_dl_opt
                    {
                        d.scheduled_at_ms = now_ms;
                        d.attempt_queued_at_ms = now_ms;
                        d.current_attempt_started_ms = 0;
                        d.last_heartbeat_ms = 0;
                        d.retry_due_ms = 0;
                        d.last_timeout_type = 0;
                        let q_due_opt = Self::queue_deadline_for(&d);
                        let th = d.type_hash;
                        let c_dl_idx = self
                            .act_deadlines
                            .insert(d)
                            .map(|x| if x < (NO_DL_SLOT as u32) { x as u16 } else { NO_DL_SLOT })
                            .unwrap_or(NO_DL_SLOT);
                        let q_timer = if let Some(q_due) = q_due_opt {
                            self.timers
                                .schedule_for_key(
                                    q_due.max(min_wheel_deadline),
                                    child_slot_idx,
                                    child_key,
                                    act_id,
                                    TimerKind::ActivityTimeout,
                                )
                                .unwrap_or(TimerHandle::NONE)
                        } else {
                            TimerHandle::NONE
                        };
                        (th, c_dl_idx, q_timer)
                    } else {
                        (
                            parent_snapshot.pending_activity_type_hash,
                            NO_DL_SLOT,
                            TimerHandle::NONE,
                        )
                    };
                    if let Some(s) = self.executions.get_mut(child_slot_idx) {
                        s.push_pending_activity_full(act_id, type_hash, queue_timer, child_dl_idx);
                        if cancel_bit != 0 {
                            let pos = (s.extra_act_count as usize).saturating_sub(1);
                            if pos < (s.extra_act_count as usize) && s.extra_act_ids[pos] == act_id
                            {
                                s.extra_act_leased[pos] = cancel_bit | ACT_STATE_QUEUED;
                            }
                        }
                    }
                }
            }
            let child_has_pending_acts = act_cnt > 0;
            if child_ready_now || child_has_pending_acts {
                self.enqueue_on_quorum(
                    lsn,
                    child_slot_idx,
                    child_ready_now,
                    child_has_pending_acts,
                );
            }
        }

        Ok(lsn)
    }

    /// Prune a losing speculative branch in O(1), reclaiming its `ExecutionSlot`, canceling any
    /// active timer, and decrementing `DagChunkNode::ref_count` without touching shared ancestors!
    pub fn prune_branch<D: IoDriver>(
        &mut self,
        driver: &mut D,
        branch_key: ExecutionKey,
    ) -> io::Result<u64> {
        if let Some(slot_idx) = self.remove_exec_index(&branch_key) {
            let mut removed = self.executions.remove(slot_idx).unwrap();
            self.term_lru
                .unlink(&mut self.executions, slot_idx, removed.in_term_lru);
            self.unlink_wf_ready(slot_idx, removed.in_wf_ready_queue);
            self.unlink_act_ready(slot_idx, removed.in_act_ready_queue);
            let _ = self.timers.cancel(removed.active_timer);
            removed.cancel_all_user_timers(&mut self.timers);
            for k in 0..(removed.extra_act_count as usize) {
                let _ = self.timers.cancel(removed.extra_act_timers[k]);
                if removed.extra_act_dl_idx[k] != NO_DL_SLOT {
                    let _ = self.act_deadlines.remove(removed.extra_act_dl_idx[k] as u32);
                }
            }
            let _ = self.dag.release_branch_chain(removed.dag_head_chunk_idx);
            let _ = self.term_lru.remove_archived(&branch_key);
        } else if self.cold.contains(&branch_key) {
            self.drain_wal_in_flight(driver)?;
            let mut snap = [0u8; COLD_SNAP_BUF_LEN];
            let clen = self
                .cold
                .wake_from_cold(driver, &mut self.pool, &branch_key, &mut snap)?;
            if clen >= 25 {
                let mut cold_slot =
                    Self::decode_cold_slot(branch_key, &snap[..clen], self.timers.cursor_ms());
                let _ = self.timers.cancel(cold_slot.active_timer);
                cold_slot.cancel_all_user_timers(&mut self.timers);
                let _ = self.dag.release_branch_chain(cold_slot.dag_head_chunk_idx);
            }
            let _ = self.term_lru.remove_archived(&branch_key);
        } else if self.term_lru.remove_archived(&branch_key) {
            // Cleared archived terminal summary; fall through to persist `WAL_REC_BRANCH_PRUNED`.
        } else {
            return Err(io::Error::new(io::ErrorKind::NotFound, "branch not found"));
        }

        let mut rec = [0u8; 24];
        rec[0..4].copy_from_slice(&branch_key.namespace_id.to_le_bytes());
        rec[4..20].copy_from_slice(&branch_key.root_exec_id.to_le_bytes());
        rec[20..24].copy_from_slice(&branch_key.branch_id.to_le_bytes());
        self.stage_wal_record(driver, WAL_REC_BRANCH_PRUNED, 0, &rec)
    }

    /// Create a new root execution whose history is the first `prefix_len` steps of `base_key`.
    ///
    /// This is the storage half of `ResetWorkflowExecution`. The steps are written as the WAL
    /// records a rollover checkpoint writes for them and applied to memory through the recovery
    /// path, so a follower or a restart rebuilds exactly the state the leader holds, and no new
    /// record kind is needed. The new run is left with a workflow task due, its open timers armed
    /// at their original fire times and its open activities queued again from the first attempt.
    ///
    /// Returns the LSN whose quorum commit makes the new run visible. Nothing is written when the
    /// request is refused up front; a failure part-way through removes what was written.
    pub fn clone_execution_prefix<D: IoDriver>(
        &mut self,
        driver: &mut D,
        base_key: ExecutionKey,
        new_root_exec_id: u128,
        prefix_len: u32,
        now_ms: u64,
    ) -> io::Result<u64> {
        let new_key = ExecutionKey {
            namespace_id: base_key.namespace_id,
            root_exec_id: new_root_exec_id,
            branch_id: 0,
        };
        if self.lookup_slot_idx(&new_key).is_some()
            || self.cold.contains(&new_key)
            || self.term_lru.get_archived(&new_key).is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "workflow already exists",
            ));
        }
        let records = self.encode_prefix_records(driver, base_key, new_key, prefix_len, now_ms)?;
        self.reserve_capacity_for_clone(driver, base_key, &records)?;

        let mut wake_acts = false;
        let staged = records.iter().try_for_each(|(rec, ts_ms)| {
            self.stage_and_apply_cloned_step(driver, rec, *ts_ms)
        });
        let finished = staged.and_then(|()| {
            let slot_idx = self.lookup_slot_idx(&new_key).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "cloned execution was not created")
            })?;
            let wake_lsn = self.emit_dirty_wft_wakeup_record(driver, slot_idx, new_key, now_ms)?;
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.status = ExecutionStatus::WorkflowTurnReady;
                slot.last_active_ms = now_ms;
                wake_acts = slot.extra_act_count > 0;
            }
            self.arm_user_timers_from_history(slot_idx, now_ms)?;
            self.enqueue_on_quorum(wake_lsn, slot_idx, true, wake_acts);
            Ok(wake_lsn)
        });
        if finished.is_err() && self.lookup_slot_idx(&new_key).is_some() {
            // The caller is told the reset failed; a half-copied run must not stay behind. If
            // this record cannot be staged either, the WAL itself is failing and the shard halts.
            let _ = self.prune_branch(driver, new_key);
        }
        finished
    }

    /// Read the first `prefix_len` steps of `base_key` and encode each as the WAL record that
    /// recreates it under `new_key`.
    fn encode_prefix_records<D: IoDriver>(
        &mut self,
        driver: &mut D,
        base_key: ExecutionKey,
        new_key: ExecutionKey,
        prefix_len: u32,
        now_ms: u64,
    ) -> io::Result<Vec<(EncodedStepRecord, u64)>> {
        if self.lookup_slot_idx(&base_key).is_none() && self.cold.contains(&base_key) {
            self.wake_workflow_from_cold(driver, base_key, now_ms)?;
        }
        let base_slot = self
            .lookup_slot_idx(&base_key)
            .and_then(|idx| self.executions.get(idx))
            .filter(|s| s.status != ExecutionStatus::Pruned)
            .cloned()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "base execution history is not in memory",
                )
            })?;
        if prefix_len == 0 || prefix_len > base_slot.next_step_seq {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "prefix length is outside the base execution's history",
            ));
        }
        let mut carrier = base_slot.clone();
        carrier.key = new_key;
        let mut records = Vec::with_capacity(prefix_len as usize);
        let mut contiguous = true;
        self.dag
            .visit_lineage_steps(base_slot.dag_head_chunk_idx, |_, step| {
                if step.step_seq >= prefix_len {
                    return;
                }
                let is_close = matches!(
                    step.kind,
                    FusedStepKind::WorkflowCompleted
                        | FusedStepKind::WorkflowFailed
                        | FusedStepKind::WorkflowCanceled
                        | FusedStepKind::WorkflowTerminated
                        | FusedStepKind::WorkflowTimedOut
                        | FusedStepKind::WorkflowContinuedAsNew
                );
                let starts_run = step.kind == FusedStepKind::WorkflowStarted;
                if step.step_seq as usize != records.len()
                    || is_close
                    || starts_run != records.is_empty()
                {
                    contiguous = false;
                    return;
                }
                records.push((
                    Self::encode_step_record(&self.cas, &self.act_deadlines, &carrier, step),
                    step.timestamp_ms,
                ));
            });
        if !contiguous || records.len() != prefix_len as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "base execution history is incomplete in memory",
            ));
        }
        Ok(records)
    }

    /// Refuse a clone that could not be finished, before anything is written.
    fn reserve_capacity_for_clone<D: IoDriver>(
        &mut self,
        driver: &mut D,
        base_key: ExecutionKey,
        records: &[(EncodedStepRecord, u64)],
    ) -> io::Result<()> {
        let step_count = u32::try_from(records.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "history prefix is too long")
        })?;
        // `stage_wal_record_at` keeps this many steps back for workflow close records.
        let close_reserve = 256u32.min(self.cfg.max_hot_steps / 16);
        let need_steps = step_count.saturating_add(close_reserve).saturating_add(16);
        self.ensure_hot_headroom(2, 2, need_steps);
        if self.executions.available() == 0 {
            let _ = self.try_evict_sleeping_to_cold_except(driver, 2, Some(base_key));
        }
        if self.executions.available() == 0
            || self.dag.chunks_available() == 0
            || self.dag.steps_available() < need_steps
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "shard lacks capacity to copy the workflow history",
            ));
        }
        let timers_started = records
            .iter()
            .filter(|(rec, _)| rec.kind == WAL_REC_TURN_START_TIMER)
            .count();
        if (self.timers.available_timers() as usize) < timers_started {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "timer wheel capacity exhausted",
            ));
        }
        if self.cfg.cluster_size <= 1 {
            return Ok(());
        }
        // A segment rollover in the middle of the copy is refused when too much of the log is
        // uncommitted. Check the same bound here, counting the copy itself, so that refusal
        // happens before the first record and not after half of them.
        let Some(committed) = self.quorum.committed_lsn() else {
            return Ok(());
        };
        let copy_bytes: usize = records
            .iter()
            .map(|(rec, _)| rec.len + flux_wal::RECORD_HEADER_BYTES)
            .sum();
        let copy_sectors = (copy_bytes / 2048) as u64 + 2;
        let uncommitted = self.wal.next_lsn().saturating_sub(committed.saturating_add(1));
        let max_uncommitted = (self.wal.max_sectors_per_segment() / 2).max(2);
        if uncommitted.saturating_add(copy_sectors) > max_uncommitted {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "WAL has too much uncommitted data to copy the workflow history; retry",
            ));
        }
        Ok(())
    }

    /// Stage one copied step and apply it the way recovery would.
    fn stage_and_apply_cloned_step<D: IoDriver>(
        &mut self,
        driver: &mut D,
        rec: &EncodedStepRecord,
        ts_ms: u64,
    ) -> io::Result<()> {
        let payload = &rec.buf[..rec.len];
        let lsn = self.stage_wal_record_at(driver, rec.kind, rec.flags, ts_ms, payload)?;
        if let Some(ticket) = rec.cas_ticket {
            self.record_wal_cas_pin(lsn, ticket);
        }
        let frame_hdr = RecordFrameHeader {
            record_kind: rec.kind,
            flags: rec.flags,
            payload_len: rec.len as u32,
            sequence: ts_ms,
        };
        Self::apply_recovered_record(
            driver,
            &mut self.pool,
            &mut self.cold,
            lsn,
            frame_hdr,
            payload,
            self.timers.cursor_ms(),
            &mut self.executions,
            &mut self.act_deadlines,
            &mut self.exec_index,
            &mut self.dag,
            &mut self.term_lru,
        );
        Ok(())
    }

    /// Arm every user timer that `slot_idx`'s history started and has not fired or cancelled, at
    /// its original fire time. A timer already past due fires on the next tick.
    fn arm_user_timers_from_history(&mut self, slot_idx: u32, now_ms: u64) -> io::Result<()> {
        let Some(slot) = self.executions.get(slot_idx) else {
            return Ok(());
        };
        let (key, head_chunk) = (slot.key, slot.dag_head_chunk_idx);
        let mut open: Vec<(u32, u64)> = Vec::new();
        self.dag
            .visit_lineage_steps(head_chunk, |_, step| match step.kind {
                FusedStepKind::TimerStarted => {
                    let fire_at = if step.timestamp_ms > 0 {
                        step.timestamp_ms.saturating_add(step.timer_duration_ms())
                    } else {
                        now_ms.saturating_add(step.timer_duration_ms().max(10))
                    };
                    open.retain(|(tid, _)| *tid != step.activity_or_timer_id);
                    open.push((step.activity_or_timer_id, fire_at));
                }
                FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                    open.retain(|(tid, _)| *tid != step.activity_or_timer_id);
                }
                _ => {}
            });
        if let Some(slot) = self.executions.get_mut(slot_idx) {
            slot.cancel_all_user_timers(&mut self.timers);
        }
        let earliest = self.timers.cursor_ms().saturating_add(1);
        for (timer_id, fire_at) in open {
            let handle = self
                .timers
                .schedule_for_key(
                    fire_at.max(earliest),
                    slot_idx,
                    key,
                    timer_id,
                    TimerKind::UserSleep,
                )
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::OutOfMemory, "timer wheel capacity exhausted")
                })?;
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                let prev = slot.upsert_user_timer(timer_id, handle);
                let _ = self.timers.cancel(prev);
            }
        }
        Ok(())
    }

    #[inline]
    fn encode_cold_slot(slot: &ExecutionSlot, out: &mut [u8; COLD_SNAP_BUF_LEN]) -> usize {
        out[0..8].copy_from_slice(&slot.workflow_type_hash.to_le_bytes());
        out[8..12].copy_from_slice(&slot.dag_head_chunk_idx.to_le_bytes());
        out[12..16].copy_from_slice(&slot.next_step_seq.to_le_bytes());
        out[16..20].copy_from_slice(&slot.pending_activity_id.to_le_bytes());
        out[20..24].copy_from_slice(&slot.pending_activity_type_hash.to_le_bytes());
        out[24] = slot.status as u8;
        let t_cnt = (slot.user_timer_count as usize).min(MAX_COLD_SNAP_TIMERS) as u8;
        out[25] = t_cnt;
        out[26..34].copy_from_slice(&slot.created_lsn.to_le_bytes());
        out[34..42].copy_from_slice(&slot.last_completed_wft_started_ms.to_le_bytes());
        out[42..50].copy_from_slice(&slot.last_active_ms.to_le_bytes());
        let mut pos = 50usize;
        for i in 0..(t_cnt as usize) {
            out[pos..pos + 4].copy_from_slice(&slot.user_timer_ids[i].to_le_bytes());
            out[pos + 4..pos + 8]
                .copy_from_slice(&slot.user_timer_handles[i].slab_idx.to_le_bytes());
            out[pos + 8..pos + 12]
                .copy_from_slice(&slot.user_timer_handles[i].generation.to_le_bytes());
            pos += 12;
        }
        out[pos..pos + 4].copy_from_slice(&slot.billable_step_count.to_le_bytes());
        pos += 4;
        pos
    }

    #[inline]
    fn decode_cold_slot(key: ExecutionKey, snap: &[u8], now_ms: u64) -> ExecutionSlot {
        let status = match snap[24] {
            1 => ExecutionStatus::WorkflowTurnReady,
            2 => ExecutionStatus::WaitingActivity,
            3 => ExecutionStatus::Completed,
            4 => ExecutionStatus::Pruned,
            5 => ExecutionStatus::Failed,
            6 => ExecutionStatus::Canceled,
            7 => ExecutionStatus::ContinuedAsNew,
            8 => ExecutionStatus::Terminated,
            9 => ExecutionStatus::TimedOut,
            _ => ExecutionStatus::Pruned,
        };
        let wf_type = u64::from_le_bytes(snap[0..8].try_into().unwrap());
        let head_chunk = u32::from_le_bytes(snap[8..12].try_into().unwrap());
        let next_seq = u32::from_le_bytes(snap[12..16].try_into().unwrap());
        let pending_aid = u32::from_le_bytes(snap[16..20].try_into().unwrap());
        let pending_ahash = u32::from_le_bytes(snap[20..24].try_into().unwrap());
        let created_lsn = if snap.len() >= 34 {
            u64::from_le_bytes(snap[26..34].try_into().unwrap())
        } else {
            0
        };
        let mut slot = ExecutionSlot::new_ready(
            key,
            wf_type,
            head_chunk,
            next_seq,
            now_ms,
            created_lsn,
        );
        slot.status = status;
        if snap.len() >= 50 {
            slot.last_completed_wft_started_ms =
                u64::from_le_bytes(snap[34..42].try_into().unwrap());
            let saved_active = u64::from_le_bytes(snap[42..50].try_into().unwrap());
            if saved_active > 0 {
                slot.last_active_ms = saved_active.max(now_ms);
            }
            let t_cnt = (snap[25] as usize).min(MAX_COLD_SNAP_TIMERS);
            let mut pos = 50usize;
            for _ in 0..t_cnt {
                if pos + 12 > snap.len() {
                    break;
                }
                let tid = u32::from_le_bytes(snap[pos..pos + 4].try_into().unwrap());
                let s_idx = u32::from_le_bytes(snap[pos + 4..pos + 8].try_into().unwrap());
                let gen = u32::from_le_bytes(snap[pos + 8..pos + 12].try_into().unwrap());
                let _ = slot.upsert_user_timer(
                    tid,
                    TimerHandle {
                        slab_idx: s_idx,
                        generation: gen,
                    },
                );
                pos += 12;
            }
            if pos + 4 <= snap.len() {
                slot.billable_step_count =
                    u32::from_le_bytes(snap[pos..pos + 4].try_into().unwrap());
            }
        }
        if pending_aid > 0 {
            slot.push_pending_activity(pending_aid, pending_ahash);
        }
        slot
    }

    /// Inspect all currently cold-evicted sleeping workflows without waking them.
    pub fn for_each_cold_slot<D: IoDriver, F: FnMut(&ExecutionSlot)>(
        &mut self,
        driver: &mut D,
        mut f: F,
    ) {
        if self.cold.sleeping_count() == 0 {
            return;
        }
        if self.drain_wal_in_flight(driver).is_err() {
            return;
        }
        self.cold
            .collect_sector_offsets(&mut self.cold_secs_scratch);
        let mut snap = [0u8; COLD_SNAP_BUF_LEN];
        for c_idx in 0..self.cold_secs_scratch.len() {
            let sec = self.cold_secs_scratch[c_idx];
            if let Ok((ckey, clen)) = self.cold.peek_sector(driver, &mut self.pool, sec, &mut snap)
            {
                if clen >= 25 {
                    let s = Self::decode_cold_slot(ckey, &snap[..clen], 0);
                    f(&s);
                }
            }
        }
    }

    /// Automatically spill up to `want` unleased, pure-sleeping (`WaitingActivity`, `extra_act_count == 0`)
    /// workflows into `.flux.cold`, keeping their `UserSleep` handles live inside `HierarchicalTimingWheel`!
    pub fn try_evict_sleeping_to_cold<D: IoDriver>(
        &mut self,
        driver: &mut D,
        want: usize,
    ) -> usize {
        self.try_evict_sleeping_to_cold_except(driver, want, None)
    }

    fn try_evict_sleeping_to_cold_except<D: IoDriver>(
        &mut self,
        driver: &mut D,
        want: usize,
        skip_key: Option<ExecutionKey>,
    ) -> usize {
        let mut evicted = 0usize;
        for idx in 0..self.cfg.max_hot_executions {
            if evicted >= want {
                break;
            }
            let Some(s) = self.executions.get(idx).cloned() else {
                continue;
            };
            if skip_key == Some(s.key) {
                continue;
            }
            if s.status == ExecutionStatus::WaitingActivity
                && !s.workflow_task_leased
                && !s.activity_task_leased
                && !s.in_wf_ready_queue
                && !s.in_act_ready_queue
                && !s.in_quorum_wakeup
                && !s.in_multi_cmd_batch
                && s.extra_act_count == 0
                && (s.user_timer_count as usize) <= MAX_COLD_SNAP_TIMERS
                && self
                    .evict_workflow_to_cold_inner(driver, s.key, true)
                    .is_ok()
            {
                evicted += 1;
            }
        }
        evicted
    }

    /// Evict a sleeping hot workflow into `ColdSleepStore` (leaving only a 32-byte `ColdIndexEntry`).
    pub fn evict_workflow_to_cold<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
    ) -> io::Result<()> {
        self.evict_workflow_to_cold_inner(driver, key, true)
    }

    fn evict_workflow_to_cold_inner<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        preserve_user_timers: bool,
    ) -> io::Result<()> {
        let slot_idx = self
            .lookup_slot_idx(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "hot workflow not found"))?;
        let mut slot_copy = self.executions.get(slot_idx).unwrap().clone();
        if slot_copy.extra_act_count > 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot evict workflow to cold while activities are in flight",
            ));
        }
        if preserve_user_timers && (slot_copy.user_timer_count as usize) > MAX_COLD_SNAP_TIMERS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot evict workflow with >128 user timers to cold",
            ));
        }
        if !preserve_user_timers {
            slot_copy.user_timer_count = 0;
            slot_copy.user_sleep_timer = TimerHandle::NONE;
        }
        let mut snap = [0u8; COLD_SNAP_BUF_LEN];
        let snap_len = Self::encode_cold_slot(&slot_copy, &mut snap);

        self.drain_wal_in_flight(driver)?;
        self.cold
            .evict_to_cold(driver, &mut self.pool, key, &snap[..snap_len])?;

        let _ = self.remove_exec_index(&key);
        let mut slot = self.executions.remove(slot_idx).unwrap();
        self.term_lru
            .unlink(&mut self.executions, slot_idx, slot.in_term_lru);
        self.unlink_wf_ready(slot_idx, slot.in_wf_ready_queue);
        self.unlink_act_ready(slot_idx, slot.in_act_ready_queue);
        let _ = self.timers.cancel(slot.active_timer);
        if !preserve_user_timers {
            slot.cancel_all_user_timers(&mut self.timers);
        }
        for k in 0..(slot.extra_act_count as usize) {
            let _ = self.timers.cancel(slot.extra_act_timers[k]);
            if slot.extra_act_dl_idx[k] != NO_DL_SLOT {
                let _ = self.act_deadlines.remove(slot.extra_act_dl_idx[k] as u32);
            }
        }
        Ok(())
    }

    /// Wake an evicted workflow from `ColdSleepStore` via a single 4 KiB sector read!
    pub fn wake_workflow_from_cold<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        now_ms: u64,
    ) -> io::Result<()> {
        if self.executions.available() == 0 {
            self.ensure_hot_headroom(2, 2, 16);
        }
        if self.executions.available() == 0 {
            let _ = self.try_evict_sleeping_to_cold_except(driver, 1, Some(key));
        }
        if self.executions.available() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "execution slab full on wake",
            ));
        }
        self.drain_wal_in_flight(driver)?;
        let mut snap = [0u8; COLD_SNAP_BUF_LEN];
        let n = self
            .cold
            .wake_from_cold(driver, &mut self.pool, &key, &mut snap)?;
        if n < 25 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt short cold snapshot",
            ));
        }

        let mut slot = Self::decode_cold_slot(key, &snap[..n], now_ms);
        if let Some(last_st) = self.dag.last_step_of_lineage(slot.dag_head_chunk_idx) {
            slot.pending_commit_lsn = slot.pending_commit_lsn.max(last_st.lsn);
        }
        let status = slot.status;
        let pending_aid = slot.pending_activity_id;
        let pending_lsn = slot.pending_commit_lsn;
        let slot_idx = self
            .executions
            .insert(slot)
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "execution slab full on wake"))?;
        self.insert_exec_index(key, slot_idx);
        if status == ExecutionStatus::WorkflowTurnReady {
            if self.cfg.cluster_size > 1 {
                self.enqueue_on_quorum(pending_lsn, slot_idx, true, false);
            } else {
                self.push_wf_ready(slot_idx);
            }
        } else if status == ExecutionStatus::WaitingActivity && pending_aid > 0 {
            if self.cfg.cluster_size > 1 {
                self.enqueue_on_quorum(pending_lsn, slot_idx, false, true);
            } else {
                self.push_act_ready(slot_idx);
            }
        }
        Ok(())
    }

    #[inline]
    fn defer_fired_timer(&mut self, ft: FiredTimer, retry_at_ms: u64) {
        let eff_slot_idx = self.lookup_slot_idx(&ft.key).unwrap_or(INVALID_SLAB_IDX);
        let eff_due = retry_at_ms.max(self.timers.cursor_ms().saturating_add(1));
        if let Some(th) = self.timers.schedule_for_key(
            eff_due,
            eff_slot_idx,
            ft.key,
            ft.aux_id,
            ft.kind,
        ) {
            if eff_slot_idx != INVALID_SLAB_IDX {
                if let Some(s) = self.executions.get_mut(eff_slot_idx) {
                    match ft.kind {
                        TimerKind::UserSleep => {
                            let prev = s.upsert_user_timer(ft.aux_id, th);
                            let _ = self.timers.cancel(prev);
                        }
                        TimerKind::ActivityTimeout | TimerKind::ActivityRetryBackoff => {
                            let c = s.extra_act_count as usize;
                            if let Some(k) = (0..c).find(|&idx| s.extra_act_ids[idx] == ft.aux_id) {
                                let prev = s.extra_act_timers[k];
                                s.extra_act_timers[k] = th;
                                let _ = self.timers.cancel(prev);
                            }
                        }
                        TimerKind::WorkflowTaskLease => {
                            let prev = s.active_timer;
                            s.active_timer = th;
                            let _ = self.timers.cancel(prev);
                        }
                    }
                }
            }
        } else {
            self.deferred_fired_timers.push(ft);
        }
    }

    #[inline]
    fn defer_fired_timers_from(&mut self, start_idx: usize, retry_at_ms: u64) {
        let total = self.fired_timer_scratch.len();
        for rem_idx in start_idx..total {
            let rem_ft = self.fired_timer_scratch[rem_idx];
            self.defer_fired_timer(rem_ft, retry_at_ms);
        }
    }

    /// Advance the shard's `HierarchicalTimingWheel` to `now_ms`, automatically reclaiming expired
    /// worker leases or firing durable activity & sleep timeouts!
    pub fn tick_timers<D: IoDriver>(&mut self, driver: &mut D, now_ms: u64) -> io::Result<usize> {
        if self.last_public_tick_wft_len > 0 {
            let drain_n = self.last_public_tick_wft_len.min(self.expired_wft_scratch.len());
            let _ = self.expired_wft_scratch.drain(..drain_n);
            self.last_public_tick_wft_len = 0;
        }
        let count = self.tick_timers_internal(driver, now_ms)?;
        if count > 0 {
            self.last_public_tick_wft_len = self.expired_wft_scratch.len();
        }
        Ok(count)
    }

    fn tick_timers_internal<D: IoDriver>(
        &mut self,
        driver: &mut D,
        now_ms: u64,
    ) -> io::Result<usize> {
        if self.cfg.cluster_size > 1 && self.quorum.role() != ReplicaRole::Leader {
            if self.timers.active_timers() == 0 {
                let _ = self.timers.advance_to(now_ms, |_| {});
            }
            return Ok(0);
        }
        self.fired_timer_scratch.clear();
        if !self.deferred_fired_timers.is_empty() {
            self.fired_timer_scratch
                .append(&mut self.deferred_fired_timers);
        }
        let carried_over = self.fired_timer_scratch.len();
        let scratch = &mut self.fired_timer_scratch;
        let wheel_count = self.timers.advance_to(now_ms, |ft| {
            scratch.push(ft);
        });
        let count = carried_over + wheel_count;

        for i in 0..self.fired_timer_scratch.len() {
            let ft = self.fired_timer_scratch[i];
            if self.lookup_slot_idx(&ft.key).is_none()
                && self.cold.contains(&ft.key)
                && self.wake_workflow_from_cold(driver, ft.key, now_ms).is_err()
            {
                self.defer_fired_timer(ft, now_ms.saturating_add(25));
                continue;
            }
            let Some(eff_slot_idx) = self.lookup_slot_idx(&ft.key) else {
                continue;
            };
            let Some(slot_snap) = self.executions.get(eff_slot_idx).cloned() else {
                continue;
            };
            if slot_snap.key != ft.key
                || slot_snap.status.is_terminal()
                || slot_snap.status == ExecutionStatus::Pruned
            {
                continue;
            };
            match ft.kind {
                TimerKind::WorkflowTaskLease => {
                    let mut expired_active = false;
                    let expired_started_ms = slot_snap.leased_wft_started_ms;
                    let is_ready = if let Some(slot) = self.executions.get_mut(eff_slot_idx) {
                        expired_active = slot.workflow_task_leased;
                        slot.in_multi_cmd_batch = false;
                        slot.batch_has_step = false;
                        slot.active_timer = TimerHandle::NONE;
                        slot.workflow_task_leased = false;
                        slot.leased_wft_started_ms = 0;
                        if slot.dirty_wft_wakeup {
                            slot.dirty_wft_wakeup = false;
                            slot.status = ExecutionStatus::WorkflowTurnReady;
                        }
                        slot.status == ExecutionStatus::WorkflowTurnReady
                    } else {
                        false
                    };
                    if expired_active {
                        self.expired_wft_scratch.push(ExpiredWftLease {
                            key: ft.key,
                            started_ms: expired_started_ms,
                            lease_step_seq: slot_snap.leased_wft_step_seq,
                        });
                    }
                    if is_ready {
                        self.enqueue_on_quorum(
                            slot_snap.pending_commit_lsn,
                            eff_slot_idx,
                            true,
                            false,
                        );
                    }
                }
                TimerKind::ActivityTimeout => {
                    let c = slot_snap.extra_act_count as usize;
                    let Some(k) = (0..c).find(|&idx| slot_snap.extra_act_ids[idx] == ft.aux_id)
                    else {
                        continue;
                    };
                    let state_byte = slot_snap.extra_act_leased[k];
                    let is_leased = (state_byte & ACT_STATE_MASK) == ACT_STATE_LEASED;
                    let is_paused = (state_byte & ACT_FLAG_PAUSED) != 0;
                    if !is_leased && is_paused {
                        continue;
                    }
                    let was_started = (state_byte & ACT_FLAG_WAS_STARTED) != 0;
                    let cancel_requested = (state_byte & ACT_FLAG_CANCEL_REQUESTED) != 0;
                    // Temporal closes a timed-out attempt whose cancellation was requested
                    // instead of retrying it, and says so in the retry state.
                    let closing_retry_state = |otherwise: i32| -> i32 {
                        if cancel_requested {
                            7 // RETRY_STATE_CANCEL_REQUESTED
                        } else {
                            otherwise
                        }
                    };
                    let cur_attempt = slot_snap.extra_act_attempts[k].max(1);
                    let dl_idx = slot_snap.extra_act_dl_idx[k];
                    let dl_opt = if dl_idx != NO_DL_SLOT {
                        self.act_deadlines.get(dl_idx as u32).copied()
                    } else {
                        None
                    };

                    // Determine whether this expiry is terminal vs retryable; if terminal while
                    // `workflow_task_leased == true`, defer by `now_ms + 10` so `ActivityTimedOut`
                    // NEVER interleaves with an active worker's WFT turn!
                    let defer_for_leased_wft = if !slot_snap.workflow_task_leased {
                        false
                    } else if !is_leased {
                        true
                    } else if let Some(d) = dl_opt {
                        let s2c_exhausted = d.schedule_to_close_ms > 0
                            && now_ms >= d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms);
                        let max_att_reached = d.max_attempts > 0 && cur_attempt >= d.max_attempts;
                        let mut backoff_ms = 0u64;
                        if d.initial_backoff_ms > 0 {
                            let coeff = if d.backoff_coeff_x100 > 0 {
                                (d.backoff_coeff_x100 as f64) / 100.0
                            } else {
                                2.0
                            };
                            backoff_ms = ((d.initial_backoff_ms as f64)
                                * coeff.powi((cur_attempt.min(1024) as i32) - 1))
                                as u64;
                            if d.max_backoff_ms > 0 {
                                backoff_ms = backoff_ms.min(d.max_backoff_ms as u64);
                            }
                        }
                        let backoff_exceeds_s2c = d.schedule_to_close_ms > 0
                            && now_ms.saturating_add(backoff_ms)
                                >= d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms);
                        s2c_exhausted
                            || cancel_requested
                            || (!is_paused && (max_att_reached || backoff_exceeds_s2c))
                    } else {
                        false
                    };

                    if defer_for_leased_wft {
                        self.defer_fired_timer(ft, now_ms.saturating_add(10));
                        continue;
                    }

                    // TimeoutType enum values: 1 = START_TO_CLOSE, 2 = SCHEDULE_TO_START, 3 = SCHEDULE_TO_CLOSE, 4 = HEARTBEAT
                    // RetryState enum values: 3 = TIMEOUT, 4 = MAXIMUM_ATTEMPTS_REACHED
                    let act_res: io::Result<()> = if !is_leased {
                        // Queue deadline (`SCHEDULE_TO_START` or `SCHEDULE_TO_CLOSE`) expired while unpolled!
                        // Defense-in-depth (`Issue 1` / `V3-H1`): if no queue deadline is configured or due,
                        // ignore any stale unleased timer handle rather than failing with a phantom SCHEDULE_TO_START.
                        let queue_due_opt = dl_opt.and_then(|d| Self::queue_deadline_for(&d));
                        let Some(q_due) = queue_due_opt else {
                            if let Some(s) = self.executions.get_mut(ft.target_slot_idx) {
                                if s.key == slot_snap.key
                                    && k < (s.extra_act_count as usize)
                                    && s.extra_act_ids[k] == ft.aux_id
                                {
                                    s.extra_act_timers[k] = TimerHandle::NONE;
                                }
                            }
                            continue;
                        };
                        if now_ms < q_due {
                            self.defer_fired_timer(ft, q_due);
                            continue;
                        }
                        let t_type = if let Some(d) = dl_opt {
                            Self::queue_timeout_type_for(&d, now_ms, was_started)
                        } else {
                            2 // TIMEOUT_TYPE_SCHEDULE_TO_START
                        };
                        self.timeout_activity_terminally(
                            driver,
                            slot_snap.key,
                            ft.aux_id,
                            t_type,
                            3, // RETRY_STATE_TIMEOUT
                            was_started,
                            now_ms,
                        )
                        .map(|_| ())
                    } else if let Some(d) = dl_opt {
                        if d.schedule_to_close_ms > 0
                            && now_ms >= d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms)
                        {
                            // Aggregate `schedule_to_close` exhausted: non-retryable terminal timeout!
                            self.timeout_activity_terminally(
                                driver,
                                slot_snap.key,
                                ft.aux_id,
                                3, // TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
                                closing_retry_state(3), // RETRY_STATE_TIMEOUT
                                true,
                                now_ms,
                            )
                            .map(|_| ())
                        } else {
                            let is_hb_timeout = d.heartbeat_ms > 0
                                && now_ms >= d.last_heartbeat_ms.saturating_add(d.heartbeat_ms)
                                && (d.start_to_close_ms == 0
                                    || now_ms
                                        < d.current_attempt_started_ms
                                            .saturating_add(d.start_to_close_ms));
                            let t_type = if is_hb_timeout { 4 } else { 1 };
                            if cancel_requested {
                                self.timeout_activity_terminally(
                                    driver,
                                    slot_snap.key,
                                    ft.aux_id,
                                    t_type,
                                    7, // RETRY_STATE_CANCEL_REQUESTED
                                    true,
                                    now_ms,
                                )
                                .map(|_| ())
                            } else if is_paused {
                                // A paused activity is never closed for running out of attempts:
                                // the attempt is counted and the activity stays paused.
                                self.retry_activity_with_timeout_type_durable(
                                    driver,
                                    slot_snap.key,
                                    ft.aux_id,
                                    0,
                                    t_type as u8,
                                    now_ms,
                                )
                                .map(|_| ())
                            } else if d.max_attempts > 0 && cur_attempt >= d.max_attempts {
                                // `maximum_attempts` budget reached: fail terminally with `ActivityTaskTimedOut`!
                                self.timeout_activity_terminally(
                                    driver,
                                    slot_snap.key,
                                    ft.aux_id,
                                    t_type,
                                    4, // RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
                                    true,
                                    now_ms,
                                )
                                .map(|_| ())
                            } else {
                                let mut backoff_ms = 0u64;
                                if d.initial_backoff_ms > 0 {
                                    let coeff = if d.backoff_coeff_x100 > 0 {
                                        (d.backoff_coeff_x100 as f64) / 100.0
                                    } else {
                                        2.0
                                    };
                                    backoff_ms = ((d.initial_backoff_ms as f64)
                                        * coeff.powi((cur_attempt.min(1024) as i32) - 1))
                                        as u64;
                                    if d.max_backoff_ms > 0 {
                                        backoff_ms = backoff_ms.min(d.max_backoff_ms as u64);
                                    }
                                }
                                if d.schedule_to_close_ms > 0
                                    && now_ms.saturating_add(backoff_ms)
                                        >= d.scheduled_at_ms.saturating_add(d.schedule_to_close_ms)
                                {
                                    self.timeout_activity_terminally(
                                        driver,
                                        slot_snap.key,
                                        ft.aux_id,
                                        3, // TIMEOUT_TYPE_SCHEDULE_TO_CLOSE
                                        3, // RETRY_STATE_TIMEOUT
                                        true,
                                        now_ms,
                                    )
                                    .map(|_| ())
                                } else {
                                    self.retry_activity_with_timeout_type_durable(
                                        driver,
                                        slot_snap.key,
                                        ft.aux_id,
                                        backoff_ms,
                                        t_type as u8,
                                        now_ms,
                                    )
                                    .map(|_| ())
                                }
                            }
                        }
                    } else {
                        self.retry_activity_with_timeout_type_durable(
                            driver,
                            slot_snap.key,
                            ft.aux_id,
                            0,
                            1,
                            now_ms,
                        )
                        .map(|_| ())
                    };
                    if let Err(e) = act_res {
                        self.defer_fired_timers_from(i, now_ms.saturating_add(10));
                        return Err(e);
                    }
                }
                TimerKind::ActivityRetryBackoff => {
                    let c = slot_snap.extra_act_count as usize;
                    let Some(k_pre) = (0..c).find(|&idx| {
                        slot_snap.extra_act_ids[idx] == ft.aux_id
                            && (slot_snap.extra_act_leased[idx] & ACT_STATE_MASK)
                                == ACT_STATE_BACKOFF
                    }) else {
                        continue;
                    };
                    let dl_idx = slot_snap.extra_act_dl_idx[k_pre];
                    let was_started = (slot_snap.extra_act_leased[k_pre] & ACT_FLAG_WAS_STARTED) != 0;
                    let (q_due_preview, q_t_type_preview) = if dl_idx != NO_DL_SLOT {
                        if let Some(mut d_copy) = self.act_deadlines.get(dl_idx as u32).copied() {
                            d_copy.retry_due_ms = 0;
                            d_copy.attempt_queued_at_ms = now_ms;
                            (
                                Self::queue_deadline_for(&d_copy),
                                Self::queue_timeout_type_for(&d_copy, now_ms, was_started),
                            )
                        } else {
                            (None, 3)
                        }
                    } else {
                        (None, 3)
                    };
                    if let Some(due) = q_due_preview {
                        if due <= now_ms && !slot_snap.workflow_task_leased {
                            if let Err(e) = self.timeout_activity_terminally(
                                driver,
                                slot_snap.key,
                                ft.aux_id,
                                q_t_type_preview,
                                3,
                                was_started,
                                now_ms,
                            ) {
                                self.defer_fired_timers_from(i, now_ms.saturating_add(10));
                                return Err(e);
                            }
                            continue;
                        }
                    }

                    let ready_k = if let Some(slot) = self.executions.get_mut(eff_slot_idx) {
                        slot.mark_activity_backoff_ready(ft.aux_id)
                    } else {
                        None
                    };
                    if let Some(k) = ready_k {
                        if dl_idx != NO_DL_SLOT {
                            if let Some(d) = self.act_deadlines.get_mut(dl_idx as u32) {
                                d.retry_due_ms = 0;
                                d.attempt_queued_at_ms = now_ms;
                            }
                        }
                        if let Some(due) = q_due_preview {
                            let eff_due = if due <= now_ms {
                                now_ms.saturating_add(10)
                            } else {
                                due.max(self.timers.cursor_ms().saturating_add(1))
                            };
                            if let Some(q_th) = self.timers.schedule_for_key(
                                eff_due,
                                eff_slot_idx,
                                slot_snap.key,
                                ft.aux_id,
                                TimerKind::ActivityTimeout,
                            ) {
                                if let Some(s) = self.executions.get_mut(eff_slot_idx) {
                                    s.extra_act_timers[k] = q_th;
                                }
                            } else {
                                self.deferred_fired_timers.push(FiredTimer {
                                    target_slot_idx: eff_slot_idx,
                                    deadline_ms: eff_due,
                                    key: slot_snap.key,
                                    aux_id: ft.aux_id,
                                    kind: TimerKind::ActivityTimeout,
                                });
                            }
                        }
                        self.push_act_ready(eff_slot_idx);
                    }
                }
                TimerKind::UserSleep => {
                    self.ensure_hot_headroom(0, 1, 4);
                    if self.dag.steps_available() == 0 {
                        self.defer_fired_timer(ft, now_ms.saturating_add(10));
                        continue;
                    }
                    let key = slot_snap.key;
                    let mut rec = [0u8; 28];
                    rec[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
                    rec[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
                    rec[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
                    rec[24..28].copy_from_slice(&ft.aux_id.to_le_bytes());

                    // Stage `WAL_REC_TIMER_FIRED` BEFORE mutating `slot` (`codex 11`), so any
                    // WAL staging failure leaves the timer intact and preserves remaining timers!
                    let lsn = match self.stage_wal_record_at(
                        driver,
                        WAL_REC_TIMER_FIRED,
                        0,
                        now_ms,
                        &rec,
                    ) {
                        Ok(lsn) => lsn,
                        Err(e) => {
                            self.defer_fired_timers_from(i, now_ms.saturating_add(10));
                            return Err(e);
                        }
                    };

                    let (chunk_idx, seq, wake_wf_now) = {
                        let slot = self.executions.get_mut(eff_slot_idx).unwrap();
                        let _ = slot.remove_user_timer(ft.aux_id);
                        let c = slot.dag_head_chunk_idx;
                        let s = slot.alloc_step_seq(FusedStepKind::TimerFired);
                        let wake_now = if slot.status.is_terminal()
                            || slot.status == ExecutionStatus::Pruned
                        {
                            false
                        } else if slot.workflow_task_leased {
                            slot.dirty_wft_wakeup = true;
                            false
                        } else {
                            slot.status = ExecutionStatus::WorkflowTurnReady;
                            true
                        };
                        slot.pending_commit_lsn = lsn;
                        (c, s, wake_now)
                    };
                    let step = HotStepEntry::from_payload(
                        seq,
                        FusedStepKind::TimerFired,
                        ft.aux_id,
                        &[],
                        None,
                    )
                    .with_ts(now_ms)
                    .with_lsn(lsn);
                    let _ = self.dag.append_step(chunk_idx, step);
                    if wake_wf_now {
                        self.enqueue_on_quorum(lsn, eff_slot_idx, true, false);
                    }
                }
            }
        }
        Ok(count)
    }

    // ========================================================================
    // I/O Loop & 3-Node Pipelined Replication Step
    // ========================================================================

    /// Seal any staged records into a 4 KiB sector, submit local NVMe `RWF_DSYNC`, and if running
    /// in a 3-node cluster, emit `ReplicationMsg` frames for Follower 1 & 2!
    #[inline]
    pub fn clear_dirty_wft_wakeup(&mut self, key: &ExecutionKey) {
        if let Some(slot_idx) = self.lookup_slot_idx(key) {
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.dirty_wft_wakeup = false;
            }
        }
    }

    #[inline]
    pub fn has_pending_pre_repl(&self) -> bool {
        !self.pending_pre_repl.is_empty()
    }

    #[inline]
    pub fn has_pending_cas_repl(&self) -> bool {
        !self.pending_cas_repl.is_empty()
    }

    #[inline]
    fn pin_external_cas_ticket(&mut self, ticket: CasTicket) {
        let pin_lsn = self.wal.local_durable_lsn().unwrap_or(0);
        if let Some(pos) = self.external_cas_pins.iter().position(|&(_, t)| t == ticket) {
            if pos + 1 != self.external_cas_pins.len() {
                let entry = self.external_cas_pins.remove(pos);
                self.external_cas_pins.push(entry);
            }
        } else {
            if self.external_cas_pins.len() >= 2048 {
                let _ = self.external_cas_pins.remove(0);
            }
            self.external_cas_pins.push((pin_lsn, ticket));
        }
    }

    /// Verify and pin an edge-archived history `CasTicket` in `external_cas_pins` (bounded LRU of
    /// 2,048 entries) so `ShardCore` boot, `CatchUpRequest`, and Pass 0/1 CAS GC preserve closed
    /// workflow full histories across failovers and reboots.
    pub fn register_archived_history_cas_ticket<D: IoDriver>(
        &mut self,
        driver: &mut D,
        ticket: CasTicket,
    ) -> bool {
        if !self.cas.contains_ticket(&ticket)
            && !self
                .cas
                .register_verified_ticket_if_intact(driver, &mut self.pool, ticket)
        {
            return false;
        }
        self.pin_external_cas_ticket(ticket);
        true
    }

    /// Lazily register and pin an edge-archived history `CasTicket` in `external_cas_pins`
    /// (bounded LRU of 2,048 entries) WITHOUT synchronous boot-time disk reads (`verified_on_disk = false`).
    ///
    /// Integrity is verified lazily on read (`get_blob_into`) and dedup (`put_blob_tracked_with_gc`).
    pub fn register_archived_history_cas_ticket_lazy(&mut self, ticket: &CasTicket) -> bool {
        if !self.cas.register_recovered_ticket_lazy(ticket) {
            return false;
        }
        self.pin_external_cas_ticket(*ticket);
        true
    }

    /// Durably record `ACT_FLAG_WAS_STARTED | ACT_STATE_LEASED` + `started_ms` in the WAL when
    /// `PollActivityTaskQueue` leases an activity, preventing duplicate `attempt=1` dispatch or
    /// `maximum_attempts=1` re-execution across Leader `kill -9` / `SIGSTOP` failovers!
    pub fn record_activity_lease_started<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        attempt: u32,
        now_ms: u64,
    ) -> io::Result<u64> {
        let mut buf = [0u8; 32];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        buf[28..32].copy_from_slice(&attempt.max(1).to_le_bytes());
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_STARTED,
            REC_FLAG_HAS_EPOCH_TS,
            now_ms,
            &buf,
        )?;
        if let Some(slot_idx) = self.exec_index.find(&key) {
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.pending_commit_lsn = lsn;
            }
        }
        Ok(lsn)
    }

    /// Roll back a leased activity back to `ACT_STATE_QUEUED` when a gRPC poller disconnects before
    /// receiving its `PollActivityTaskQueueResponse`.
    pub fn abort_activity_lease_started<D: IoDriver>(
        &mut self,
        driver: &mut D,
        key: ExecutionKey,
        activity_id: u32,
        now_ms: u64,
    ) -> io::Result<u64> {
        let mut buf = [0u8; 28];
        buf[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
        buf[24..28].copy_from_slice(&activity_id.to_le_bytes());
        let lsn = self.stage_wal_record_at(
            driver,
            WAL_REC_ACTIVITY_LEASE_ABORTED,
            0,
            now_ms,
            &buf,
        )?;
        if let Some(slot_idx) = self.exec_index.find(&key) {
            let mut cancel_th = TimerHandle::NONE;
            let mut requeue = false;
            if let Some(slot) = self.executions.get_mut(slot_idx) {
                slot.pending_commit_lsn = lsn;
                let c = slot.extra_act_count as usize;
                for i in 0..c {
                    if slot.extra_act_ids[i] == activity_id
                        && (slot.extra_act_leased[i] & ACT_STATE_MASK) == ACT_STATE_LEASED
                    {
                        cancel_th = slot.extra_act_timers[i];
                        slot.extra_act_timers[i] = TimerHandle::NONE;
                        let cancel_bit = slot.extra_act_leased[i] & ACT_FLAG_CANCEL_REQUESTED;
                        let started_bit = if slot.extra_act_attempts[i] > 1 {
                            ACT_FLAG_WAS_STARTED
                        } else {
                            0
                        };
                        slot.extra_act_leased[i] = cancel_bit | started_bit | ACT_STATE_QUEUED;
                        requeue = true;
                        break;
                    }
                }
                slot.activity_task_leased = !slot.has_unleased_activity();
            }
            let _ = self.timers.cancel(cancel_th);
            if requeue {
                if self.cfg.cluster_size > 1 {
                    self.enqueue_on_quorum(lsn, slot_idx, false, true);
                } else {
                    self.push_act_ready(slot_idx);
                }
            }
        }
        Ok(lsn)
    }

    #[inline]
    pub fn has_ready_workflow_tasks(&self) -> bool {
        self.wf_ready.has_ready()
    }

    #[inline]
    pub fn has_ready_activity_tasks(&self) -> bool {
        self.act_ready.has_ready()
    }

    pub fn flush_staged_and_emit_replication<D: IoDriver>(
        &mut self,
        driver: &mut D,
        _out_net: Option<&mut Vec<ReplicationMsg>>,
    ) -> io::Result<Option<u64>> {
        self.pending_pre_repl.clear();
        if let Some(sealed_lsn) = self.wal.maybe_seal_and_submit(driver, &mut self.pool)? {
            self.pending_cas_repl.clear();
            return Ok(Some(sealed_lsn));
        }
        Ok(None)
    }

    /// Reap completions from `driver`, self-clocking the next staged WAL sector if waiting and
    /// releasing any tasks whose quorum commit LSN has been reached.
    pub fn poll_io_completions<D: IoDriver>(
        &mut self,
        driver: &mut D,
        min_complete: usize,
        mut out_net: Option<&mut Vec<ReplicationMsg>>,
    ) -> io::Result<usize> {
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 16];
        let mut deferred = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 16];
        let mut deferred_len = 0usize;
        let n = driver.flush_and_reap(min_complete, &mut cqes)?;
        for (idx, cqe) in cqes[..n].iter().enumerate() {
            if (cqe.user_data & WAL_COMPLETION_TAG_MASK) != WAL_WRITE_USER_DATA_TAG {
                if deferred_len < deferred.len() {
                    deferred[deferred_len] = *cqe;
                    deferred_len += 1;
                } else {
                    driver.stash_completion(*cqe);
                }
                continue;
            }
            let prev_next_lsn = self.wal.next_lsn();
            let done_opt = match self.wal.on_completion(*cqe, driver, &mut self.pool) {
                Ok(d) => d,
                Err(e) => {
                    for item in &deferred[..deferred_len] {
                        driver.stash_completion(*item);
                    }
                    for rem in &cqes[idx + 1..n] {
                        driver.stash_completion(*rem);
                    }
                    return Err(e);
                }
            };
            if self.wal.next_lsn() > prev_next_lsn {
                let _ = &mut out_net;
                self.pending_cas_repl.clear();
            }
            if let Some(done_lsn) = done_opt {
                if self.cfg.cluster_size == 1 || self.quorum.role() == ReplicaRole::Leader {
                    self.verified_term_lsn = Some(done_lsn);
                }
                if let Some(committed) = self.quorum.on_local_durable(done_lsn) {
                    self.release_quorum_wakeups(committed);
                }
                self.refresh_snapshot_completeness();
            }
        }
        for item in &deferred[..deferred_len] {
            driver.stash_completion(*item);
        }
        Ok(n.saturating_sub(deferred_len))
    }













    // ========================================================================
    // Deterministic Crash-Recovery & Follower Replay Applier
    // ========================================================================

    #[allow(clippy::too_many_arguments)]
    fn spill_sleeping_during_replay<D: IoDriver>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        cold: &mut ColdSleepStore,
        executions: &mut FixedSlab<ExecutionSlot>,
        act_deadlines: &mut FixedSlab<ActivityDeadlineSlot>,
        exec_index: &mut FixedExecTable,
        term_lru: &mut TermLruState,
        want: usize,
        skip_key: Option<ExecutionKey>,
    ) {
        let mut evicted = 0usize;
        let cap = executions.capacity();
        for idx in 0..cap {
            if evicted >= want {
                break;
            }
            let Some(s) = executions.get(idx).cloned() else {
                continue;
            };
            if skip_key == Some(s.key) {
                continue;
            }
            if s.status == ExecutionStatus::WaitingActivity
                && s.extra_act_count == 0
                && (s.user_timer_count as usize) <= MAX_COLD_SNAP_TIMERS
            {
                let mut snap = [0u8; COLD_SNAP_BUF_LEN];
                let snap_len = Self::encode_cold_slot(&s, &mut snap);
                if cold.evict_to_cold(driver, pool, s.key, &snap[..snap_len]).is_ok() {
                    let _ = exec_index.remove(&s.key);
                    let removed = executions.remove(idx).unwrap();
                    term_lru.unlink(executions, idx, removed.in_term_lru);
                    for k in 0..(removed.extra_act_count as usize) {
                        if removed.extra_act_dl_idx[k] != NO_DL_SLOT {
                            let _ = act_deadlines.remove(removed.extra_act_dl_idx[k] as u32);
                        }
                    }
                    evicted += 1;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_recovered_record<D: IoDriver>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        cold: &mut ColdSleepStore,
        lsn: u64,
        frame_hdr: RecordFrameHeader,
        payload: &[u8],
        now_ms: u64,
        executions: &mut FixedSlab<ExecutionSlot>,
        act_deadlines: &mut FixedSlab<ActivityDeadlineSlot>,
        exec_index: &mut FixedExecTable,
        dag: &mut DagArena,
        term_lru: &mut TermLruState,
    ) {
        if !matches!(
            frame_hdr.record_kind,
            WAL_REC_WORKFLOW_STARTED
                | WAL_REC_BRANCH_CHECKPOINT
                | WAL_REC_BRANCH_PRUNED
                | WAL_REC_LEADER_NOOP
                | WAL_REC_ARCHIVED_TERMINAL
                | WAL_REC_APP_META
        ) && payload.len() >= 24
        {
            let t_ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
            let t_root = u128::from_le_bytes(payload[4..20].try_into().unwrap());
            let t_branch = u32::from_le_bytes(payload[20..24].try_into().unwrap());
            let t_key = ExecutionKey {
                namespace_id: t_ns,
                root_exec_id: t_root,
                branch_id: t_branch,
            };
            if exec_index.find(&t_key).is_none() && cold.contains(&t_key) {
                if executions.available() == 0 {
                    term_lru.ensure_headroom(executions, exec_index, dag, 2, 2, 8, None);
                }
                if executions.available() == 0 {
                    Self::spill_sleeping_during_replay(
                        driver,
                        pool,
                        cold,
                        executions,
                        act_deadlines,
                        exec_index,
                        term_lru,
                        1,
                        Some(t_key),
                    );
                }
                if executions.available() > 0 {
                    let mut cbuf = [0u8; COLD_SNAP_BUF_LEN];
                    if let Ok(clen) = cold.wake_from_cold(driver, pool, &t_key, &mut cbuf) {
                        if clen >= 25 {
                            let slot = Self::decode_cold_slot(t_key, &cbuf[..clen], now_ms);
                            if let Some(s_idx) = executions.insert(slot) {
                                let _ = exec_index.insert(t_key, s_idx);
                            }
                        }
                    }
                }
            }
        }

        let has_cas = (frame_hdr.flags & REC_FLAG_HAS_CAS_TICKET) != 0;
        let rec_ts = if (frame_hdr.flags & REC_FLAG_HAS_EPOCH_TS) != 0 {
            frame_hdr.sequence
        } else {
            0
        };
        let same_turn_bit = if (frame_hdr.flags & REC_FLAG_SAME_TURN_CONT) != 0 {
            STEP_AUX_SAME_TURN_CONT
        } else {
            0
        };
        let rec_wft_started = decode_wft_started_from_flags(frame_hdr.flags, rec_ts);
        let find_idx =
            |key: &ExecutionKey, _execs: &FixedSlab<ExecutionSlot>, idx_tbl: &FixedExecTable| -> Option<u32> {
                idx_tbl.find(key)
            };

        if !matches!(
            frame_hdr.record_kind,
            WAL_REC_LEADER_NOOP
                | WAL_REC_BRANCH_PRUNED
                | WAL_REC_ARCHIVED_TERMINAL
                | WAL_REC_APP_META
                | WAL_REC_DIRTY_WFT_WAKEUP
                | WAL_REC_ACTIVITY_STARTED
                | WAL_REC_ACTIVITY_LEASE_ABORTED
        ) && (dag.steps_available() < 4 || dag.chunks_available() < 2)
        {
            let want_chunks = (dag.chunks_capacity() / 8).clamp(2, 2048).min(dag.chunks_capacity());
            let want_steps = (dag.steps_capacity() / 8).clamp(8, 8192).min(dag.steps_capacity());
            term_lru.ensure_headroom(
                executions,
                exec_index,
                dag,
                0,
                want_chunks,
                want_steps,
                None,
            );
        }

        match frame_hdr.record_kind {
            WAL_REC_WORKFLOW_STARTED if payload.len() >= 32 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let wf_type = u64::from_le_bytes(payload[20..28].try_into().unwrap());
                let body = &payload[32..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };

                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id: 0,
                };
                if find_idx(&key, executions, exec_index).is_some() || cold.contains(&key) {
                    return;
                }
                let want_slots = (executions.capacity() / 8).clamp(2, 1024);
                let want_chunks = (dag.chunks_capacity() / 8).clamp(4, 2048);
                let want_steps = (dag.steps_capacity() / 8).clamp(16, 8192);
                term_lru.ensure_headroom(
                    executions,
                    exec_index,
                    dag,
                    want_slots,
                    want_chunks,
                    want_steps,
                    None,
                );
                if executions.available() == 0 {
                    Self::spill_sleeping_during_replay(
                        driver,
                        pool,
                        cold,
                        executions,
                        act_deadlines,
                        exec_index,
                        term_lru,
                        2,
                        None,
                    );
                }

                if let Some(root_chunk) = dag.alloc_root_chunk(root_id, 0, lsn as u32) {
                    let _ = dag.append_step(
                        root_chunk,
                        HotStepEntry::from_payload(
                            0,
                            FusedStepKind::WorkflowStarted,
                            0,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_lsn(lsn),
                    );
                    let mut new_slot = ExecutionSlot::new_ready(
                        key,
                        wf_type,
                        root_chunk,
                        1,
                        now_ms.max(rec_ts),
                        lsn,
                    );
                    new_slot.billable_step_count =
                        u32::from(FusedStepKind::WorkflowStarted.is_billable_step());
                    if let Some(slot_idx) = executions.insert(new_slot) {
                        let _ = exec_index.insert(key, slot_idx);
                    } else {
                        let _ = dag.release_branch_chain(root_chunk);
                    }
                }
            }
            WAL_REC_BRANCH_CHECKPOINT if payload.len() >= 36 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let wf_type = u64::from_le_bytes(payload[24..32].try_into().unwrap());
                let body = &payload[36..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if find_idx(&key, executions, exec_index).is_some() || cold.contains(&key) {
                    return;
                }
                term_lru.ensure_headroom(executions, exec_index, dag, 2, 4, 16, None);
                if executions.available() == 0 {
                    Self::spill_sleeping_during_replay(
                        driver,
                        pool,
                        cold,
                        executions,
                        act_deadlines,
                        exec_index,
                        term_lru,
                        2,
                        None,
                    );
                }
                if let Some(b_chunk) = dag.alloc_root_chunk(root_id, branch_id, lsn as u32) {
                    let _ = dag.append_step(
                        b_chunk,
                        HotStepEntry::from_payload(
                            0,
                            FusedStepKind::WorkflowStarted,
                            0,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_lsn(lsn),
                    );
                    let mut new_slot = ExecutionSlot::new_ready(
                        key,
                        wf_type,
                        b_chunk,
                        1,
                        now_ms.max(rec_ts),
                        lsn,
                    );
                    new_slot.billable_step_count =
                        u32::from(FusedStepKind::WorkflowStarted.is_billable_step());
                    if let Some(slot_idx) = executions.insert(new_slot) {
                        let _ = exec_index.insert(key, slot_idx);
                    } else {
                        let _ = dag.release_branch_chain(b_chunk);
                    }
                }
            }
            WAL_REC_TURN_SCHEDULE_ACTIVITY if payload.len() >= 36 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let act_type = u32::from_le_bytes(payload[28..32].try_into().unwrap());
                let body = &payload[36..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let sched_at = if rec_ts > 0 { rec_ts } else { now_ms };
                    let dl_idx = act_deadlines
                        .insert(ActivityDeadlineSlot {
                            type_hash: act_type,
                            max_attempts: 0,
                            scheduled_at_ms: sched_at,
                            attempt_queued_at_ms: sched_at,
                            current_attempt_started_ms: 0,
                            retry_due_ms: 0,
                            schedule_to_close_ms: 0,
                            schedule_to_start_ms: 0,
                            start_to_close_ms: 30_000,
                            heartbeat_ms: 0,
                            last_heartbeat_ms: 0,
                            initial_backoff_ms: 0,
                            max_backoff_ms: 0,
                            backoff_coeff_x100: 0,
                            last_timeout_type: 0,
                        })
                        .map(|x| x.min((NO_DL_SLOT - 1) as u32) as u16)
                        .unwrap_or(NO_DL_SLOT);
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::ActivityScheduled);
                    slot.push_pending_activity_full(act_id, act_type, TimerHandle::NONE, dl_idx);
                    if same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            FusedStepKind::ActivityScheduled,
                            act_id,
                            same_turn_bit | 1,
                            body,
                            cas_t,
                        )
                        .with_activity_type_hash(act_type)
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_ACTIVITY_RETRY if payload.len() >= 40 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let next_att = u32::from_le_bytes(payload[28..32].try_into().unwrap());
                let backoff_ms = u64::from_le_bytes(payload[32..40].try_into().unwrap());
                let was_started = (frame_hdr.flags & REC_FLAG_ACT_WAS_STARTED) != 0;
                let last_timeout_type = ((frame_hdr.flags >> 4) & 0x0F) as u8;
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let due = if backoff_ms > 0 && rec_ts > 0 {
                        rec_ts.saturating_add(backoff_ms)
                    } else if backoff_ms == 0 && rec_ts > 0 {
                        rec_ts
                    } else {
                        0
                    };
                    let c = slot.extra_act_count as usize;
                    for i in 0..c {
                        if slot.extra_act_ids[i] == act_id {
                            slot.extra_act_attempts[i] = next_att.max(1);
                            let cancel_bit = slot.extra_act_leased[i] & ACT_FLAG_CANCEL_REQUESTED;
                            slot.extra_act_leased[i] = cancel_bit
                                | (if was_started { ACT_FLAG_WAS_STARTED } else { 0 })
                                | (if due > 0 { ACT_STATE_BACKOFF } else { ACT_STATE_QUEUED });
                            let dl_idx = slot.extra_act_dl_idx[i];
                            if dl_idx != NO_DL_SLOT {
                                if let Some(d) = act_deadlines.get_mut(dl_idx as u32) {
                                    d.retry_due_ms = due;
                                    d.last_timeout_type = last_timeout_type;
                                    if due > 0 {
                                        d.attempt_queued_at_ms = due;
                                    } else if rec_ts > 0 {
                                        d.attempt_queued_at_ms = rec_ts;
                                    }
                                }
                            }
                            break;
                        }
                    }
                    slot.activity_task_leased = !slot.has_unleased_activity();
                }
            }
            WAL_REC_ACTIVITY_STARTED if payload.len() >= 32 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let att = u32::from_le_bytes(payload[28..32].try_into().unwrap()).max(1);
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let c = slot.extra_act_count as usize;
                    for i in 0..c {
                        if slot.extra_act_ids[i] == act_id {
                            slot.extra_act_attempts[i] = att;
                            let cancel_bit = slot.extra_act_leased[i] & ACT_FLAG_CANCEL_REQUESTED;
                            slot.extra_act_leased[i] =
                                cancel_bit | ACT_FLAG_WAS_STARTED | ACT_STATE_LEASED;
                            let dl_idx = slot.extra_act_dl_idx[i];
                            if dl_idx != NO_DL_SLOT {
                                if let Some(d) = act_deadlines.get_mut(dl_idx as u32) {
                                    d.retry_due_ms = 0;
                                    if rec_ts > 0 {
                                        d.current_attempt_started_ms = rec_ts;
                                        d.last_heartbeat_ms = rec_ts;
                                    }
                                }
                            }
                            break;
                        }
                    }
                    slot.activity_task_leased = !slot.has_unleased_activity();
                }
            }
            WAL_REC_ACTIVITY_LEASE_ABORTED if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    slot.pending_commit_lsn = lsn;
                    let c = slot.extra_act_count as usize;
                    for i in 0..c {
                        if slot.extra_act_ids[i] == act_id {
                            let cancel_bit = slot.extra_act_leased[i] & ACT_FLAG_CANCEL_REQUESTED;
                            let started_bit = if slot.extra_act_attempts[i] > 1 {
                                ACT_FLAG_WAS_STARTED
                            } else {
                                0
                            };
                            slot.extra_act_leased[i] = cancel_bit | started_bit | ACT_STATE_QUEUED;
                            break;
                        }
                    }
                    slot.activity_task_leased = !slot.has_unleased_activity();
                }
            }
            WAL_REC_ACTIVITY_COMPLETED
            | WAL_REC_ACTIVITY_FAILED
            | WAL_REC_ACTIVITY_TIMED_OUT
            | WAL_REC_ACTIVITY_CANCELED
                if payload.len() >= 32 =>
            {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let declared_body_len =
                    u32::from_le_bytes(payload[28..32].try_into().unwrap()) as usize;
                let body_end = 32usize.saturating_add(declared_body_len).min(payload.len());
                let body = &payload[32..body_end];
                let act_started_ms = if (frame_hdr.flags & REC_FLAG_HAS_ACT_STARTED_TS) != 0
                    && payload.len() >= body_end.saturating_add(8)
                {
                    let raw_started =
                        u64::from_le_bytes(payload[body_end..body_end + 8].try_into().unwrap());
                    if rec_ts > 0 {
                        raw_started.min(rec_ts)
                    } else {
                        raw_started
                    }
                } else {
                    0
                };
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                let step_kind = match frame_hdr.record_kind {
                    WAL_REC_ACTIVITY_FAILED => FusedStepKind::ActivityFailed,
                    WAL_REC_ACTIVITY_TIMED_OUT => FusedStepKind::ActivityTimedOut,
                    WAL_REC_ACTIVITY_CANCELED => FusedStepKind::ActivityCanceled,
                    _ => FusedStepKind::ActivityCompleted,
                };
                let stored_att = ((frame_hdr.flags >> 8) & 0x3F) as u32;
                let was_started_flag = (frame_hdr.flags & REC_FLAG_ACT_WAS_STARTED) != 0;
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(step_kind);
                    let (removed_att, _, dl_idx, _) = slot.remove_pending_activity_full(act_id);
                    if dl_idx != NO_DL_SLOT {
                        let _ = act_deadlines.remove(dl_idx as u32);
                    }
                    let mut att = if stored_att == 63 && removed_att > 63 {
                        removed_att
                    } else if stored_att > 0 {
                        stored_att
                    } else {
                        removed_att
                    };
                    if matches!(
                        step_kind,
                        FusedStepKind::ActivityTimedOut | FusedStepKind::ActivityCanceled
                    ) && was_started_flag
                    {
                        att |= STEP_AUX_ACT_WAS_STARTED;
                    }
                    if step_kind == FusedStepKind::ActivityFailed {
                        let retry_state =
                            ((frame_hdr.flags >> REC_FLAG_ACT_RETRY_STATE_SHIFT) & 0x0F) as u32;
                        att = (att & !STEP_AUX_ACT_FLAG_BITS)
                            | (retry_state << STEP_AUX_ACT_RETRY_STATE_SHIFT);
                    }
                    slot.status = ExecutionStatus::WorkflowTurnReady;
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq, step_kind, act_id, att, body, cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(act_started_ms)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_ACTIVITY_CANCEL_REQUESTED if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let act_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::ActivityCancelRequested);
                    let c = slot.extra_act_count as usize;
                    for i in 0..c {
                        if slot.extra_act_ids[i] == act_id {
                            slot.extra_act_leased[i] |= ACT_FLAG_CANCEL_REQUESTED;
                            break;
                        }
                    }
                    if !slot.status.is_terminal()
                        && slot.status != ExecutionStatus::Pruned
                        && (same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady)
                    {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            FusedStepKind::ActivityCancelRequested,
                            act_id,
                            same_turn_bit,
                            &[],
                            None,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_CHILD_WORKFLOW_INITIATED
            | WAL_REC_CHILD_WORKFLOW_STARTED
            | WAL_REC_CHILD_WORKFLOW_START_FAILED
            | WAL_REC_CHILD_WORKFLOW_COMPLETED
            | WAL_REC_CHILD_WORKFLOW_FAILED
            | WAL_REC_CHILD_WORKFLOW_CANCELED
            | WAL_REC_CHILD_WORKFLOW_TERMINATED
            | WAL_REC_CANCEL_EXTERNAL_INITIATED
            | WAL_REC_EXTERNAL_CANCEL_REQUESTED
            | WAL_REC_SIGNAL_EXTERNAL_INITIATED
            | WAL_REC_SIGNAL_EXTERNAL_FAILED
            | WAL_REC_EXTERNAL_WORKFLOW_SIGNALED
            | WAL_REC_WORKFLOW_UPDATE_ACCEPTED
            | WAL_REC_WORKFLOW_UPDATE_COMPLETED
            | WAL_REC_CANCEL_EXTERNAL_FAILED
            | WAL_REC_CHILD_WORKFLOW_TIMED_OUT
                if payload.len() >= 32 =>
            {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let seq_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let body = &payload[32..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                let (step_k, is_turn_cmd) = match frame_hdr.record_kind {
                    WAL_REC_CHILD_WORKFLOW_INITIATED => {
                        (FusedStepKind::ChildWorkflowInitiated, true)
                    }
                    WAL_REC_CHILD_WORKFLOW_STARTED => (FusedStepKind::ChildWorkflowStarted, false),
                    WAL_REC_CHILD_WORKFLOW_START_FAILED => {
                        (FusedStepKind::ChildWorkflowStartFailed, false)
                    }
                    WAL_REC_CHILD_WORKFLOW_COMPLETED => {
                        (FusedStepKind::ChildWorkflowCompleted, false)
                    }
                    WAL_REC_CHILD_WORKFLOW_FAILED => (FusedStepKind::ChildWorkflowFailed, false),
                    WAL_REC_CHILD_WORKFLOW_CANCELED => {
                        (FusedStepKind::ChildWorkflowCanceled, false)
                    }
                    WAL_REC_CHILD_WORKFLOW_TERMINATED => {
                        (FusedStepKind::ChildWorkflowTerminated, false)
                    }
                    WAL_REC_CHILD_WORKFLOW_TIMED_OUT => {
                        (FusedStepKind::ChildWorkflowTimedOut, false)
                    }
                    WAL_REC_CANCEL_EXTERNAL_INITIATED => {
                        (FusedStepKind::CancelExternalInitiated, true)
                    }
                    WAL_REC_CANCEL_EXTERNAL_FAILED => {
                        (FusedStepKind::CancelExternalFailed, false)
                    }
                    WAL_REC_SIGNAL_EXTERNAL_INITIATED => {
                        (FusedStepKind::SignalExternalInitiated, true)
                    }
                    WAL_REC_SIGNAL_EXTERNAL_FAILED => {
                        (FusedStepKind::SignalExternalFailed, false)
                    }
                    WAL_REC_EXTERNAL_WORKFLOW_SIGNALED => {
                        (FusedStepKind::ExternalWorkflowSignaled, false)
                    }
                    WAL_REC_WORKFLOW_UPDATE_ACCEPTED => {
                        (FusedStepKind::WorkflowUpdateAccepted, true)
                    }
                    WAL_REC_WORKFLOW_UPDATE_COMPLETED => {
                        (FusedStepKind::WorkflowUpdateCompleted, true)
                    }
                    _ => (FusedStepKind::ExternalWorkflowCancelRequested, false),
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(step_k);
                    if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                        if is_turn_cmd {
                            if same_turn_bit == 0
                                || slot.status != ExecutionStatus::WorkflowTurnReady
                            {
                                slot.status = ExecutionStatus::WaitingActivity;
                            }
                        } else {
                            slot.status = ExecutionStatus::WorkflowTurnReady;
                        }
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let aux = if is_turn_cmd { same_turn_bit } else { 0 };
                    let wft_s = if is_turn_cmd { rec_wft_started } else { 0 };
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq, step_k, seq_id, aux, body, cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(wft_s)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_WORKFLOW_SIGNALED if payload.len() >= 32 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let sig_seq = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let body = &payload[32..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::WorkflowSignaled);
                    if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                        slot.status = ExecutionStatus::WorkflowTurnReady;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload(
                            seq,
                            FusedStepKind::WorkflowSignaled,
                            sig_seq,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_WORKFLOW_CANCEL_REQUESTED if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let body = &payload[28..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::WorkflowCancelRequested);
                    if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                        slot.status = ExecutionStatus::WorkflowTurnReady;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload(
                            seq,
                            FusedStepKind::WorkflowCancelRequested,
                            0,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_TIMER_CANCELED if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let timer_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::TimerCanceled);
                    let _ = slot.remove_user_timer(timer_id);
                    if same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            FusedStepKind::TimerCanceled,
                            timer_id,
                            same_turn_bit,
                            &[],
                            None,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_TURN_EMPTY if payload.len() >= 24 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::WorkflowTaskEmpty);
                    if !slot.status.is_terminal()
                        && slot.status != ExecutionStatus::Pruned
                        && (same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady)
                    {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload(
                            seq,
                            FusedStepKind::WorkflowTaskEmpty,
                            0,
                            &[],
                            None,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_MARKER_RECORDED | WAL_REC_UPSERT_SEARCH_ATTRIBUTES if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let body = &payload[28..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                let step_k = if frame_hdr.record_kind == WAL_REC_UPSERT_SEARCH_ATTRIBUTES {
                    FusedStepKind::UpsertSearchAttributes
                } else {
                    FusedStepKind::MarkerRecorded
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(step_k);
                    if !slot.status.is_terminal()
                        && slot.status != ExecutionStatus::Pruned
                        && (same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady)
                    {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            step_k,
                            0,
                            same_turn_bit,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_WORKFLOW_COMPLETED
            | WAL_REC_WORKFLOW_FAILED
            | WAL_REC_WORKFLOW_CANCELED
            | WAL_REC_WORKFLOW_TERMINATED
            | WAL_REC_WORKFLOW_TIMED_OUT
            | WAL_REC_WORKFLOW_CONTINUED_AS_NEW
                if payload.len() >= 28 =>
            {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let body = &payload[28..];
                let cas_t = if has_cas {
                    CasTicket::from_bytes(body)
                } else {
                    None
                };
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                let (term_st, step_k) = match frame_hdr.record_kind {
                    WAL_REC_WORKFLOW_FAILED => (ExecutionStatus::Failed, FusedStepKind::WorkflowFailed),
                    WAL_REC_WORKFLOW_CANCELED => {
                        (ExecutionStatus::Canceled, FusedStepKind::WorkflowCanceled)
                    }
                    WAL_REC_WORKFLOW_TERMINATED => {
                        (ExecutionStatus::Terminated, FusedStepKind::WorkflowTerminated)
                    }
                    WAL_REC_WORKFLOW_TIMED_OUT => {
                        (ExecutionStatus::TimedOut, FusedStepKind::WorkflowTimedOut)
                    }
                    WAL_REC_WORKFLOW_CONTINUED_AS_NEW => (
                        ExecutionStatus::ContinuedAsNew,
                        FusedStepKind::WorkflowContinuedAsNew,
                    ),
                    _ => (ExecutionStatus::Completed, FusedStepKind::WorkflowCompleted),
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    for k in 0..(slot.extra_act_count as usize) {
                        if slot.extra_act_dl_idx[k] != NO_DL_SLOT {
                            let _ = act_deadlines.remove(slot.extra_act_dl_idx[k] as u32);
                            slot.extra_act_dl_idx[k] = NO_DL_SLOT;
                        }
                    }
                    let seq = slot.alloc_step_seq(step_k);
                    slot.extra_act_count = 0;
                    slot.extra_act_ids = SmallBuf::filled(0);
                    slot.extra_act_attempts = SmallBuf::filled(0);
                    slot.extra_act_leased = SmallBuf::filled(ACT_STATE_QUEUED);
                    slot.pending_activity_id = 0;
                    slot.pending_activity_type_hash = 0;
                    slot.activity_attempt = 0;
                    slot.user_timer_count = 0;
                    slot.user_timer_ids = SmallBuf::filled(0);
                    slot.user_timer_handles = SmallBuf::filled(TimerHandle::NONE);
                    slot.user_sleep_timer = TimerHandle::NONE;
                    slot.dirty_wft_wakeup = false;
                    slot.status = term_st;
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let wft_s = if matches!(
                        step_k,
                        FusedStepKind::WorkflowTerminated | FusedStepKind::WorkflowTimedOut
                    ) {
                        0
                    } else {
                        rec_wft_started
                    };
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            step_k,
                            0,
                            same_turn_bit,
                            body,
                            cas_t,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(wft_s)
                        .with_lsn(lsn),
                    );
                    term_lru.push(executions, slot_idx);
                }
            }
            WAL_REC_FORK_COMMITTED if payload.len() >= 32 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let parent_branch = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let first_branch_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let n = u32::from_le_bytes(payload[28..32].try_into().unwrap()) as usize;
                if n == 0
                    || n > 128
                    || first_branch_id == 0
                    || first_branch_id.checked_add(n as u32).is_none()
                {
                    return;
                }
                let wake_timers = (frame_hdr.flags & REC_FLAG_WAKE_FORK_TIMERS) != 0;
                let step_headroom = if wake_timers {
                    ((n as u32) * 16) + 16
                } else {
                    ((n as u32) * 4) + 16
                };
                term_lru.ensure_headroom(
                    executions,
                    exec_index,
                    dag,
                    (n as u32) + 2,
                    (n as u32) + 2,
                    step_headroom,
                    None,
                );
                let parent_key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id: parent_branch,
                };
                if (executions.available() as usize) < n {
                    let need = n.saturating_sub(executions.available() as usize) + 2;
                    Self::spill_sleeping_during_replay(
                        driver,
                        pool,
                        cold,
                        executions,
                        act_deadlines,
                        exec_index,
                        term_lru,
                        need,
                        Some(parent_key),
                    );
                }
                if let Some(p_idx) = find_idx(&parent_key, executions, exec_index) {
                    let p_snap = executions.get(p_idx).unwrap().clone();
                    let (reuse_empty, ancestor) = {
                        let hc = dag.get_chunk(p_snap.dag_head_chunk_idx).unwrap();
                        if hc.step_count == 0 && hc.parent_slab_idx != INVALID_SLAB_IDX {
                            (true, hc.parent_slab_idx)
                        } else {
                            (false, p_snap.dag_head_chunk_idx)
                        }
                    };
                    let mut child_chunks = [INVALID_SLAB_IDX; 129];
                    let ok = if reuse_empty {
                        n <= 128
                            && dag.fork_chunk(
                                ancestor,
                                first_branch_id,
                                0,
                                lsn as u32,
                                &mut child_chunks[1..n + 1],
                            )
                    } else {
                        let res = n <= 128
                            && dag.fork_chunk_with_trunk(
                                ancestor,
                                parent_branch,
                                first_branch_id,
                                0,
                                lsn as u32,
                                &mut child_chunks[..n + 1],
                            );
                        if res {
                            executions.get_mut(p_idx).unwrap().dag_head_chunk_idx = child_chunks[0];
                            let _ = dag.release_branch_chain_single_ref_adjust(ancestor);
                        }
                        res
                    };
                    if ok {
                        let mut active_tids =
                            SmallBuf::<u32, 32, MAX_USER_TIMERS_PER_EXEC>::filled(0);
                        let mut active_cnt = 0usize;
                        if matches!(
                            p_snap.status,
                            ExecutionStatus::WaitingActivity | ExecutionStatus::WorkflowTurnReady
                        ) {
                            dag.visit_lineage_steps(ancestor, |_, st| match st.kind {
                                FusedStepKind::TimerStarted => {
                                    let tid = st.activity_or_timer_id;
                                    if !active_tids[..active_cnt].contains(&tid)
                                        && active_cnt < MAX_USER_TIMERS_PER_EXEC
                                    {
                                        active_tids[active_cnt] = tid;
                                        active_cnt += 1;
                                    }
                                }
                                FusedStepKind::TimerFired | FusedStepKind::TimerCanceled => {
                                    let tid = st.activity_or_timer_id;
                                    if let Some(pos) =
                                        active_tids[..active_cnt].iter().position(|&x| x == tid)
                                    {
                                        active_tids[pos] = active_tids[active_cnt - 1];
                                        active_cnt -= 1;
                                    }
                                }
                                _ => {}
                            });
                        }
                        let fork_ts = if rec_ts > 0 { rec_ts } else { now_ms };
                        let act_cnt = p_snap.extra_act_count as usize;
                        for i in 0..n {
                            let child_key = ExecutionKey {
                                namespace_id: ns,
                                root_exec_id: root_id,
                                branch_id: first_branch_id + (i as u32),
                            };
                            let mut c_seq = p_snap.next_step_seq;
                            let child_ready = if wake_timers && active_cnt > 0 {
                                for &tid in &active_tids[..active_cnt] {
                                    let _ = dag.append_step(
                                        child_chunks[i + 1],
                                        HotStepEntry::from_payload(
                                            c_seq,
                                            FusedStepKind::TimerFired,
                                            tid,
                                            &[],
                                            None,
                                        )
                                        .with_ts(rec_ts)
                                        .with_lsn(lsn),
                                    );
                                    c_seq += 1;
                                }
                                true
                            } else {
                                p_snap.status == ExecutionStatus::WorkflowTurnReady
                            };
                            let mut c_slot = ExecutionSlot::new_ready(
                                child_key,
                                p_snap.workflow_type_hash,
                                child_chunks[i + 1],
                                c_seq,
                                now_ms.max(rec_ts),
                                lsn,
                            );
                            c_slot.billable_step_count = p_snap.billable_step_count;
                            c_slot.wf_tq_hash = p_snap.wf_tq_hash;
                            if !child_ready {
                                c_slot.status = ExecutionStatus::WaitingActivity;
                            }
                            if !wake_timers && active_cnt > 0 {
                                for &tid in &active_tids[..active_cnt] {
                                    let _ = c_slot.upsert_user_timer(tid, TimerHandle::NONE);
                                }
                            }
                            if act_cnt > 0 && executions.available() > 0 {
                                c_slot.act_tq_hash = p_snap.act_tq_hash;
                                c_slot.act_tq_dirty = p_snap.act_tq_dirty;
                                for k in 0..act_cnt {
                                    let act_id = p_snap.extra_act_ids[k];
                                    let cancel_bit =
                                        p_snap.extra_act_leased[k] & ACT_FLAG_CANCEL_REQUESTED;
                                    let p_dl_idx = p_snap.extra_act_dl_idx[k];
                                    let (type_hash, c_dl_idx) = if p_dl_idx != NO_DL_SLOT {
                                        if let Some(mut d) =
                                            act_deadlines.get(p_dl_idx as u32).copied()
                                        {
                                            d.scheduled_at_ms = fork_ts;
                                            d.attempt_queued_at_ms = fork_ts;
                                            d.current_attempt_started_ms = 0;
                                            d.last_heartbeat_ms = 0;
                                            d.retry_due_ms = 0;
                                            d.last_timeout_type = 0;
                                            let th = d.type_hash;
                                            let idx = act_deadlines
                                                .insert(d)
                                                .map(|x| {
                                                    if x < (NO_DL_SLOT as u32) {
                                                        x as u16
                                                    } else {
                                                        NO_DL_SLOT
                                                    }
                                                })
                                                .unwrap_or(NO_DL_SLOT);
                                            (th, idx)
                                        } else {
                                            (p_snap.pending_activity_type_hash, NO_DL_SLOT)
                                        }
                                    } else {
                                        (p_snap.pending_activity_type_hash, NO_DL_SLOT)
                                    };
                                    c_slot.push_pending_activity_full(
                                        act_id,
                                        type_hash,
                                        TimerHandle::NONE,
                                        c_dl_idx,
                                    );
                                    if cancel_bit != 0 {
                                        let pos = (c_slot.extra_act_count as usize).saturating_sub(1);
                                        if pos < (c_slot.extra_act_count as usize)
                                            && c_slot.extra_act_ids[pos] == act_id
                                        {
                                            c_slot.extra_act_leased[pos] =
                                                cancel_bit | ACT_STATE_QUEUED;
                                        }
                                    }
                                }
                            }
                            if let Some(c_idx) = executions.insert(c_slot) {
                                let _ = exec_index.insert(child_key, c_idx);
                            } else {
                                let _ = dag.release_branch_chain(child_chunks[i + 1]);
                            }
                        }
                    }
                }
            }
            WAL_REC_BRANCH_PRUNED if payload.len() >= 24 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = exec_index.remove(&key) {
                    if let Some(removed) = executions.remove(slot_idx) {
                        term_lru.unlink(executions, slot_idx, removed.in_term_lru);
                        for k in 0..(removed.extra_act_count as usize) {
                            if removed.extra_act_dl_idx[k] != NO_DL_SLOT {
                                let _ = act_deadlines.remove(removed.extra_act_dl_idx[k] as u32);
                            }
                        }
                        let _ = dag.release_branch_chain(removed.dag_head_chunk_idx);
                    }
                    let _ = term_lru.remove_archived(&key);
                } else if cold.contains(&key) {
                    let mut cbuf = [0u8; COLD_SNAP_BUF_LEN];
                    if let Ok(clen) = cold.wake_from_cold(driver, pool, &key, &mut cbuf) {
                        if clen >= 25 {
                            let cold_slot = Self::decode_cold_slot(key, &cbuf[..clen], now_ms);
                            let _ = dag.release_branch_chain(cold_slot.dag_head_chunk_idx);
                        }
                    }
                    let _ = term_lru.remove_archived(&key);
                } else {
                    let _ = term_lru.remove_archived(&key);
                }
            }
            WAL_REC_TIMER_FIRED if payload.len() >= 28 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let aux_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::TimerFired);
                    let _ = slot.remove_user_timer(aux_id);
                    if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                        slot.status = ExecutionStatus::WorkflowTurnReady;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload(seq, FusedStepKind::TimerFired, aux_id, &[], None)
                            .with_ts(rec_ts)
                            .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_TURN_START_TIMER if payload.len() >= 36 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let timer_id = u32::from_le_bytes(payload[24..28].try_into().unwrap());
                let dur_ms = u64::from_le_bytes(payload[28..36].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    let seq = slot.alloc_step_seq(FusedStepKind::TimerStarted);
                    let _ = slot.upsert_user_timer(timer_id, TimerHandle::NONE);
                    if same_turn_bit == 0 || slot.status != ExecutionStatus::WorkflowTurnReady {
                        slot.status = ExecutionStatus::WaitingActivity;
                    }
                    slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                    slot.pending_commit_lsn = lsn;
                    let chunk = slot.dag_head_chunk_idx;
                    let dur_u32 = (dur_ms.min(0x3FFF_FFFF) as u32) | same_turn_bit;
                    let dur_le = dur_ms.to_le_bytes();
                    let _ = dag.append_step(
                        chunk,
                        HotStepEntry::from_payload_with_aux(
                            seq,
                            FusedStepKind::TimerStarted,
                            timer_id,
                            dur_u32,
                            &dur_le,
                            None,
                        )
                        .with_ts(rec_ts)
                        .with_wft_started(rec_wft_started)
                        .with_lsn(lsn),
                    );
                }
            }
            WAL_REC_ARCHIVED_TERMINAL if payload.len() >= 81 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let wf_type = u64::from_le_bytes(payload[24..32].try_into().unwrap());
                let created_lsn = u64::from_le_bytes(payload[32..40].try_into().unwrap());
                let closed_lsn = u64::from_le_bytes(payload[40..48].try_into().unwrap());
                let started_at_ms = u64::from_le_bytes(payload[48..56].try_into().unwrap());
                let closed_at_ms = u64::from_le_bytes(payload[56..64].try_into().unwrap());
                let last_step_seq = u32::from_le_bytes(payload[64..68].try_into().unwrap());
                let status_raw = payload[68];
                let payload_evicted = payload[69] != 0;
                let wft_started_ms = u64::from_le_bytes(payload[71..79].try_into().unwrap());
                let declared_len =
                    (u16::from_le_bytes(payload[79..81].try_into().unwrap()) as usize).min(256);
                let avail_len = payload.len().saturating_sub(81).min(declared_len);
                let billable_step_count =
                    if payload[70] == 1 && payload.len() >= 81 + avail_len + 4 {
                        u32::from_le_bytes(
                            payload[81 + avail_len..85 + avail_len].try_into().unwrap(),
                        )
                    } else {
                        0
                    };
                let mut inline_bytes = [0u8; 256];
                inline_bytes[..avail_len].copy_from_slice(&payload[81..81 + avail_len]);
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if find_idx(&key, executions, exec_index).is_none() && !cold.contains(&key) {
                    term_lru.insert_archived(ArchivedTerminalSummary {
                        key,
                        workflow_type_hash: wf_type,
                        created_lsn,
                        closed_lsn,
                        started_at_ms,
                        closed_at_ms,
                        wft_started_ms,
                        last_step_seq,
                        billable_step_count,
                        inline_len: avail_len as u16,
                        status_raw,
                        is_cas_ticket: has_cas && avail_len >= 40,
                        payload_evicted,
                        inline_bytes,
                    });
                }
            }
            WAL_REC_DIRTY_WFT_WAKEUP if payload.len() >= 24 => {
                let ns = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                let root_id = u128::from_le_bytes(payload[4..20].try_into().unwrap());
                let branch_id = u32::from_le_bytes(payload[20..24].try_into().unwrap());
                let key = ExecutionKey {
                    namespace_id: ns,
                    root_exec_id: root_id,
                    branch_id,
                };
                if let Some(slot_idx) = find_idx(&key, executions, exec_index) {
                    let slot = executions.get_mut(slot_idx).unwrap();
                    if !slot.status.is_terminal() && slot.status != ExecutionStatus::Pruned {
                        slot.status = ExecutionStatus::WorkflowTurnReady;
                        slot.last_active_ms = slot.last_active_ms.max(rec_ts);
                        slot.pending_commit_lsn = lsn;
                    }
                }
            }
            _ => {}
        }
    }
}

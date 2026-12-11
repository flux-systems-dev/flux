//! Intrusive 64-byte `DagChunkNode` Copy-on-Write Merkle-DAG enabling ~2µs `workflow.fork(N)`
//! with non-atomic single-core reference counting and zero-copy scatter-gather ancestor replay.

use flux_io::{FixedSlab, HugeArena, INVALID_SLAB_IDX};
use flux_wal::CasTicket;
use std::mem::{align_of, size_of};
use xxhash_rust::xxh3::xxh3_128;

pub const DAG_FLAG_RUNNING: u32 = 1 << 0;
pub const DAG_FLAG_SEALED: u32 = 1 << 1;
pub const DAG_FLAG_SLEEPING_EVICTED: u32 = 1 << 2;
pub const DAG_FLAG_COMMITTED: u32 = 1 << 3;
pub const DAG_FLAG_ABORTED: u32 = 1 << 4;
pub const PAYLOAD_CAS_MSB: u32 = 1 << 31;
/// Set on `HotStepEntry::aux_attempt_or_ms` when multiple commands are emitted inside the
/// same `RespondWorkflowTaskCompleted` batch (e.g. `asyncio.gather` or `CancelTimer + ScheduleActivity`).
pub const STEP_AUX_SAME_TURN_CONT: u32 = 1 << 31;
/// Set on `FusedStepKind::ActivityTimedOut` when the activity was started on a worker before timing out.
pub const STEP_AUX_ACT_WAS_STARTED: u32 = 1 << 30;
/// `FusedStepKind::ActivityFailed` keeps the `RetryState` the activity closed with in these bits
/// (`0` = not recorded, as written by builds that predate it). The attempt stays in the low 24 bits.
pub const STEP_AUX_ACT_RETRY_STATE_SHIFT: u32 = 24;
pub const STEP_AUX_ACT_RETRY_STATE_MASK: u32 = 0x0F << STEP_AUX_ACT_RETRY_STATE_SHIFT;
/// Every flag bit that shares `aux_attempt_or_ms` with an activity attempt number.
pub const STEP_AUX_ACT_FLAG_BITS: u32 =
    STEP_AUX_SAME_TURN_CONT | STEP_AUX_ACT_WAS_STARTED | STEP_AUX_ACT_RETRY_STATE_MASK;

/// Exact 64-byte (1 CPU cache line) intrusive Merkle-DAG node matching the architecture spec.
///
/// Because `route_virtual_shard(namespace_id, root_exec_id)` pins the root workflow and all `N`
/// forked branches onto ONE physical core, `ref_count` requires NO atomic `LOCK` prefix!
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DagChunkNode {
    /// 0..16: 128-bit content hash over packed steps for deterministic replay verification.
    pub chunk_blake3_128: [u8; 16],
    /// 16..32: Root workflow UUIDv7 / u128 identifier.
    pub root_exec_id: u128,
    /// 32..36: Shared ancestor chunk index in `FixedSlab<DagChunkNode>` (`INVALID_SLAB_IDX` if root).
    pub parent_slab_idx: u32,
    /// 36..40: 4 KiB sector offset inside WAL/Cold segment (or hot step chain head index).
    pub wal_sector_offset: u32,
    /// 40..44: Monotonic WAL/Cold segment identifier.
    pub wal_segment_id: u32,
    /// 44..48: `0` for main trunk; `1..=N` for speculative branches.
    pub branch_id: u32,
    /// 48..52: Starting logical workflow step sequence in this chunk.
    pub step_seq_start: u32,
    /// 52..54: Number of fused steps recorded in this chunk.
    pub step_count: u16,
    /// 54..56: Non-atomic single-core reference count across active descendant branches.
    pub ref_count: u16,
    /// 56..60: Inline payload byte length (or `PAYLOAD_CAS_MSB | 40` if backed by `CasTicket`).
    pub payload_inline_len: u32,
    /// 60..64: Bitflags (`DAG_FLAG_*`) + intrusive hot-step list head in upper/auxiliary table.
    pub status_flags: u32,
}

const _: () = assert!(size_of::<DagChunkNode>() == 64);
const _: () = assert!(align_of::<DagChunkNode>() == 64);

/// Kind of fused state transition recorded inside a DAG step.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FusedStepKind {
    WorkflowStarted = 1,
    ActivityScheduled = 2,
    ActivityCompleted = 3,
    TimerFired = 4,
    WorkflowCompleted = 5,
    TimerStarted = 6,
    WorkflowSignaled = 7,
    TimerCanceled = 8,
    ActivityFailed = 9,
    WorkflowTaskEmpty = 10,
    WorkflowFailed = 11,
    WorkflowCancelRequested = 12,
    WorkflowCanceled = 13,
    MarkerRecorded = 14,
    WorkflowContinuedAsNew = 15,
    WorkflowTerminated = 16,
    ActivityTimedOut = 17,
    UpsertSearchAttributes = 18,
    ActivityCancelRequested = 19,
    ActivityCanceled = 20,
    ChildWorkflowInitiated = 21,
    ChildWorkflowStarted = 22,
    ChildWorkflowStartFailed = 23,
    ChildWorkflowCompleted = 24,
    ChildWorkflowFailed = 25,
    ChildWorkflowCanceled = 26,
    ChildWorkflowTerminated = 27,
    CancelExternalInitiated = 28,
    ExternalWorkflowCancelRequested = 29,
    SignalExternalInitiated = 30,
    SignalExternalFailed = 31,
    ExternalWorkflowSignaled = 32,
    WorkflowUpdateAccepted = 33,
    WorkflowUpdateCompleted = 34,
    CancelExternalFailed = 35,
    WorkflowTimedOut = 36,
    ChildWorkflowTimedOut = 37,
}

impl FusedStepKind {
    /// Returns `true` iff this fused step corresponds to a billable user/workflow action,
    /// excluding internal engine completions, timer firings, timeouts, cancellations, and
    /// empty workflow turns.
    #[inline]
    pub const fn is_billable_step(self) -> bool {
        match self {
            Self::WorkflowStarted
            | Self::ActivityScheduled
            | Self::TimerStarted
            | Self::WorkflowSignaled
            | Self::MarkerRecorded
            | Self::WorkflowContinuedAsNew
            | Self::UpsertSearchAttributes
            | Self::ChildWorkflowInitiated
            | Self::SignalExternalInitiated
            | Self::WorkflowUpdateAccepted => true,

            Self::ActivityCompleted
            | Self::TimerFired
            | Self::WorkflowCompleted
            | Self::TimerCanceled
            | Self::ActivityFailed
            | Self::WorkflowTaskEmpty
            | Self::WorkflowFailed
            | Self::WorkflowCancelRequested
            | Self::WorkflowCanceled
            | Self::WorkflowTerminated
            | Self::ActivityTimedOut
            | Self::ActivityCancelRequested
            | Self::ActivityCanceled
            | Self::ChildWorkflowStarted
            | Self::ChildWorkflowStartFailed
            | Self::ChildWorkflowCompleted
            | Self::ChildWorkflowFailed
            | Self::ChildWorkflowCanceled
            | Self::ChildWorkflowTerminated
            | Self::CancelExternalInitiated
            | Self::ExternalWorkflowCancelRequested
            | Self::SignalExternalFailed
            | Self::ExternalWorkflowSignaled
            | Self::WorkflowUpdateCompleted
            | Self::CancelExternalFailed
            | Self::WorkflowTimedOut
            | Self::ChildWorkflowTimedOut => false,
        }
    }
}

/// Compact in-arena step transition node linked to a `DagChunkNode` so hot workflows and
/// forked branches replay ancestor steps straight from L2/L3 cache with zero NVMe reads
/// and zero byte duplication across branches.
#[derive(Clone, Copy, Debug)]
pub struct HotStepEntry {
    pub next_step_slab_idx: u32,
    pub step_seq: u32,
    pub kind: FusedStepKind,
    pub is_cas_ticket: bool,
    pub inline_len: u16,
    pub activity_or_timer_id: u32,
    pub aux_attempt_or_ms: u32,
    pub activity_type_hash: u32,
    pub timestamp_ms: u64,
    pub wft_started_ms: u64,
    pub lsn: u64,
    /// Stores inline payload (`<= 256B`) OR 40-byte `CasTicket`.
    pub inline_bytes: [u8; 256],
}

impl HotStepEntry {
    pub fn from_payload(
        step_seq: u32,
        kind: FusedStepKind,
        activity_or_timer_id: u32,
        payload: &[u8],
        cas_ticket: Option<CasTicket>,
    ) -> Self {
        Self::from_payload_with_aux(
            step_seq,
            kind,
            activity_or_timer_id,
            1,
            payload,
            cas_ticket,
        )
    }

    pub fn from_payload_with_aux(
        step_seq: u32,
        kind: FusedStepKind,
        activity_or_timer_id: u32,
        aux_attempt_or_ms: u32,
        payload: &[u8],
        cas_ticket: Option<CasTicket>,
    ) -> Self {
        let mut inline_bytes = [0u8; 256];
        let (is_cas_ticket, inline_len) = if let Some(ticket) = cas_ticket {
            let raw = ticket.to_bytes();
            inline_bytes[..40].copy_from_slice(&raw);
            (true, 40u16)
        } else {
            let copy_len = payload.len().min(256);
            inline_bytes[..copy_len].copy_from_slice(&payload[..copy_len]);
            (false, copy_len as u16)
        };

        Self {
            next_step_slab_idx: INVALID_SLAB_IDX,
            step_seq,
            kind,
            is_cas_ticket,
            inline_len,
            activity_or_timer_id,
            aux_attempt_or_ms,
            activity_type_hash: 0,
            timestamp_ms: 0,
            wft_started_ms: 0,
            lsn: 0,
            inline_bytes,
        }
    }

    #[inline]
    pub fn with_activity_type_hash(mut self, activity_type_hash: u32) -> Self {
        self.activity_type_hash = activity_type_hash;
        self
    }

    #[inline]
    pub fn with_ts(mut self, timestamp_ms: u64) -> Self {
        self.timestamp_ms = timestamp_ms;
        self
    }

    #[inline]
    pub fn with_wft_started(mut self, wft_started_ms: u64) -> Self {
        self.wft_started_ms = wft_started_ms;
        self
    }

    #[inline]
    pub fn with_lsn(mut self, lsn: u64) -> Self {
        self.lsn = lsn;
        self
    }

    #[inline]
    pub fn payload_slice(&self) -> &[u8] {
        &self.inline_bytes[..self.inline_len as usize]
    }

    #[inline]
    pub fn timer_duration_ms(&self) -> u64 {
        if self.inline_len >= 8 && !self.is_cas_ticket {
            u64::from_le_bytes(self.inline_bytes[0..8].try_into().unwrap())
        } else {
            (self.aux_attempt_or_ms & !(STEP_AUX_SAME_TURN_CONT | STEP_AUX_ACT_WAS_STARTED)) as u64
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct ChunkStepListMeta {
    head_step_idx: u32,
    tail_step_idx: u32,
}

/// Single-core Copy-on-Write Merkle-DAG arena managing `DagChunkNode`s and zero-copy ancestor chains.
/// 100% of backing storage lives inside the boot-time pre-faulted `HugeArena`.
pub struct DagArena {
    chunks: FixedSlab<DagChunkNode>,
    chunk_lists: std::ptr::NonNull<[ChunkStepListMeta]>,
    steps: FixedSlab<HotStepEntry>,
    cas_step_bitmap: std::ptr::NonNull<[u64]>,
}

// SAFETY: Exclusively owned by a single shard core; backing `HugeArena` lives inside `ShardCore`.
unsafe impl Send for DagArena {}

impl DagArena {
    pub fn from_arena(
        arena: &mut HugeArena,
        max_chunks: u32,
        max_hot_steps: u32,
    ) -> Self {
        let chunks = FixedSlab::from_arena(arena, max_chunks);
        let steps = FixedSlab::from_arena(arena, max_hot_steps);
        // SAFETY: `ChunkStepListMeta` is two `u32`s (`#[repr(C)]`), valid when zeroed and initialized below.
        let mut chunk_lists =
            unsafe { arena.alloc_zeroed_slice::<ChunkStepListMeta>(max_chunks as usize) };
        {
            // SAFETY: Exclusively owned right after allocation.
            let slice = unsafe { chunk_lists.as_mut() };
            slice.fill(ChunkStepListMeta {
                head_step_idx: INVALID_SLAB_IDX,
                tail_step_idx: INVALID_SLAB_IDX,
            });
        }
        let bitmap_words = (max_hot_steps as usize).div_ceil(64).max(1);
        // SAFETY: `u64` is POD and valid when zeroed.
        let cas_step_bitmap = unsafe { arena.alloc_zeroed_slice::<u64>(bitmap_words) };
        Self {
            chunks,
            chunk_lists,
            steps,
            cas_step_bitmap,
        }
    }

    #[inline]
    fn list_meta(&self, chunk_idx: u32) -> &ChunkStepListMeta {
        // SAFETY: `self.chunk_lists` is valid for the lifetime of `self`.
        let slice = unsafe { self.chunk_lists.as_ref() };
        assert!(
            (chunk_idx as usize) < slice.len(),
            "DagArena chunk_idx {chunk_idx} out of bounds (len={})",
            slice.len()
        );
        &slice[chunk_idx as usize]
    }

    #[inline]
    fn list_meta_mut(&mut self, chunk_idx: u32) -> &mut ChunkStepListMeta {
        // SAFETY: Exclusive `&mut self` access.
        let slice = unsafe { self.chunk_lists.as_mut() };
        assert!(
            (chunk_idx as usize) < slice.len(),
            "DagArena chunk_idx {chunk_idx} out of bounds (len={})",
            slice.len()
        );
        &mut slice[chunk_idx as usize]
    }

    #[inline]
    pub fn live_chunks(&self) -> u32 {
        self.chunks.len()
    }

    #[inline]
    pub fn live_hot_steps(&self) -> u32 {
        self.steps.len()
    }

    #[inline]
    pub fn chunks_available(&self) -> u32 {
        self.chunks.available()
    }

    #[inline]
    pub fn steps_available(&self) -> u32 {
        self.steps.available()
    }

    #[inline]
    pub fn chunks_capacity(&self) -> u32 {
        self.chunks.capacity()
    }

    #[inline]
    pub fn steps_capacity(&self) -> u32 {
        self.steps.capacity()
    }

    /// Return the first step (`WorkflowStarted`) of the root trunk of `chunk_idx` in O(depth).
    #[inline]
    pub fn first_step_of_lineage(&self, mut chunk_idx: u32) -> Option<&HotStepEntry> {
        let max_depth = self.chunks.capacity();
        let mut guard = 0u32;
        while chunk_idx != INVALID_SLAB_IDX && guard <= max_depth {
            let node = self.chunks.get(chunk_idx)?;
            if node.parent_slab_idx == INVALID_SLAB_IDX {
                let head = self.list_meta(chunk_idx).head_step_idx;
                return self.steps.get(head);
            }
            chunk_idx = node.parent_slab_idx;
            guard += 1;
        }
        None
    }

    /// Return the most recently appended step along `chunk_idx` (typically its terminal step) in O(1).
    #[inline]
    pub fn last_step_of_lineage(&self, mut chunk_idx: u32) -> Option<&HotStepEntry> {
        let max_depth = self.chunks.capacity();
        let mut guard = 0u32;
        while chunk_idx != INVALID_SLAB_IDX && guard <= max_depth {
            let tail = self.list_meta(chunk_idx).tail_step_idx;
            if tail != INVALID_SLAB_IDX {
                return self.steps.get(tail);
            }
            chunk_idx = self.chunks.get(chunk_idx)?.parent_slab_idx;
            guard += 1;
        }
        None
    }

    /// Visit every `CasTicket` currently referenced by any live `HotStepEntry` in the arena (`0` allocs).
    #[inline]
    pub fn for_each_live_cas_ticket<F: FnMut(CasTicket)>(&self, mut f: F) {
        // SAFETY: `cas_step_bitmap` is valid for `&self` and tracks live `is_cas_ticket` steps.
        let words = unsafe { self.cas_step_bitmap.as_ref() };
        for (w_idx, &word_val) in words.iter().enumerate() {
            let mut w = word_val;
            while w != 0 {
                let bit = w.trailing_zeros();
                w &= w - 1;
                let idx = ((w_idx as u32) << 6) + bit;
                if let Some(st) = self.steps.get(idx) {
                    if st.is_cas_ticket {
                        if let Some(t) = CasTicket::from_bytes(st.payload_slice()) {
                            f(t);
                        }
                    }
                }
            }
        }
    }

    pub fn clear(&mut self) {
        self.chunks.clear();
        self.steps.clear();
        // SAFETY: Exclusive `&mut self` access over `chunk_lists` and `cas_step_bitmap`.
        unsafe {
            self.chunk_lists.as_mut().fill(ChunkStepListMeta {
                head_step_idx: INVALID_SLAB_IDX,
                tail_step_idx: INVALID_SLAB_IDX,
            });
            self.cas_step_bitmap.as_mut().fill(0);
        }
    }

    #[inline]
    pub fn get_chunk(&self, idx: u32) -> Option<&DagChunkNode> {
        self.chunks.get(idx)
    }

    /// Visit the steps owned directly by `chunk_idx` (excluding parent chunks) in chronological order.
    pub fn visit_chunk_steps<F>(&self, chunk_idx: u32, mut visitor: F) -> usize
    where
        F: FnMut(&HotStepEntry),
    {
        if !self.chunks.contains(chunk_idx) {
            return 0;
        }
        let mut visited = 0usize;
        let mut s_idx = self.list_meta(chunk_idx).head_step_idx;
        while s_idx != INVALID_SLAB_IDX {
            let Some(step) = self.steps.get(s_idx) else {
                break;
            };
            visitor(step);
            visited += 1;
            s_idx = step.next_step_slab_idx;
        }
        visited
    }

    /// Allocate the root chunk (`step_seq_start = 0`) for a new or checkpointed workflow execution.
    #[inline]
    pub fn alloc_root_chunk(
        &mut self,
        root_exec_id: u128,
        branch_id: u32,
        wal_sector_offset: u32,
    ) -> Option<u32> {
        let node = DagChunkNode {
            chunk_blake3_128: [0u8; 16],
            root_exec_id,
            parent_slab_idx: INVALID_SLAB_IDX,
            wal_sector_offset,
            wal_segment_id: 0,
            branch_id,
            step_seq_start: 0,
            step_count: 0,
            ref_count: 1,
            payload_inline_len: 0,
            status_flags: DAG_FLAG_RUNNING,
        };
        let idx = self.chunks.insert(node)?;
        *self.list_meta_mut(idx) = ChunkStepListMeta {
            head_step_idx: INVALID_SLAB_IDX,
            tail_step_idx: INVALID_SLAB_IDX,
        };
        Some(idx)
    }

    /// Append a fused step onto an active unsealed `chunk_idx` in O(1) without heap allocation.
    #[inline]
    pub fn append_step(
        &mut self,
        chunk_idx: u32,
        entry: HotStepEntry,
    ) -> Option<u32> {
        if !self.chunks.contains(chunk_idx) {
            return None;
        }
        let step_idx = self.steps.insert(entry)?;
        if entry.is_cas_ticket {
            // SAFETY: `step_idx < max_hot_steps`.
            unsafe {
                self.cas_step_bitmap.as_mut()[(step_idx >> 6) as usize] |= 1u64 << (step_idx & 63);
            }
        }
        let (head_idx, tail_idx) = {
            let meta = self.list_meta(chunk_idx);
            (meta.head_step_idx, meta.tail_step_idx)
        };
        if head_idx == INVALID_SLAB_IDX {
            *self.list_meta_mut(chunk_idx) = ChunkStepListMeta {
                head_step_idx: step_idx,
                tail_step_idx: step_idx,
            };
        } else {
            if let Some(prev_tail) = self.steps.get_mut(tail_idx) {
                prev_tail.next_step_slab_idx = step_idx;
            }
            self.list_meta_mut(chunk_idx).tail_step_idx = step_idx;
        }

        let chunk = self.chunks.get_mut(chunk_idx)?;
        debug_assert_eq!(chunk.status_flags & DAG_FLAG_SEALED, 0);

        chunk.step_count = chunk.step_count.saturating_add(1);
        chunk.payload_inline_len = chunk
            .payload_inline_len
            .saturating_add(entry.inline_len as u32);
        if entry.is_cas_ticket {
            chunk.payload_inline_len |= PAYLOAD_CAS_MSB;
        }

        // Rolling 128-bit deterministic content digest across step transitions.
        let mut digest_input = [0u8; 28];
        digest_input[0..16].copy_from_slice(&chunk.chunk_blake3_128);
        digest_input[16..20].copy_from_slice(&entry.step_seq.to_le_bytes());
        digest_input[20] = entry.kind as u8;
        digest_input[24..28].copy_from_slice(&entry.activity_or_timer_id.to_le_bytes());
        chunk.chunk_blake3_128 = xxh3_128(&digest_input).to_le_bytes();

        Some(step_idx)
    }

    /// Seal `parent_chunk_idx` and spawn `n` zero-copy child `DagChunkNode`s sharing its full
    /// ancestor prefix via `parent_slab_idx` and non-atomic `ref_count += n`.
    ///
    /// Populates `out_child_chunks[..n]` and returns `true` on success (`0` heap allocations).
    #[inline]
    pub fn fork_chunk(
        &mut self,
        parent_chunk_idx: u32,
        first_new_branch_id: u32,
        wal_segment_id: u32,
        wal_sector_offset: u32,
        out_child_chunks: &mut [u32],
    ) -> bool {
        self.fork_chunk_inner(
            parent_chunk_idx,
            None,
            first_new_branch_id,
            wal_segment_id,
            wal_sector_offset,
            out_child_chunks,
        )
    }

    /// Seal `parent_chunk_idx` and spawn `1 + n` child `DagChunkNode`s where `out_child_chunks[0]`
    /// continues the parent's `trunk_branch_id` and `out_child_chunks[1..]` get
    /// `first_new_branch_id .. first_new_branch_id + n`.
    #[inline]
    pub fn fork_chunk_with_trunk(
        &mut self,
        parent_chunk_idx: u32,
        trunk_branch_id: u32,
        first_new_branch_id: u32,
        wal_segment_id: u32,
        wal_sector_offset: u32,
        out_child_chunks: &mut [u32],
    ) -> bool {
        self.fork_chunk_inner(
            parent_chunk_idx,
            Some(trunk_branch_id),
            first_new_branch_id,
            wal_segment_id,
            wal_sector_offset,
            out_child_chunks,
        )
    }

    /// Pre-validate whether `parent_chunk_idx` can spawn `child_count` child chunks
    /// (chunk slab capacity + `u16` `ref_count` headroom) BEFORE writing `WAL_REC_FORK_COMMITTED`!
    #[inline]
    pub fn can_fork_chunk(&self, parent_chunk_idx: u32, child_count: usize) -> bool {
        let Ok(n_u32) = u32::try_from(child_count) else {
            return false;
        };
        let Ok(n_u16) = u16::try_from(child_count) else {
            return false;
        };
        if child_count == 0 || self.chunks.available() < n_u32 {
            return false;
        }
        let Some(parent) = self.chunks.get(parent_chunk_idx) else {
            return false;
        };
        parent.ref_count.checked_add(n_u16).is_some()
    }

    #[inline]
    fn fork_chunk_inner(
        &mut self,
        parent_chunk_idx: u32,
        trunk_branch_id: Option<u32>,
        first_new_branch_id: u32,
        wal_segment_id: u32,
        wal_sector_offset: u32,
        out_child_chunks: &mut [u32],
    ) -> bool {
        let n = out_child_chunks.len();
        let Ok(n_u32) = u32::try_from(n) else {
            return false;
        };
        let Ok(n_u16) = u16::try_from(n) else {
            return false;
        };
        if n == 0 || self.chunks.available() < n_u32 {
            return false;
        }

        let (root_exec_id, next_step_seq, parent_digest) = {
            let Some(parent) = self.chunks.get_mut(parent_chunk_idx) else {
                return false;
            };
            let Some(new_rc) = parent.ref_count.checked_add(n_u16) else {
                return false;
            };
            parent.status_flags |= DAG_FLAG_SEALED;
            parent.ref_count = new_rc;
            (
                parent.root_exec_id,
                parent.step_seq_start + (parent.step_count as u32),
                parent.chunk_blake3_128,
            )
        };

        for (i, slot_out) in out_child_chunks.iter_mut().enumerate() {
            let branch_id = match (trunk_branch_id, i) {
                (Some(tb), 0) => tb,
                (Some(_), idx) => first_new_branch_id + ((idx - 1) as u32),
                (None, idx) => first_new_branch_id + (idx as u32),
            };
            let child = DagChunkNode {
                chunk_blake3_128: parent_digest,
                root_exec_id,
                parent_slab_idx: parent_chunk_idx,
                wal_sector_offset,
                wal_segment_id,
                branch_id,
                step_seq_start: next_step_seq,
                step_count: 0,
                ref_count: 1,
                payload_inline_len: 0,
                status_flags: DAG_FLAG_RUNNING,
            };
            let child_idx = self
                .chunks
                .insert(child)
                .expect("pre-checked available chunk slots");
            *self.list_meta_mut(child_idx) = ChunkStepListMeta {
                head_step_idx: INVALID_SLAB_IDX,
                tail_step_idx: INVALID_SLAB_IDX,
            };
            *slot_out = child_idx;
        }
        true
    }

    /// Decrement a sealed ancestor chunk's own pre-fork self-reference by 1 once the parent trunk
    /// moves onto its own continuation child chunk (leaving `ref_count == active_descendants`).
    #[inline]
    pub fn release_branch_chain_single_ref_adjust(&mut self, chunk_idx: u32) -> bool {
        let Some(node) = self.chunks.get_mut(chunk_idx) else {
            return false;
        };
        if node.ref_count > 1 {
            node.ref_count -= 1;
            true
        } else {
            false
        }
    }

    /// Release a branch head `chunk_idx`, decrementing `ref_count` along ancestors and reclaiming
    /// any unshared chunks & step entries in O(unshared_depth) — stopping in O(1) as soon as a
    /// shared ancestor (`ref_count > 0`) is reached!
    #[inline]
    pub fn release_branch_chain(&mut self, mut chunk_idx: u32) -> u32 {
        let mut reclaimed_chunks = 0u32;
        while chunk_idx != INVALID_SLAB_IDX {
            let (should_free, parent_idx) = {
                let Some(node) = self.chunks.get_mut(chunk_idx) else {
                    break;
                };
                debug_assert!(node.ref_count > 0);
                node.ref_count -= 1;
                (node.ref_count == 0, node.parent_slab_idx)
            };

            if !should_free {
                // Ancestor still referenced by trunk or surviving sibling branches!
                break;
            }

            // Free hot steps owned exclusively by this chunk.
            let mut step_idx = self.list_meta(chunk_idx).head_step_idx;
            while step_idx != INVALID_SLAB_IDX {
                // SAFETY: `step_idx < max_hot_steps` when valid.
                if (step_idx as usize) < (self.steps.capacity() as usize) {
                    unsafe {
                        self.cas_step_bitmap.as_mut()[(step_idx >> 6) as usize] &=
                            !(1u64 << (step_idx & 63));
                    }
                }
                let next = self
                    .steps
                    .remove(step_idx)
                    .map(|s| s.next_step_slab_idx)
                    .unwrap_or(INVALID_SLAB_IDX);
                step_idx = next;
            }
            *self.list_meta_mut(chunk_idx) = ChunkStepListMeta {
                head_step_idx: INVALID_SLAB_IDX,
                tail_step_idx: INVALID_SLAB_IDX,
            };
            let _ = self.chunks.remove(chunk_idx);
            reclaimed_chunks += 1;
            chunk_idx = parent_idx;
        }
        reclaimed_chunks
    }

    /// Stream every `HotStepEntry` from root trunk down to `leaf_chunk_idx` in chronological order
    /// without copying ancestor chunks or allocating on the heap (supports arbitrary DAG depth up to `chunks_capacity()`).
    pub fn visit_lineage_steps<F>(&self, leaf_chunk_idx: u32, mut visitor: F) -> usize
    where
        F: FnMut(&DagChunkNode, &HotStepEntry),
    {
        let mut stack = [INVALID_SLAB_IDX; 512];
        let mut depth = 0usize;
        let mut cur = leaf_chunk_idx;

        while cur != INVALID_SLAB_IDX && depth < stack.len() {
            stack[depth] = cur;
            depth += 1;
            cur = self
                .chunks
                .get(cur)
                .map(|c| c.parent_slab_idx)
                .unwrap_or(INVALID_SLAB_IDX);
        }

        let mut visited = 0usize;
        if cur != INVALID_SLAB_IDX {
            let max_extra = self.chunks.capacity() as usize;
            let mut extra_depth = 0usize;
            let mut probe = cur;
            while probe != INVALID_SLAB_IDX && extra_depth < max_extra {
                extra_depth += 1;
                probe = self
                    .chunks
                    .get(probe)
                    .map(|c| c.parent_slab_idx)
                    .unwrap_or(INVALID_SLAB_IDX);
            }
            let mut rem = extra_depth;
            let mut win = [INVALID_SLAB_IDX; 512];
            while rem > 0 {
                let win_len = rem.min(512);
                let skip = rem - win_len;
                let mut p = cur;
                for _ in 0..skip {
                    p = self
                        .chunks
                        .get(p)
                        .map(|c| c.parent_slab_idx)
                        .unwrap_or(INVALID_SLAB_IDX);
                }
                for slot in win.iter_mut().take(win_len) {
                    *slot = p;
                    p = self
                        .chunks
                        .get(p)
                        .map(|c| c.parent_slab_idx)
                        .unwrap_or(INVALID_SLAB_IDX);
                }
                for i in (0..win_len).rev() {
                    let c_idx = win[i];
                    let Some(chunk) = self.chunks.get(c_idx) else {
                        continue;
                    };
                    let mut s_idx = self.list_meta(c_idx).head_step_idx;
                    while s_idx != INVALID_SLAB_IDX {
                        let Some(step) = self.steps.get(s_idx) else {
                            break;
                        };
                        visitor(chunk, step);
                        visited += 1;
                        s_idx = step.next_step_slab_idx;
                    }
                }
                rem -= win_len;
            }
        }

        for i in (0..depth).rev() {
            let c_idx = stack[i];
            let Some(chunk) = self.chunks.get(c_idx) else {
                continue;
            };
            let mut s_idx = self.list_meta(c_idx).head_step_idx;
            while s_idx != INVALID_SLAB_IDX {
                let Some(step) = self.steps.get(s_idx) else {
                    break;
                };
                visitor(chunk, step);
                visited += 1;
                s_idx = step.next_step_slab_idx;
            }
        }
        visited
    }

    /// Update `wft_started_ms` on an existing `HotStepEntry` matching `target_step_seq` along `leaf_chunk_idx`.
    pub fn set_step_wft_started_ms(
        &mut self,
        leaf_chunk_idx: u32,
        target_step_seq: u32,
        wft_started_ms: u64,
    ) -> bool {
        let max_depth = self.chunks.capacity() as usize;
        let mut cur = leaf_chunk_idx;
        let mut depth = 0usize;
        while cur != INVALID_SLAB_IDX && depth <= max_depth {
            let parent = match self.chunks.get(cur) {
                Some(c) => c.parent_slab_idx,
                None => break,
            };
            let mut s_idx = self.list_meta(cur).head_step_idx;
            while s_idx != INVALID_SLAB_IDX {
                let Some(step) = self.steps.get_mut(s_idx) else {
                    break;
                };
                if step.step_seq == target_step_seq {
                    step.wft_started_ms = wft_started_ms;
                    return true;
                }
                s_idx = step.next_step_slab_idx;
            }
            cur = parent;
            depth += 1;
        }
        false
    }
}

//! Multi-Tenant Hierarchical Fair Ready-Queue Scheduler (`FairReadyQueues`).
//!
//! Eliminates single-list head-of-line blocking and `O(N)` linear scan slowdowns when noisy
//! tenants enqueue thousands of workflow or activity tasks:
//! - **Level 1 (`NsQueueNode`)**: Circular doubly-linked Round-Robin ring of active `namespace_id`s
//!   with `O(1)` lookup via deterministic `DetBuildHasher`.
//! - **Level 2 (`TqQueueNode`)**: Per-`(namespace_id, tq_hash)` circular doubly-linked ring within
//!   each active namespace, each owning an intrusive `(slot_head, slot_tail)` doubly-linked list
//!   over the arena-resident `wf_links` / `act_links` slice.
//! - **Slot Index (`slot_bucket`)**: Direct `slot_idx -> tq_node_idx` array enabling `O(1)`
//!   hash-free `unlink(slot_idx)` even after `ExecutionSlot` has been removed from `FixedSlab`.

use core::hash::{BuildHasherDefault, Hasher};
use flux_io::INVALID_SLAB_IDX;
use hashbrown::HashMap;

/// Default bucket for slots whose task-queue hash has not yet been classified (e.g., standalone
/// `ShardCore` callers, cold-sleep wakeups, or post-failover WAL recovery).
pub const UNCLASSIFIED_TQ_HASH: u32 = 0;

/// Sentinel bucket isolating internal standalone-activity carrier workflows from user queues.
pub const INTERNAL_CARRIER_TQ_HASH: u32 = u32::MAX - 1;

/// Sentinel bucket for an `ExecutionSlot` that simultaneously holds unleased activities targeting
/// two or more distinct activity task queues.
pub const MIXED_TQ_HASH: u32 = u32::MAX;

/// Map an arbitrary 64-bit `xxh3_64` task-queue digest into the non-sentinel bucket range
/// `1 ..= u32::MAX - 2`.
#[inline]
pub fn hash_task_queue_bucket(raw_hash: u64) -> u32 {
    let folded = (raw_hash as u32) ^ ((raw_hash >> 32) as u32);
    match folded {
        UNCLASSIFIED_TQ_HASH => 1,
        INTERNAL_CARRIER_TQ_HASH | MIXED_TQ_HASH => u32::MAX - 2,
        valid => valid,
    }
}

/// Seedless SplitMix64/Murmur3 finalizer hasher so hash table iteration and probe sequences are
/// 100% deterministic across processes, architectures, and crash-recovery replays.
#[derive(Default, Clone, Copy)]
pub struct DetMixHasher(u64);

impl Hasher for DetMixHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x100_0000_01b3) ^ (b as u64);
        }
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.0 = self
            .0
            .rotate_left(29)
            .wrapping_add(0x9e37_79b9_7f4a_7c15)
            ^ (i as u64);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = self
            .0
            .rotate_left(29)
            .wrapping_add(0x9e37_79b9_7f4a_7c15)
            ^ i;
    }
}

type DetBuildHasher = BuildHasherDefault<DetMixHasher>;

#[derive(Clone, Copy, Debug)]
struct NsQueueNode {
    tq_cursor: u32,
    tq_count: u32,
    ring_prev: u32,
    ring_next: u32,
}

#[derive(Clone, Copy, Debug)]
struct TqQueueNode {
    namespace_id: u32,
    tq_hash: u32,
    ns_node_idx: u32,
    slot_head: u32,
    slot_tail: u32,
    ring_prev: u32,
    ring_next: u32,
}

pub(crate) struct FairReadyQueues {
    ns_nodes: Vec<NsQueueNode>,
    ns_free: Vec<u32>,
    tq_nodes: Vec<TqQueueNode>,
    tq_free: Vec<u32>,
    ns_map: HashMap<u32, u32, DetBuildHasher>,
    tq_map: HashMap<(u32, u32), u32, DetBuildHasher>,
    slot_bucket: Vec<u32>,
    ns_cursor: u32,
    total_queued: u32,
}

impl FairReadyQueues {
    pub fn with_capacity(max_hot_executions: u32) -> Self {
        let cap = (max_hot_executions as usize).max(16);
        let init_groups = cap.min(256);
        Self {
            ns_nodes: Vec::with_capacity(init_groups),
            ns_free: Vec::with_capacity(init_groups),
            tq_nodes: Vec::with_capacity(init_groups),
            tq_free: Vec::with_capacity(init_groups),
            ns_map: HashMap::with_capacity_and_hasher(init_groups, DetBuildHasher::default()),
            tq_map: HashMap::with_capacity_and_hasher(init_groups, DetBuildHasher::default()),
            slot_bucket: vec![INVALID_SLAB_IDX; max_hot_executions as usize],
            ns_cursor: INVALID_SLAB_IDX,
            total_queued: 0,
        }
    }

    #[inline]
    pub fn has_ready(&self) -> bool {
        self.total_queued > 0
    }

    #[inline]
    pub fn active_namespace_count(&self) -> usize {
        self.ns_map.len()
    }

    #[inline]
    pub fn ns_cursor(&self) -> u32 {
        self.ns_cursor
    }

    #[inline]
    pub fn ns_tq_cursor(&self, ns_idx: u32) -> u32 {
        self.ns_nodes[ns_idx as usize].tq_cursor
    }

    #[inline]
    pub fn bucket_head(&self, tq_idx: u32) -> u32 {
        self.tq_nodes
            .get(tq_idx as usize)
            .map_or(INVALID_SLAB_IDX, |b| b.slot_head)
    }

    #[inline]
    pub fn lookup_bucket(&self, namespace_id: u32, tq_hash: u32) -> Option<u32> {
        self.tq_map.get(&(namespace_id, tq_hash)).copied()
    }

    #[inline]
    pub fn lookup_ns_node(&self, namespace_id: u32) -> Option<u32> {
        self.ns_map.get(&namespace_id).copied()
    }

    #[inline]
    pub fn slot_bucket_of(&self, slot_idx: u32) -> u32 {
        self.slot_bucket
            .get(slot_idx as usize)
            .copied()
            .unwrap_or(INVALID_SLAB_IDX)
    }

    #[allow(dead_code)]
    pub fn clear(&mut self, links: &mut [(u32, u32)]) {
        links.fill((INVALID_SLAB_IDX, INVALID_SLAB_IDX));
        self.slot_bucket.fill(INVALID_SLAB_IDX);
        self.ns_nodes.clear();
        self.ns_free.clear();
        self.tq_nodes.clear();
        self.tq_free.clear();
        self.ns_map.clear();
        self.tq_map.clear();
        self.ns_cursor = INVALID_SLAB_IDX;
        self.total_queued = 0;
    }

    #[inline]
    fn get_or_insert_ns_node(&mut self, namespace_id: u32) -> u32 {
        if let Some(&idx) = self.ns_map.get(&namespace_id) {
            return idx;
        }
        let idx = if let Some(free_idx) = self.ns_free.pop() {
            self.ns_nodes[free_idx as usize] = NsQueueNode {
                tq_cursor: INVALID_SLAB_IDX,
                tq_count: 0,
                ring_prev: INVALID_SLAB_IDX,
                ring_next: INVALID_SLAB_IDX,
            };
            free_idx
        } else {
            let new_idx = self.ns_nodes.len() as u32;
            self.ns_nodes.push(NsQueueNode {
                tq_cursor: INVALID_SLAB_IDX,
                tq_count: 0,
                ring_prev: INVALID_SLAB_IDX,
                ring_next: INVALID_SLAB_IDX,
            });
            new_idx
        };
        if self.ns_cursor == INVALID_SLAB_IDX {
            self.ns_nodes[idx as usize].ring_prev = idx;
            self.ns_nodes[idx as usize].ring_next = idx;
            self.ns_cursor = idx;
        } else {
            let cur = self.ns_cursor as usize;
            let tail = self.ns_nodes[cur].ring_prev as usize;
            self.ns_nodes[idx as usize].ring_prev = tail as u32;
            self.ns_nodes[idx as usize].ring_next = cur as u32;
            self.ns_nodes[tail].ring_next = idx;
            self.ns_nodes[cur].ring_prev = idx;
        }
        self.ns_map.insert(namespace_id, idx);
        idx
    }

    #[inline]
    fn get_or_insert_tq_node(&mut self, namespace_id: u32, tq_hash: u32) -> u32 {
        if let Some(&idx) = self.tq_map.get(&(namespace_id, tq_hash)) {
            return idx;
        }
        let ns_idx = self.get_or_insert_ns_node(namespace_id);
        let idx = if let Some(free_idx) = self.tq_free.pop() {
            self.tq_nodes[free_idx as usize] = TqQueueNode {
                namespace_id,
                tq_hash,
                ns_node_idx: ns_idx,
                slot_head: INVALID_SLAB_IDX,
                slot_tail: INVALID_SLAB_IDX,
                ring_prev: INVALID_SLAB_IDX,
                ring_next: INVALID_SLAB_IDX,
            };
            free_idx
        } else {
            let new_idx = self.tq_nodes.len() as u32;
            self.tq_nodes.push(TqQueueNode {
                namespace_id,
                tq_hash,
                ns_node_idx: ns_idx,
                slot_head: INVALID_SLAB_IDX,
                slot_tail: INVALID_SLAB_IDX,
                ring_prev: INVALID_SLAB_IDX,
                ring_next: INVALID_SLAB_IDX,
            });
            new_idx
        };
        let tq_cur = self.ns_nodes[ns_idx as usize].tq_cursor;
        if tq_cur == INVALID_SLAB_IDX {
            self.tq_nodes[idx as usize].ring_prev = idx;
            self.tq_nodes[idx as usize].ring_next = idx;
            self.ns_nodes[ns_idx as usize].tq_cursor = idx;
        } else {
            let cur = tq_cur as usize;
            let tail = self.tq_nodes[cur].ring_prev as usize;
            self.tq_nodes[idx as usize].ring_prev = tail as u32;
            self.tq_nodes[idx as usize].ring_next = cur as u32;
            self.tq_nodes[tail].ring_next = idx;
            self.tq_nodes[cur].ring_prev = idx;
        }
        self.ns_nodes[ns_idx as usize].tq_count += 1;
        self.tq_map.insert((namespace_id, tq_hash), idx);
        idx
    }

    #[inline]
    pub fn push(
        &mut self,
        slot_idx: u32,
        namespace_id: u32,
        tq_hash: u32,
        links: &mut [(u32, u32)],
    ) {
        let s = slot_idx as usize;
        if s >= self.slot_bucket.len() || self.slot_bucket[s] != INVALID_SLAB_IDX {
            return;
        }
        let tq_idx = self.get_or_insert_tq_node(namespace_id, tq_hash);
        let tail = self.tq_nodes[tq_idx as usize].slot_tail;
        links[s] = (tail, INVALID_SLAB_IDX);
        if tail != INVALID_SLAB_IDX {
            links[tail as usize].1 = slot_idx;
        } else {
            self.tq_nodes[tq_idx as usize].slot_head = slot_idx;
        }
        self.tq_nodes[tq_idx as usize].slot_tail = slot_idx;
        self.slot_bucket[s] = tq_idx;
        self.total_queued += 1;
    }

    /// Advance both the namespace-level `tq_cursor` and shard-level `ns_cursor` past `tq_idx`
    /// BEFORE unlinking a dispatched slot so subsequent polls serve the next tenant/queue in O(1).
    #[inline]
    pub fn advance_cursors_for_bucket(&mut self, tq_idx: u32) {
        if tq_idx == INVALID_SLAB_IDX {
            return;
        }
        let Some(&tq_node) = self.tq_nodes.get(tq_idx as usize) else {
            return;
        };
        if tq_node.ring_next == INVALID_SLAB_IDX {
            return;
        }
        let ns_idx = tq_node.ns_node_idx;
        self.ns_nodes[ns_idx as usize].tq_cursor = tq_node.ring_next;
        self.ns_cursor = self.ns_nodes[ns_idx as usize].ring_next;
    }

    /// Advance only `ns_node.tq_cursor` past `tq_idx` (used by namespace-scoped polls so a single
    /// tenant's intra-namespace polling does not perturb global inter-namespace cursor state, or
    /// advances intra-namespace task queues fairly).
    #[inline]
    pub fn advance_ns_tq_cursor_for_bucket(&mut self, tq_idx: u32) {
        if tq_idx == INVALID_SLAB_IDX {
            return;
        }
        let Some(&tq_node) = self.tq_nodes.get(tq_idx as usize) else {
            return;
        };
        if tq_node.ring_next == INVALID_SLAB_IDX {
            return;
        }
        let ns_idx = tq_node.ns_node_idx;
        self.ns_nodes[ns_idx as usize].tq_cursor = tq_node.ring_next;
    }

    #[inline]
    pub fn unlink(&mut self, slot_idx: u32, was_queued: bool, links: &mut [(u32, u32)]) {
        let s = slot_idx as usize;
        if s >= self.slot_bucket.len() {
            return;
        }
        let tq_idx = self.slot_bucket[s];
        if !was_queued || tq_idx == INVALID_SLAB_IDX {
            self.slot_bucket[s] = INVALID_SLAB_IDX;
            if was_queued && s < links.len() {
                links[s] = (INVALID_SLAB_IDX, INVALID_SLAB_IDX);
            }
            return;
        }
        self.slot_bucket[s] = INVALID_SLAB_IDX;
        let (prev, next) = links[s];
        links[s] = (INVALID_SLAB_IDX, INVALID_SLAB_IDX);

        let tq_slot = &mut self.tq_nodes[tq_idx as usize];
        if prev != INVALID_SLAB_IDX {
            links[prev as usize].1 = next;
        } else {
            tq_slot.slot_head = next;
        }
        if next != INVALID_SLAB_IDX {
            links[next as usize].0 = prev;
        } else {
            tq_slot.slot_tail = prev;
        }
        self.total_queued = self.total_queued.saturating_sub(1);

        if tq_slot.slot_head == INVALID_SLAB_IDX {
            let ns_id = tq_slot.namespace_id;
            let tq_hash = tq_slot.tq_hash;
            let ns_idx = tq_slot.ns_node_idx;
            let tq_prev = tq_slot.ring_prev;
            let tq_next = tq_slot.ring_next;
            tq_slot.ring_prev = INVALID_SLAB_IDX;
            tq_slot.ring_next = INVALID_SLAB_IDX;
            self.tq_map.remove(&(ns_id, tq_hash));
            self.tq_free.push(tq_idx);

            if tq_next == tq_idx {
                self.ns_nodes[ns_idx as usize].tq_cursor = INVALID_SLAB_IDX;
            } else {
                self.tq_nodes[tq_prev as usize].ring_next = tq_next;
                self.tq_nodes[tq_next as usize].ring_prev = tq_prev;
                if self.ns_nodes[ns_idx as usize].tq_cursor == tq_idx {
                    self.ns_nodes[ns_idx as usize].tq_cursor = tq_next;
                }
            }
            self.ns_nodes[ns_idx as usize].tq_count =
                self.ns_nodes[ns_idx as usize].tq_count.saturating_sub(1);

            if self.ns_nodes[ns_idx as usize].tq_count == 0 {
                let ns_prev = self.ns_nodes[ns_idx as usize].ring_prev;
                let ns_next = self.ns_nodes[ns_idx as usize].ring_next;
                self.ns_nodes[ns_idx as usize].ring_prev = INVALID_SLAB_IDX;
                self.ns_nodes[ns_idx as usize].ring_next = INVALID_SLAB_IDX;
                self.ns_map.remove(&ns_id);
                self.ns_free.push(ns_idx);

                if ns_next == ns_idx {
                    self.ns_cursor = INVALID_SLAB_IDX;
                } else {
                    self.ns_nodes[ns_prev as usize].ring_next = ns_next;
                    self.ns_nodes[ns_next as usize].ring_prev = ns_prev;
                    if self.ns_cursor == ns_idx {
                        self.ns_cursor = ns_next;
                    }
                }
            }
        }
    }

    #[inline]
    pub fn reclassify_queued_slot(
        &mut self,
        slot_idx: u32,
        namespace_id: u32,
        new_tq_hash: u32,
        links: &mut [(u32, u32)],
    ) {
        let tq_idx = self.slot_bucket_of(slot_idx);
        if tq_idx == INVALID_SLAB_IDX {
            return;
        }
        if self.tq_nodes[tq_idx as usize].tq_hash == new_tq_hash
            && self.tq_nodes[tq_idx as usize].namespace_id == namespace_id
        {
            return;
        }
        self.unlink(slot_idx, true, links);
        self.push(slot_idx, namespace_id, new_tq_hash, links);
    }

    #[inline]
    pub fn pop_round_robin(&mut self, links: &mut [(u32, u32)]) -> Option<u32> {
        let ns_idx = self.ns_cursor;
        if ns_idx == INVALID_SLAB_IDX {
            return None;
        }
        let tq_idx = self.ns_nodes[ns_idx as usize].tq_cursor;
        if tq_idx == INVALID_SLAB_IDX {
            return None;
        }
        let head = self.tq_nodes[tq_idx as usize].slot_head;
        if head == INVALID_SLAB_IDX {
            return None;
        }
        self.advance_cursors_for_bucket(tq_idx);
        self.unlink(head, true, links);
        Some(head)
    }

    /// Collect all currently active `tq_idx` buckets for `namespace_id` in round-robin order
    /// starting at `ns_node.tq_cursor`.
    pub fn collect_ns_buckets(&self, namespace_id: u32, out: &mut Vec<u32>) {
        out.clear();
        let Some(&ns_idx) = self.ns_map.get(&namespace_id) else {
            return;
        };
        let ns_node = &self.ns_nodes[ns_idx as usize];
        let start = ns_node.tq_cursor;
        if start == INVALID_SLAB_IDX || ns_node.tq_count == 0 {
            return;
        }
        let mut cur = start;
        for _ in 0..ns_node.tq_count {
            out.push(cur);
            cur = self.tq_nodes[cur as usize].ring_next;
            if cur == start || cur == INVALID_SLAB_IDX {
                break;
            }
        }
    }

    /// Collect all currently active `tq_idx` buckets across all namespaces, interleaved
    /// namespace-by-namespace in round-robin order starting from `self.ns_cursor`.
    pub fn collect_all_buckets_interleaved(&self, out: &mut Vec<u32>) {
        out.clear();
        let start_ns = self.ns_cursor;
        if start_ns == INVALID_SLAB_IDX || self.ns_map.is_empty() {
            return;
        }
        let ns_len = self.ns_map.len();
        if ns_len == 1 {
            let ns_node = &self.ns_nodes[start_ns as usize];
            let start_tq = ns_node.tq_cursor;
            if start_tq == INVALID_SLAB_IDX {
                return;
            }
            let mut cur_tq = start_tq;
            for _ in 0..ns_node.tq_count {
                out.push(cur_tq);
                cur_tq = self.tq_nodes[cur_tq as usize].ring_next;
                if cur_tq == start_tq || cur_tq == INVALID_SLAB_IDX {
                    break;
                }
            }
            return;
        }
        let mut max_tq = 0u32;
        let mut ns_order = Vec::with_capacity(ns_len);
        let mut cur_ns = start_ns;
        for _ in 0..ns_len {
            let c = self.ns_nodes[cur_ns as usize].tq_count;
            if c > max_tq {
                max_tq = c;
            }
            ns_order.push((cur_ns, self.ns_nodes[cur_ns as usize].tq_cursor, c));
            cur_ns = self.ns_nodes[cur_ns as usize].ring_next;
            if cur_ns == start_ns || cur_ns == INVALID_SLAB_IDX {
                break;
            }
        }
        for round in 0..max_tq {
            for &mut (_, ref mut tq_cur, cnt) in &mut ns_order {
                if round < cnt && *tq_cur != INVALID_SLAB_IDX {
                    out.push(*tq_cur);
                    *tq_cur = self.tq_nodes[*tq_cur as usize].ring_next;
                }
            }
        }
    }
}

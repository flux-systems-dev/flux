//! 4-Level 64-ary `u64` Bitmap Hierarchical Timing Wheel + 33-Bucket Radix Overflow Heap.
//!
//! - Wheel 0: 64 × 1 ms (`0..64 ms`)
//! - Wheel 1: 64 × 64 ms (`64 ms..4.096 s`)
//! - Wheel 2: 64 × 4,096 ms (`4.096 s..262.144 s`)
//! - Wheel 3: 64 × 262,144 ms (`4.37 min..4.66 hours`)
//! - Overflow: `u64` XOR-leading-zeros Radix buckets (`>= 4.66 hours`)
//!
//! Schedule, cancel, and tick-expire operate in O(1) amortized time with `0` heap allocations
//! using hardware `trailing_zeros()` (`tzcnt` / `rbit+clz`) and intrusive doubly-linked slab lists.

use crate::cold_tier::ExecutionKey;
use flux_io::{FixedSlab, HugeArena, INVALID_SLAB_IDX};

const WHEEL_SLOTS: usize = 64;
const WHEEL_LEVELS: usize = 4;
const OVERFLOW_BUCKETS: usize = 33;

/// Opaque handle returned when scheduling a timer, allowing O(1) exact cancellation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerHandle {
    pub slab_idx: u32,
    pub generation: u32,
}

impl TimerHandle {
    pub const NONE: Self = Self {
        slab_idx: INVALID_SLAB_IDX,
        generation: 0,
    };

    #[inline]
    pub fn is_some(&self) -> bool {
        self.slab_idx != INVALID_SLAB_IDX
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerKind {
    WorkflowTaskLease = 1,
    ActivityTimeout = 2,
    UserSleep = 3,
    ActivityRetryBackoff = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiredTimer {
    pub target_slot_idx: u32,
    pub key: ExecutionKey,
    pub aux_id: u32,
    pub kind: TimerKind,
    pub deadline_ms: u64,
}

#[derive(Clone, Copy)]
struct TimerNode {
    key: ExecutionKey,
    deadline_ms: u64,
    target_slot_idx: u32,
    aux_id: u32,
    prev_idx: u32,
    next_idx: u32,
    generation: u32,
    kind: TimerKind,
    /// `0..4` for Wheels `0..=3`, `4` for Overflow Radix buckets.
    level: u8,
    bucket: u8,
}

#[derive(Clone, Copy)]
struct WheelLevel {
    occupied_bitmap: u64,
    heads: [u32; WHEEL_SLOTS],
}

impl Default for WheelLevel {
    fn default() -> Self {
        Self {
            occupied_bitmap: 0,
            heads: [INVALID_SLAB_IDX; WHEEL_SLOTS],
        }
    }
}

pub struct HierarchicalTimingWheel {
    cursor_ms: u64,
    wheels: [WheelLevel; WHEEL_LEVELS],
    overflow_bitmap: u64,
    overflow_heads: [u32; OVERFLOW_BUCKETS],
    nodes: FixedSlab<TimerNode>,
    next_generation: u32,
}

impl HierarchicalTimingWheel {
    pub fn from_arena(arena: &mut HugeArena, max_timers: u32, start_ms: u64) -> Self {
        Self {
            cursor_ms: start_ms,
            wheels: [WheelLevel::default(); WHEEL_LEVELS],
            overflow_bitmap: 0,
            overflow_heads: [INVALID_SLAB_IDX; OVERFLOW_BUCKETS],
            nodes: FixedSlab::from_arena(arena, max_timers),
            next_generation: 1,
        }
    }

    #[inline]
    pub fn cursor_ms(&self) -> u64 {
        self.cursor_ms
    }

    #[inline]
    pub fn active_timers(&self) -> u32 {
        self.nodes.len()
    }

    #[inline]
    pub fn available_timers(&self) -> u32 {
        self.nodes.available()
    }

    #[inline]
    pub fn capacity(&self) -> u32 {
        self.nodes.capacity()
    }

    pub fn clear(&mut self, start_ms: u64) {
        self.cursor_ms = start_ms;
        self.wheels = [WheelLevel::default(); WHEEL_LEVELS];
        self.overflow_bitmap = 0;
        self.overflow_heads = [INVALID_SLAB_IDX; OVERFLOW_BUCKETS];
        self.nodes.clear();
    }

    /// Compute `(level, bucket)` for `deadline_ms` relative to `self.cursor_ms` in branch-minimal math.
    #[inline]
    fn compute_placement(&self, deadline_ms: u64) -> (u8, u8) {
        let delta = deadline_ms.saturating_sub(self.cursor_ms);
        if delta < 64 {
            // Wheel 0: 1ms resolution
            (0, (deadline_ms & 63) as u8)
        } else if delta < (64 * 64) {
            // Wheel 1: 64ms resolution
            (1, ((deadline_ms >> 6) & 63) as u8)
        } else if delta < (64 * 64 * 64) {
            // Wheel 2: 4,096ms resolution
            (2, ((deadline_ms >> 12) & 63) as u8)
        } else if delta < (64 * 64 * 64 * 64) {
            // Wheel 3: 262,144ms (~4.66h max span) resolution
            (3, ((deadline_ms >> 18) & 63) as u8)
        } else {
            // Overflow Radix bucket based on highest differing bit above bit 24.
            let xor = (deadline_ms ^ self.cursor_ms) >> 24;
            let b = if xor == 0 {
                0
            } else {
                (64 - xor.leading_zeros()).min((OVERFLOW_BUCKETS - 1) as u32) as u8
            };
            (4, b)
        }
    }

    #[inline]
    fn link_node(&mut self, idx: u32, level: u8, bucket: u8) {
        let old_head = if level < 4 {
            let w = &mut self.wheels[level as usize];
            let h = w.heads[bucket as usize];
            w.heads[bucket as usize] = idx;
            w.occupied_bitmap |= 1u64 << bucket;
            h
        } else {
            let h = self.overflow_heads[bucket as usize];
            self.overflow_heads[bucket as usize] = idx;
            self.overflow_bitmap |= 1u64 << bucket;
            h
        };

        if old_head != INVALID_SLAB_IDX {
            if let Some(old_node) = self.nodes.get_mut(old_head) {
                old_node.prev_idx = idx;
            }
        }
        if let Some(node) = self.nodes.get_mut(idx) {
            node.level = level;
            node.bucket = bucket;
            node.prev_idx = INVALID_SLAB_IDX;
            node.next_idx = old_head;
        }
    }

    #[inline]
    fn unlink_node(&mut self, idx: u32) {
        let Some(&node) = self.nodes.get(idx) else {
            return;
        };
        if node.prev_idx != INVALID_SLAB_IDX {
            if let Some(prev) = self.nodes.get_mut(node.prev_idx) {
                prev.next_idx = node.next_idx;
            }
        } else if node.level < 4 {
            let w = &mut self.wheels[node.level as usize];
            w.heads[node.bucket as usize] = node.next_idx;
            if node.next_idx == INVALID_SLAB_IDX {
                w.occupied_bitmap &= !(1u64 << node.bucket);
            }
        } else {
            self.overflow_heads[node.bucket as usize] = node.next_idx;
            if node.next_idx == INVALID_SLAB_IDX {
                self.overflow_bitmap &= !(1u64 << node.bucket);
            }
        }

        if node.next_idx != INVALID_SLAB_IDX {
            if let Some(next) = self.nodes.get_mut(node.next_idx) {
                next.prev_idx = node.prev_idx;
            }
        }
    }

    /// Schedule a timer in O(1) time with zero heap allocations.
    #[inline]
    pub fn schedule(
        &mut self,
        deadline_ms: u64,
        target_slot_idx: u32,
        aux_id: u32,
        kind: TimerKind,
    ) -> Option<TimerHandle> {
        self.schedule_for_key(
            deadline_ms,
            target_slot_idx,
            ExecutionKey {
                root_exec_id: 0,
                namespace_id: 0,
                branch_id: 0,
            },
            aux_id,
            kind,
        )
    }

    /// Schedule an ABA-fenced timer bound to `key` in O(1) time with zero heap allocations.
    #[inline]
    pub fn schedule_for_key(
        &mut self,
        deadline_ms: u64,
        target_slot_idx: u32,
        key: ExecutionKey,
        aux_id: u32,
        kind: TimerKind,
    ) -> Option<TimerHandle> {
        let effective_deadline = deadline_ms.max(self.cursor_ms);
        let (level, bucket) = self.compute_placement(effective_deadline);
        let gen = self.next_generation;
        self.next_generation = gen.wrapping_add(1).max(1);

        let node = TimerNode {
            key,
            deadline_ms: effective_deadline,
            target_slot_idx,
            aux_id,
            prev_idx: INVALID_SLAB_IDX,
            next_idx: INVALID_SLAB_IDX,
            generation: gen,
            kind,
            level,
            bucket,
        };
        let idx = self.nodes.insert(node)?;
        self.link_node(idx, level, bucket);
        Some(TimerHandle {
            slab_idx: idx,
            generation: gen,
        })
    }

    #[inline]
    pub fn is_valid(&self, handle: TimerHandle) -> bool {
        if !handle.is_some() {
            return false;
        }
        self.nodes
            .get(handle.slab_idx)
            .is_some_and(|n| n.generation == handle.generation)
    }

    /// Return the scheduled `deadline_ms` for a live `TimerHandle` (`None` if expired/canceled).
    #[inline]
    pub fn get_deadline_ms(&self, handle: TimerHandle) -> Option<u64> {
        if !handle.is_some() {
            return None;
        }
        let n = self.nodes.get(handle.slab_idx)?;
        (n.generation == handle.generation).then_some(n.deadline_ms)
    }

    /// Visit every active `TimerKind::UserSleep` node currently armed in the wheel (`(key, timer_id, deadline_ms)`).
    pub fn for_each_user_timer<F: FnMut(ExecutionKey, u32, u64)>(&self, mut f: F) {
        let cap = self.nodes.capacity();
        for idx in 0..cap {
            if let Some(n) = self.nodes.get(idx) {
                if n.kind == TimerKind::UserSleep {
                    f(n.key, n.aux_id, n.deadline_ms);
                }
            }
        }
    }

    /// Cancel an active timer in O(1) pointer unlinking (`~12ns`, `0` disk writes, `0` allocs).
    #[inline]
    pub fn cancel(&mut self, handle: TimerHandle) -> bool {
        if !handle.is_some() {
            return false;
        }
        let Some(node) = self.nodes.get(handle.slab_idx) else {
            return false;
        };
        if node.generation != handle.generation {
            return false;
        }
        self.unlink_node(handle.slab_idx);
        let _ = self.nodes.remove(handle.slab_idx);
        true
    }

    /// Return the next earliest occupied wheel slot or overflow timestamp to allow O(1) fast-forwarding
    /// across idle intervals without ticking empty milliseconds!
    #[inline]
    fn next_occupied_wheel0_step(&self, target_ms: u64) -> u64 {
        let w0_map = self.wheels[0].occupied_bitmap;
        if w0_map == 0 {
            // Jump directly to next 64ms cascade boundary (or `target_ms`).
            let next_cascade = (self.cursor_ms & !63u64).saturating_add(64);
            return next_cascade.min(target_ms);
        }
        let cur_slot = (self.cursor_ms & 63) as u32;
        // Rotate bitmap right so `cur_slot` sits at bit 0, then use hardware `trailing_zeros()` (`tzcnt`)!
        let rotated = w0_map.rotate_right(cur_slot);
        let delta_slots = rotated.trailing_zeros() as u64;
        let next_cascade = (self.cursor_ms & !63u64).saturating_add(64);
        self.cursor_ms
            .saturating_add(delta_slots)
            .min(next_cascade)
            .min(target_ms)
    }

    /// Advance the timing wheel up to `now_ms`, cascading coarse wheels down as boundaries cross
    /// and invoking `on_fire` for every expired timer in O(fired + cascades) time.
    pub fn advance_to<F>(&mut self, now_ms: u64, mut on_fire: F) -> usize
    where
        F: FnMut(FiredTimer),
    {
        if now_ms < self.cursor_ms {
            return 0;
        }

        let mut fired_count = 0usize;
        loop {
            // Drain Wheel 0 slot at `self.cursor_ms & 63`.
            let s0 = (self.cursor_ms & 63) as usize;
            if (self.wheels[0].occupied_bitmap & (1u64 << s0)) != 0 {
                let mut cur = self.wheels[0].heads[s0];
                self.wheels[0].heads[s0] = INVALID_SLAB_IDX;
                self.wheels[0].occupied_bitmap &= !(1u64 << s0);

                while cur != INVALID_SLAB_IDX {
                    let node = self.nodes.remove(cur).expect("occupied wheel node");
                    let next = node.next_idx;
                    if node.deadline_ms <= now_ms {
                        fired_count += 1;
                        on_fire(FiredTimer {
                            target_slot_idx: node.target_slot_idx,
                            key: node.key,
                            aux_id: node.aux_id,
                            kind: node.kind,
                            deadline_ms: node.deadline_ms,
                        });
                    } else {
                        // Re-insert if placed into same mod-64 slot prior to cascade.
                        let idx = self.nodes.insert(node).unwrap();
                        let (lvl, bkt) = self.compute_placement(node.deadline_ms);
                        self.link_node(idx, lvl, bkt);
                    }
                    cur = next;
                }
            }

            if self.cursor_ms >= now_ms {
                break;
            }

            // If all 4 wheels + overflow are completely empty, jump directly to `now_ms` in O(1)!
            if self.nodes.is_empty() {
                self.cursor_ms = now_ms;
                break;
            }

            let next_ms = self
                .next_occupied_wheel0_step(now_ms)
                .max(self.cursor_ms.saturating_add(1));
            let prev_ms = self.cursor_ms;
            self.cursor_ms = next_ms;

            // Cascade higher wheels whenever their respective bit-prefix boundaries cross!
            if (prev_ms >> 6) != (self.cursor_ms >> 6) {
                self.cascade_wheel(1, ((self.cursor_ms >> 6) & 63) as usize, &mut fired_count, &mut on_fire);
            }
            if (prev_ms >> 12) != (self.cursor_ms >> 12) {
                self.cascade_wheel(2, ((self.cursor_ms >> 12) & 63) as usize, &mut fired_count, &mut on_fire);
            }
            if (prev_ms >> 18) != (self.cursor_ms >> 18) {
                self.cascade_wheel(3, ((self.cursor_ms >> 18) & 63) as usize, &mut fired_count, &mut on_fire);
            }
            if (prev_ms >> 24) != (self.cursor_ms >> 24) && self.overflow_bitmap != 0 {
                self.cascade_overflow(&mut fired_count, &mut on_fire);
            }
        }

        fired_count
    }

    fn cascade_wheel<F>(
        &mut self,
        level: usize,
        slot: usize,
        fired_count: &mut usize,
        on_fire: &mut F,
    ) where
        F: FnMut(FiredTimer),
    {
        if (self.wheels[level].occupied_bitmap & (1u64 << slot)) == 0 {
            return;
        }
        let mut cur = self.wheels[level].heads[slot];
        self.wheels[level].heads[slot] = INVALID_SLAB_IDX;
        self.wheels[level].occupied_bitmap &= !(1u64 << slot);

        while cur != INVALID_SLAB_IDX {
            let node = self.nodes.get(cur).copied().expect("cascade node");
            let next = node.next_idx;
            if node.deadline_ms <= self.cursor_ms {
                let removed = self.nodes.remove(cur).unwrap();
                *fired_count += 1;
                on_fire(FiredTimer {
                    target_slot_idx: removed.target_slot_idx,
                    key: removed.key,
                    aux_id: removed.aux_id,
                    kind: removed.kind,
                    deadline_ms: removed.deadline_ms,
                });
            } else {
                let (new_lvl, new_bkt) = self.compute_placement(node.deadline_ms);
                self.link_node(cur, new_lvl, new_bkt);
            }
            cur = next;
        }
    }

    fn cascade_overflow<F>(&mut self, fired_count: &mut usize, on_fire: &mut F)
    where
        F: FnMut(FiredTimer),
    {
        let mut map = self.overflow_bitmap;
        while map != 0 {
            let b = map.trailing_zeros() as usize;
            map &= map - 1;

            let mut cur = self.overflow_heads[b];
            self.overflow_heads[b] = INVALID_SLAB_IDX;
            self.overflow_bitmap &= !(1u64 << b);

            while cur != INVALID_SLAB_IDX {
                let node = self.nodes.get(cur).copied().unwrap();
                let next = node.next_idx;
                if node.deadline_ms <= self.cursor_ms {
                    let removed = self.nodes.remove(cur).unwrap();
                    *fired_count += 1;
                    on_fire(FiredTimer {
                        target_slot_idx: removed.target_slot_idx,
                        key: removed.key,
                        aux_id: removed.aux_id,
                        kind: removed.kind,
                        deadline_ms: removed.deadline_ms,
                    });
                } else {
                    let (new_lvl, new_bkt) = self.compute_placement(node.deadline_ms);
                    self.link_node(cur, new_lvl, new_bkt);
                }
                cur = next;
            }
        }
    }
}

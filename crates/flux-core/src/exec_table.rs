//! Tombstone-Free `HugeArena`-Resident Open-Addressed Execution Index (`FixedExecTable`).
//!
//! Replaces tombstone-based `SwissTable` on the hot `ExecutionKey -> slot_idx` index with
//! Knuth Algorithm R backward-shift deletion.
//! - **Zero tombstones ever:** Even after 100,000,000 `fork(32)` + `prune(32)` cycles on a
//!   `4,096`-slot table, tombstone count is strictly `0`, probe length stays `O(1)`, and no
//!   periodic rehash sweep or heap reallocation can ever occur!

use crate::cold_tier::ExecutionKey;
use flux_io::{HugeArena, INVALID_SLAB_IDX};
use std::ptr::NonNull;

#[repr(C)]
#[derive(Clone, Copy)]
struct ExecBucket {
    hash: u64,
    key: ExecutionKey,
    slot_idx: u32,
    occupied: bool,
}

pub struct FixedExecTable {
    buckets: NonNull<[ExecBucket]>,
    mask: usize,
    len: usize,
}

// SAFETY: Exclusively owned by a single shard core; backing `HugeArena` lives inside `ShardCore`.
unsafe impl Send for FixedExecTable {}

impl FixedExecTable {
    /// Carve a power-of-two bucket array directly out of `arena` (minimum `64` slots).
    /// Passing `capacity_pow2 = 4096` allocates **exact** `4,096` buckets (`0` tombstones!).
    pub fn from_arena(arena: &mut HugeArena, capacity: usize) -> Self {
        let cap = capacity.max(64).next_power_of_two();
        // SAFETY: `ExecBucket` is POD and all-zero bytes represent `occupied == false`.
        let mut buckets = unsafe { arena.alloc_zeroed_slice::<ExecBucket>(cap) };
        {
            // Explicitly initialize `slot_idx = INVALID_SLAB_IDX` and `occupied = false`.
            // SAFETY: Exclusively owned right after allocation.
            let slice = unsafe { buckets.as_mut() };
            for b in slice.iter_mut() {
                b.occupied = false;
                b.slot_idx = INVALID_SLAB_IDX;
            }
        }
        Self {
            buckets,
            mask: cap - 1,
            len: 0,
        }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.mask + 1
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn clear(&mut self) {
        // SAFETY: Exclusive `&mut self` access over the arena bucket slice.
        let slice = unsafe { self.buckets.as_mut() };
        for b in slice.iter_mut() {
            b.occupied = false;
            b.slot_idx = INVALID_SLAB_IDX;
        }
        self.len = 0;
    }

    #[inline]
    pub fn find(&self, key: &ExecutionKey) -> Option<u32> {
        let h = key.fast_hash();
        let mut idx = (h as usize) & self.mask;
        // SAFETY: Immutable slice access bounded by `self.mask`.
        let slice = unsafe { self.buckets.as_ref() };
        for _ in 0..=self.mask {
            let b = &slice[idx];
            if !b.occupied {
                return None;
            }
            if b.hash == h && &b.key == key {
                return Some(b.slot_idx);
            }
            idx = (idx + 1) & self.mask;
        }
        None
    }

    #[inline]
    pub fn insert(&mut self, key: ExecutionKey, slot_idx: u32) -> bool {
        // Maintain <= 87.5% occupancy for new keys while always allowing existing-key updates.
        let max_len = (self.capacity() * 7) / 8;
        let h = key.fast_hash();
        let mut idx = (h as usize) & self.mask;
        // SAFETY: Exclusive `&mut self` slice access.
        let slice = unsafe { self.buckets.as_mut() };
        for _ in 0..=self.mask {
            let b = &mut slice[idx];
            if !b.occupied {
                if self.len >= max_len {
                    return false;
                }
                b.hash = h;
                b.key = key;
                b.slot_idx = slot_idx;
                b.occupied = true;
                self.len += 1;
                return true;
            }
            if b.hash == h && b.key == key {
                b.slot_idx = slot_idx;
                return true;
            }
            idx = (idx + 1) & self.mask;
        }
        false
    }

    /// Remove `key` using Knuth Algorithm R backward-shift deletion — leaving **ZERO tombstones**!
    #[inline]
    pub fn remove(&mut self, key: &ExecutionKey) -> Option<u32> {
        let h = key.fast_hash();
        let mask = self.mask;
        let mut i = (h as usize) & mask;
        // SAFETY: Exclusive `&mut self` slice access.
        let slice = unsafe { self.buckets.as_mut() };

        let mut found_slot = None;
        for _ in 0..=mask {
            let b = &slice[i];
            if !b.occupied {
                return None;
            }
            if b.hash == h && &b.key == key {
                found_slot = Some(b.slot_idx);
                break;
            }
            i = (i + 1) & mask;
        }
        let removed_val = found_slot?;
        self.len -= 1;

        // Backward-shift displaced cluster neighbors to heal the gap with zero tombstones!
        loop {
            slice[i].occupied = false;
            slice[i].slot_idx = INVALID_SLAB_IDX;
            let mut j = i;
            loop {
                j = (j + 1) & mask;
                if !slice[j].occupied {
                    return Some(removed_val);
                }
                let natural = (slice[j].hash as usize) & mask;
                let cyclically_displaced = if i <= j {
                    natural <= i || natural > j
                } else {
                    natural <= i && natural > j
                };
                if cyclically_displaced {
                    slice[i] = slice[j];
                    i = j;
                    break;
                }
            }
        }
    }
}

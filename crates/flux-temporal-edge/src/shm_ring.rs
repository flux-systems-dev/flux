//! Native Turbo Edge: Memory-Safe Bounded Ring Buffer (`ShmSpscRing`).
//!
//! Provides zero-allocation push/pop over fixed-size pre-allocated ring slots with 100% safe Rust
//! synchronization (zero `unsafe` blocks or data races under concurrent thread access).

#![forbid(unsafe_code)]

use std::mem::size_of;
use std::sync::Mutex;

/// Fixed 128-byte zero-deserialization command frame passed over `ShmSpscRing`.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug)]
pub struct TurboCommandFrame {
    pub request_id: u64,
    pub op_code: u16,
    pub branch_count: u16,
    pub namespace_id: u32,
    pub root_exec_id: u128,
    pub branch_id: u32,
    pub aux_id: u32,
    pub inline_len: u16,
    pub flags: u16,
    pub _reserved: u32,
    pub inline_payload: [u8; 72],
}

const _: () = assert!(size_of::<TurboCommandFrame>() == 128);

/// Fixed 64-byte zero-deserialization completion frame returned over `ShmSpscRing`.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug)]
pub struct TurboCompletionFrame {
    pub request_id: u64,
    pub committed_lsn: u64,
    pub root_exec_id: u128,
    pub branch_id: u32,
    pub step_seq: u32,
    pub status_code: i32,
    pub aux_out: u32,
    pub inline_out: [u8; 16],
}

const _: () = assert!(size_of::<TurboCompletionFrame>() == 64);

struct RingState<T: Copy> {
    head: usize,
    tail: usize,
    len: usize,
    slots: Box<[Option<T>]>,
}

/// Fixed-capacity power-of-two memory-safe ring buffer with zero runtime allocations in `try_push` / `try_pop`.
#[repr(C, align(64))]
pub struct ShmSpscRing<T: Copy, const N: usize> {
    inner: Mutex<RingState<T>>,
}

impl<T: Copy, const N: usize> ShmSpscRing<T, N> {
    const ASSERT_POW2: () = assert!(
        N > 0 && N.is_power_of_two(),
        "SPSC ring capacity must be power of two"
    );

    pub fn new_boxed() -> Box<Self> {
        let () = Self::ASSERT_POW2;
        let slots = vec![None; N].into_boxed_slice();
        let b = Box::new(Self {
            inner: Mutex::new(RingState {
                head: 0,
                tail: 0,
                len: 0,
                slots,
            }),
        });
        // Touch Mutex once at construction so macOS pthread_mutex lazy Box allocates before ZeroAllocScope.
        drop(b.inner.lock());
        b
    }

    #[inline]
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Pushes `item` with zero heap allocations (`false` if full).
    #[inline]
    pub fn try_push(&self, item: T) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.len >= N {
            return false;
        }
        let idx = g.head;
        g.slots[idx] = Some(item);
        g.head = (idx + 1) & (N - 1);
        g.len += 1;
        true
    }

    /// Pops next item in FIFO order with zero heap allocations (`None` if empty).
    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.len == 0 {
            return None;
        }
        let idx = g.tail;
        let item = g.slots[idx].take();
        g.tail = (idx + 1) & (N - 1);
        g.len -= 1;
        item
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn safe_concurrent_multi_producer_multi_consumer_stress() {
        let ring = Arc::new(*ShmSpscRing::<u64, 64>::new_boxed());
        std::thread::scope(|s| {
            for p in 0..4u64 {
                let r = Arc::clone(&ring);
                s.spawn(move || {
                    for i in 0..500u64 {
                        let val = (p << 32) | i;
                        while !r.try_push(val) {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            let popped = Arc::new(Mutex::new(Vec::with_capacity(2000)));
            for _ in 0..2 {
                let r = Arc::clone(&ring);
                let out = Arc::clone(&popped);
                s.spawn(move || loop {
                    if let Some(v) = r.try_pop() {
                        let mut g = out.lock().unwrap();
                        g.push(v);
                        if g.len() >= 2000 {
                            break;
                        }
                    } else if out.lock().unwrap().len() >= 2000 {
                        break;
                    } else {
                        std::thread::yield_now();
                    }
                });
            }
        });
        assert!(ring.try_pop().is_none());
    }
}

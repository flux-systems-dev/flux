//! Zero-allocation guard and counting global allocator for proving post-boot `0 B/op` execution.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

static GLOBAL_ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static GLOBAL_ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static GLOBAL_DEALLOC_COUNT: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static TLS_ALLOC_COUNT: Cell<u64> = const { Cell::new(0) };
    static TLS_ALLOC_BYTES: Cell<u64> = const { Cell::new(0) };
    static TLS_STRICT_NO_ALLOC: Cell<bool> = const { Cell::new(false) };
}

/// Drop-in global allocator wrapper around `std::alloc::System` that tracks both
/// global and per-thread heap allocations without allocating itself.
pub struct FluxCountingAllocator;

// SAFETY: Delegates directly to `std::alloc::System` while updating lock-free/TLS counters.
unsafe impl GlobalAlloc for FluxCountingAllocator {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        GLOBAL_ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        GLOBAL_ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);

        let _ = TLS_ALLOC_COUNT.try_with(|c| c.set(c.get().wrapping_add(1)));
        let _ = TLS_ALLOC_BYTES.try_with(|b| b.set(b.get().wrapping_add(layout.size() as u64)));

        // Note: We track counts rather than panicking inside `alloc` to avoid recursive
        // panic-formatter allocations; `ZeroAllocScope` asserts `delta == 0` cleanly.
        // SAFETY: Caller upholds `GlobalAlloc::alloc` layout preconditions.
        unsafe { System.alloc(layout) }
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        GLOBAL_DEALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions.
        unsafe { System.dealloc(ptr, layout) }
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        GLOBAL_ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        GLOBAL_ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);

        let _ = TLS_ALLOC_COUNT.try_with(|c| c.set(c.get().wrapping_add(1)));
        let _ = TLS_ALLOC_BYTES.try_with(|b| b.set(b.get().wrapping_add(layout.size() as u64)));

        // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions.
        unsafe { System.alloc_zeroed(layout) }
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        GLOBAL_ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        GLOBAL_ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);

        let _ = TLS_ALLOC_COUNT.try_with(|c| c.set(c.get().wrapping_add(1)));
        let _ = TLS_ALLOC_BYTES.try_with(|b| b.set(b.get().wrapping_add(new_size as u64)));

        // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Snapshot of thread-local heap allocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadAllocStats {
    pub count: u64,
    pub bytes: u64,
}

#[inline]
pub fn thread_alloc_stats() -> ThreadAllocStats {
    let count = TLS_ALLOC_COUNT.with(|c| c.get());
    let bytes = TLS_ALLOC_BYTES.with(|b| b.get());
    ThreadAllocStats { count, bytes }
}

#[inline]
pub fn global_alloc_count() -> u64 {
    GLOBAL_ALLOC_COUNT.load(Ordering::Relaxed)
}

/// RAII scope guard that verifies zero heap allocations occurred on the current shard thread
/// while the guard was active.
pub struct ZeroAllocScope {
    start: ThreadAllocStats,
    label: &'static str,
    armed: bool,
}

impl ZeroAllocScope {
    #[inline]
    pub fn enter(label: &'static str) -> Self {
        TLS_STRICT_NO_ALLOC.with(|f| f.set(true));
        Self {
            start: thread_alloc_stats(),
            label,
            armed: true,
        }
    }

    /// Explicitly verify zero allocations happened in this scope and disarm.
    #[inline]
    pub fn verify(mut self) {
        self.armed = false;
        TLS_STRICT_NO_ALLOC.with(|f| f.set(false));
        let end = thread_alloc_stats();
        let delta_count = end.count.saturating_sub(self.start.count);
        let delta_bytes = end.bytes.saturating_sub(self.start.bytes);
        assert_eq!(
            delta_count, 0,
            "ZeroAllocScope '{}' violated: {} heap allocations ({} bytes) occurred on hot path!",
            self.label, delta_count, delta_bytes
        );
    }

    /// Return `(alloc_count_delta, alloc_bytes_delta)` without panicking.
    #[inline]
    pub fn finish_delta(mut self) -> (u64, u64) {
        self.armed = false;
        TLS_STRICT_NO_ALLOC.with(|f| f.set(false));
        let end = thread_alloc_stats();
        (
            end.count.saturating_sub(self.start.count),
            end.bytes.saturating_sub(self.start.bytes),
        )
    }
}

impl Drop for ZeroAllocScope {
    fn drop(&mut self) {
        TLS_STRICT_NO_ALLOC.with(|f| f.set(false));
        if self.armed && !std::thread::panicking() {
            let end = thread_alloc_stats();
            let delta_count = end.count.saturating_sub(self.start.count);
            let delta_bytes = end.bytes.saturating_sub(self.start.bytes);
            assert_eq!(
                delta_count, 0,
                "ZeroAllocScope '{}' violated on drop: {} heap allocations ({} bytes)!",
                self.label, delta_count, delta_bytes
            );
        }
    }
}

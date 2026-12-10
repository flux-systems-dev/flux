//! Boot-time static `mmap` / hugepage memory arenas, 4 KiB DMA page pool, and `u32`-indexed slabs.

use std::io;
use std::mem::{align_of, size_of, MaybeUninit};
use std::ptr::NonNull;
use std::sync::Arc;

pub const SECTOR_SIZE: usize = 4096;
pub const HUGEPAGE_2M: usize = 2 * 1024 * 1024;
pub const INVALID_SLAB_IDX: u32 = u32::MAX;

/// Physical 4 KiB-aligned DMA buffer page suitable for `O_DIRECT` and `IORING_REGISTER_BUFFERS`.
#[repr(C, align(4096))]
#[derive(Clone, Copy)]
pub struct DmaPage4K {
    pub bytes: [u8; SECTOR_SIZE],
}

const _: () = assert!(size_of::<DmaPage4K>() == SECTOR_SIZE);
const _: () = assert!(align_of::<DmaPage4K>() == SECTOR_SIZE);

impl Default for DmaPage4K {
    #[inline]
    fn default() -> Self {
        Self {
            bytes: [0u8; SECTOR_SIZE],
        }
    }
}

/// Reference-counted `mmap` backing allocation shared by `HugeArena`, `DmaBufferPool`, and
/// `FixedSlab` so out-of-order drops can never unmap live pages before dependent slabs/pools drop.
struct ArenaRegion {
    raw_base: NonNull<u8>,
    raw_len: usize,
}

// SAFETY: Owns an anonymous private `mmap` region unmapped only when the last owner drops.
unsafe impl Send for ArenaRegion {}
// SAFETY: `ArenaRegion` only holds immutable `mmap` address/length metadata for `munmap` on drop.
unsafe impl Sync for ArenaRegion {}

impl Drop for ArenaRegion {
    fn drop(&mut self) {
        // SAFETY: `raw_base` and `raw_len` came directly from `libc::mmap`.
        unsafe {
            let _ = libc::munmap(self.raw_base.as_ptr().cast(), self.raw_len);
        }
    }
}

/// Boot-time virtual memory arena backed by `mmap` (with `MAP_HUGETLB` / `MADV_HUGEPAGE` on Linux)
/// and eagerly page-faulted at initialization so zero minor page faults occur on the hot path.
pub struct HugeArena {
    region: Arc<ArenaRegion>,
    aligned_base: NonNull<u8>,
    capacity: usize,
    offset: usize,
    sealed: bool,
    backed_by_hugetlb: bool,
}

// SAFETY: `HugeArena` owns an exclusive anonymous `mmap` region not shared across threads unless moved.
unsafe impl Send for HugeArena {}
// SAFETY: Shared references only inspect immutable metadata.
unsafe impl Sync for HugeArena {}

impl HugeArena {
    /// Allocate a pre-faulted static memory arena of at least `min_bytes`, aligned to 2 MiB.
    pub fn new(min_bytes: usize) -> io::Result<Self> {
        let capacity = min_bytes.max(HUGEPAGE_2M).next_multiple_of(HUGEPAGE_2M);

        #[cfg(target_os = "linux")]
        {
            // Attempt explicit 2 MiB MAP_HUGETLB first.
            // SAFETY: Anonymous private mmap with valid length and no fd.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    capacity,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_HUGETLB,
                    -1,
                    0,
                )
            };
            if ptr != libc::MAP_FAILED {
                let nn = NonNull::new(ptr.cast::<u8>()).expect("mmap returned null");
                // Pre-fault every 2 MiB hugepage at boot.
                // SAFETY: `nn` points to `capacity` writable bytes.
                unsafe { std::ptr::write_bytes(nn.as_ptr(), 0, capacity) };
                return Ok(Self {
                    region: Arc::new(ArenaRegion {
                        raw_base: nn,
                        raw_len: capacity,
                    }),
                    aligned_base: nn,
                    capacity,
                    offset: 0,
                    sealed: false,
                    backed_by_hugetlb: true,
                });
            }
        }

        // Fallback (macOS & unprivileged Linux containers): over-allocate by 2 MiB to align base
        // cleanly to a 2 MiB boundary, advise transparent hugepages on Linux, and pre-fault all pages.
        let raw_len = capacity + HUGEPAGE_2M;
        // SAFETY: Anonymous private mmap with valid length.
        let raw_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                raw_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw_ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        let raw_addr = raw_ptr as usize;
        let aligned_addr = raw_addr.next_multiple_of(HUGEPAGE_2M);
        let delta = aligned_addr - raw_addr;
        debug_assert!(delta + capacity <= raw_len);

        // SAFETY: `raw_ptr` is non-null (`!= MAP_FAILED`) and `delta` is within `raw_len`.
        let raw_base = unsafe { NonNull::new_unchecked(raw_ptr.cast::<u8>()) };
        // SAFETY: `aligned_addr` lies within `[raw_addr, raw_addr + raw_len)`.
        let aligned_base = unsafe { NonNull::new_unchecked(raw_ptr.cast::<u8>().add(delta)) };

        #[cfg(target_os = "linux")]
        {
            // Best-effort transparent hugepages hint on 2 MiB-aligned region.
            // SAFETY: Valid mmap range owned by us.
            unsafe {
                let _ = libc::madvise(
                    aligned_base.as_ptr().cast(),
                    capacity,
                    libc::MADV_HUGEPAGE,
                );
            }
        }

        // Eagerly touch every page at boot to wire PTEs and prevent soft page faults on hot path.
        // SAFETY: `aligned_base` has `capacity` valid writable bytes.
        unsafe {
            std::ptr::write_bytes(aligned_base.as_ptr(), 0, capacity);
        }

        Ok(Self {
            region: Arc::new(ArenaRegion { raw_base, raw_len }),
            aligned_base,
            capacity,
            offset: 0,
            sealed: false,
            backed_by_hugetlb: false,
        })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.offset
    }

    #[inline]
    pub fn remaining_bytes(&self) -> usize {
        self.capacity - self.offset
    }

    #[inline]
    pub fn is_backed_by_hugetlb(&self) -> bool {
        self.backed_by_hugetlb
    }

    /// Seal the arena after shard boot; any subsequent bump-allocation attempt panics.
    #[inline]
    pub fn seal(&mut self) {
        self.sealed = true;
    }

    #[inline]
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// Carve out a zero-initialized, `align`-aligned slice of `T` from the arena during boot.
    ///
    /// # Safety
    /// `T` must be valid when all-zero initialized (e.g. POD structs, integer arrays, `MaybeUninit<U>`).
    pub unsafe fn alloc_zeroed_slice<T>(&mut self, count: usize) -> NonNull<[T]> {
        assert!(
            !self.sealed,
            "HugeArena::alloc_zeroed_slice called after arena was sealed!"
        );
        let elem_align = align_of::<T>();
        assert!(
            elem_align <= HUGEPAGE_2M,
            "Requested alignment {} exceeds 2 MiB arena base alignment",
            elem_align
        );
        let elem_size = size_of::<T>();
        let byte_len = elem_size
            .checked_mul(count)
            .expect("arena slice byte size overflow");

        let aligned_offset = self.offset.next_multiple_of(elem_align);
        let end_offset = aligned_offset
            .checked_add(byte_len)
            .expect("arena offset overflow");
        assert!(
            end_offset <= self.capacity,
            "HugeArena exhausted: needed {} bytes (aligned from {}), capacity {}",
            end_offset,
            self.offset,
            self.capacity
        );

        self.offset = end_offset;
        // SAFETY: `aligned_offset + byte_len <= self.capacity`, aligned to `align_of::<T>()`,
        // and the entire `mmap` region was zero-filled at boot.
        let ptr = unsafe { self.aligned_base.as_ptr().add(aligned_offset).cast::<T>() };
        let slice_ptr = std::ptr::slice_from_raw_parts_mut(ptr, count);
        // SAFETY: `ptr` is non-null.
        unsafe { NonNull::new_unchecked(slice_ptr) }
    }
}

/// Pre-registered pool of 4 KiB-aligned DMA pages backed by a `HugeArena` or contiguous `mmap`.
/// Indexed by `u16` buffer indices matching `IORING_REGISTER_BUFFERS`.
pub struct DmaBufferPool {
    pages: NonNull<[DmaPage4K]>,
    free_stack: Vec<u16>,
    _region: Arc<ArenaRegion>,
}

// SAFETY: Exclusively owned by a single shard core.
unsafe impl Send for DmaBufferPool {}

impl DmaBufferPool {
    /// Carve a pool of `count` 4 KiB DMA pages out of `arena` during boot.
    pub fn from_arena(arena: &mut HugeArena, count: u16) -> Self {
        assert!(count > 0, "DmaBufferPool requires at least 1 page");
        let region = Arc::clone(&arena.region);
        // SAFETY: `DmaPage4K` is `[u8; 4096]`, valid when zero-initialized.
        let pages = unsafe { arena.alloc_zeroed_slice::<DmaPage4K>(count as usize) };
        let mut free_stack = Vec::with_capacity(count as usize);
        for idx in (0..count).rev() {
            free_stack.push(idx);
        }
        Self {
            pages,
            free_stack,
            _region: region,
        }
    }

    #[inline]
    pub fn capacity(&self) -> u16 {
        self.pages.len() as u16
    }

    #[inline]
    pub fn available(&self) -> usize {
        self.free_stack.len()
    }

    /// Allocate a 4 KiB buffer index in O(1) with zero heap allocations.
    #[inline]
    pub fn acquire(&mut self) -> Option<u16> {
        self.free_stack.pop()
    }

    /// Release a 4 KiB buffer index back to the pool in O(1) with zero heap allocations.
    #[inline]
    pub fn release(&mut self, buf_idx: u16) {
        debug_assert!((buf_idx as usize) < self.pages.len());
        debug_assert!(
            !self.free_stack.contains(&buf_idx),
            "double-release of DMA buffer {}",
            buf_idx
        );
        self.free_stack.push(buf_idx);
    }

    #[inline]
    pub fn page(&self, buf_idx: u16) -> &DmaPage4K {
        assert!((buf_idx as usize) < self.pages.len());
        // SAFETY: `buf_idx` bounds-checked and `self` borrows pool immutably.
        unsafe { &self.pages.as_ref()[buf_idx as usize] }
    }

    #[inline]
    pub fn page_mut(&mut self, buf_idx: u16) -> &mut DmaPage4K {
        assert!((buf_idx as usize) < self.pages.len());
        // SAFETY: `buf_idx` bounds-checked and `self` borrows pool exclusively.
        unsafe { &mut self.pages.as_mut()[buf_idx as usize] }
    }

    /// Return `libc::iovec` descriptors for `IORING_REGISTER_BUFFERS`.
    pub fn as_iovecs(&self) -> Vec<libc::iovec> {
        let len = self.pages.len();
        let base = self.pages.as_ptr().cast::<DmaPage4K>();
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            // SAFETY: `i < len` within the contiguous `DmaPage4K` slice.
            let page_ptr = unsafe { base.add(i) };
            out.push(libc::iovec {
                iov_base: page_ptr.cast(),
                iov_len: SECTOR_SIZE,
            });
        }
        out
    }
}

#[repr(C)]
struct SlabSlot<T> {
    occupied: bool,
    next_free: u32,
    value: MaybeUninit<T>,
}

/// Fixed-capacity, arena-backed slab allocator using 32-bit indices (`u32`) and an O(1)
/// intrusive singly-linked free list. Zero heap allocations occur after `from_arena()`.
pub struct FixedSlab<T> {
    slots: NonNull<[SlabSlot<T>]>,
    free_head: u32,
    len: u32,
    _region: Arc<ArenaRegion>,
}

// SAFETY: Exclusively owned by a single shard core; `T: Send`.
unsafe impl<T: Send> Send for FixedSlab<T> {}

impl<T> FixedSlab<T> {
    /// Carve a fixed slab of `capacity` slots from `arena` during boot.
    pub fn from_arena(arena: &mut HugeArena, capacity: u32) -> Self {
        assert!(
            capacity > 0 && capacity < INVALID_SLAB_IDX,
            "invalid FixedSlab capacity"
        );
        let region = Arc::clone(&arena.region);
        // SAFETY: `SlabSlot<T>` contains `bool`, `u32`, and `MaybeUninit<T>`; all-zero bytes
        // represent `occupied = false`, `next_free = 0`, and uninitialized `MaybeUninit<T>`.
        let mut slots = unsafe { arena.alloc_zeroed_slice::<SlabSlot<T>>(capacity as usize) };
        {
            // Initialize intrusive free list chain `0 -> 1 -> 2 -> ... -> INVALID_SLAB_IDX`.
            // SAFETY: Exclusively owned right after allocation.
            let slice = unsafe { slots.as_mut() };
            for (i, slot) in slice.iter_mut().enumerate() {
                slot.occupied = false;
                slot.next_free = if (i + 1) < capacity as usize {
                    (i + 1) as u32
                } else {
                    INVALID_SLAB_IDX
                };
            }
        }
        Self {
            slots,
            free_head: 0,
            len: 0,
            _region: region,
        }
    }

    #[inline]
    pub fn capacity(&self) -> u32 {
        self.slots.len() as u32
    }

    #[inline]
    pub fn len(&self) -> u32 {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn available(&self) -> u32 {
        self.capacity() - self.len
    }

    /// Drop any occupied values and reset the O(1) free list in place (`0` heap allocations).
    pub fn clear(&mut self) {
        let cap = self.slots.len();
        // SAFETY: Exclusive `&mut self` access over all `cap` slab slots.
        let slice = unsafe { self.slots.as_mut() };
        for (i, slot) in slice.iter_mut().enumerate() {
            if slot.occupied {
                slot.occupied = false;
                // SAFETY: `slot.occupied` was true so `slot.value` is initialized.
                unsafe {
                    slot.value.assume_init_drop();
                }
            }
            slot.next_free = if (i + 1) < cap {
                (i + 1) as u32
            } else {
                INVALID_SLAB_IDX
            };
        }
        self.free_head = 0;
        self.len = 0;
    }

    /// Insert `val` into an available slot in O(1) time without touching the heap.
    #[inline]
    pub fn insert(&mut self, val: T) -> Option<u32> {
        let idx = self.free_head;
        if idx == INVALID_SLAB_IDX {
            return None;
        }
        // SAFETY: `idx` came from `free_head` which is `< capacity`.
        let slot = unsafe { &mut self.slots.as_mut()[idx as usize] };
        debug_assert!(!slot.occupied);
        self.free_head = slot.next_free;
        slot.occupied = true;
        slot.next_free = INVALID_SLAB_IDX;
        slot.value.write(val);
        self.len += 1;
        Some(idx)
    }

    /// Remove and return the value at `idx` in O(1) time.
    #[inline]
    pub fn remove(&mut self, idx: u32) -> Option<T> {
        if idx as usize >= self.slots.len() {
            return None;
        }
        // SAFETY: Bounds checked above.
        let slot = unsafe { &mut self.slots.as_mut()[idx as usize] };
        if !slot.occupied {
            return None;
        }
        slot.occupied = false;
        slot.next_free = self.free_head;
        self.free_head = idx;
        self.len -= 1;
        // SAFETY: `slot.occupied` was true so `slot.value` was initialized.
        Some(unsafe { slot.value.assume_init_read() })
    }

    #[inline]
    pub fn get(&self, idx: u32) -> Option<&T> {
        if idx as usize >= self.slots.len() {
            return None;
        }
        // SAFETY: Bounds checked above.
        let slot = unsafe { &self.slots.as_ref()[idx as usize] };
        if !slot.occupied {
            return None;
        }
        // SAFETY: `slot.occupied` guarantees `slot.value` is initialized.
        Some(unsafe { slot.value.assume_init_ref() })
    }

    #[inline]
    pub fn get_mut(&mut self, idx: u32) -> Option<&mut T> {
        if idx as usize >= self.slots.len() {
            return None;
        }
        // SAFETY: Bounds checked above.
        let slot = unsafe { &mut self.slots.as_mut()[idx as usize] };
        if !slot.occupied {
            return None;
        }
        // SAFETY: `slot.occupied` guarantees `slot.value` is initialized.
        Some(unsafe { slot.value.assume_init_mut() })
    }

    #[inline]
    pub fn contains(&self, idx: u32) -> bool {
        if idx as usize >= self.slots.len() {
            return false;
        }
        // SAFETY: Bounds checked above.
        unsafe { self.slots.as_ref()[idx as usize].occupied }
    }
}

impl<T> Drop for FixedSlab<T> {
    fn drop(&mut self) {
        if std::mem::needs_drop::<T>() {
            // SAFETY: Exclusive drop access; Arena memory outlives `FixedSlab` if dropped first,
            // or `T: Copy` requires no drop.
            let slice = unsafe { self.slots.as_mut() };
            for slot in slice.iter_mut() {
                if slot.occupied {
                    slot.occupied = false;
                    // SAFETY: `occupied` was true.
                    unsafe { slot.value.assume_init_drop() };
                }
            }
        }
    }
}

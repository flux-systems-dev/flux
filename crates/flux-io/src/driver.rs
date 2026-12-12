//! Zero-vtable monomorphized `IoDriver` trait and platform implementations:
//! - `SimDriver`: Deterministic VOPR fault-injecting NVMe simulator (torn writes, bit-rot, stalls).
//! - `DarwinDriver`: macOS native pre-allocated `F_NOCACHE` + `F_FULLFSYNC`/`pwrite` backend.
//! - `UringDriver`: Linux 6.1+ `SINGLE_ISSUER | COOP_TASKRUN | DEFER_TASKRUN` + `O_DIRECT` + `RWF_DSYNC`.

use crate::arena::{DmaBufferPool, SECTOR_SIZE};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use crate::arena::DmaPage4K;
use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::path::Path;

/// Registered file handle slot (maps 1:1 to `IORING_REGISTER_FILES` fixed table index on Linux).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileSlot(pub u16);

/// Completion event reaped from the underlying I/O ring without heap allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoCompletion {
    pub user_data: u64,
    pub result: i32,
}

/// Durability flush mode for macOS local development vs. strict power-loss NVMe FUA simulation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityMode {
    /// Full hardware platter/NAND barrier (`RWF_DSYNC` on Linux, `F_FULLFSYNC` on macOS).
    StrictFua,
    /// Kernel page-cache bypass write (`O_DIRECT` / `F_NOCACHE` `pwrite`) without Darwin drive-cache flush.
    DirectNoCacheOnly,
}

impl DurabilityMode {
    /// Brings a buffered file next to the log (the metadata journal) to the durability this mode
    /// gives log sectors, so one commit never pays a stronger barrier for one file than the other.
    pub fn sync_file(self, file: &File) -> io::Result<()> {
        match self {
            Self::StrictFua => file.sync_data(),
            Self::DirectNoCacheOnly => hand_file_to_device(file),
        }
    }
}

/// `fsync(2)` on macOS writes the file's dirty pages to the drive without waiting for the drive
/// to empty its write cache, which is what an `F_NOCACHE` sector write gives the log.
/// `File::sync_data` would issue `F_FULLFSYNC` instead.
#[cfg(target_os = "macos")]
fn hand_file_to_device(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: `file` keeps the descriptor open for the whole call.
    if unsafe { libc::fsync(file.as_raw_fd()) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Elsewhere `fdatasync` is the weakest call that reaches the device at all.
#[cfg(not(target_os = "macos"))]
fn hand_file_to_device(file: &File) -> io::Result<()> {
    file.sync_data()
}

/// Compile-time monomorphized storage I/O driver owned by a single shard core.
///
/// Designed for zero heap allocations on `submit_*` and `poll_completions`.
pub trait IoDriver {
    /// What this driver's durable writes survive. Strict unless a backend says otherwise.
    fn durability(&self) -> DurabilityMode {
        DurabilityMode::StrictFua
    }

    /// Open or create a pre-allocated segment file of `size_bytes` (must be a multiple of 4096)
    /// and register it in a fixed `FileSlot`. Refuses to shrink an existing larger segment.
    fn open_segment(&mut self, path: &Path, size_bytes: u64) -> io::Result<FileSlot>;

    /// Open or create a growable segment file of at least `min_size_bytes` (must be a multiple of
    /// 4096) without truncating if the existing file is already larger, returning `(slot, actual_bytes)`.
    fn open_segment_at_least(
        &mut self,
        path: &Path,
        min_size_bytes: u64,
    ) -> io::Result<(FileSlot, u64)> {
        let slot = self.open_segment(path, min_size_bytes)?;
        let len = self.segment_len(slot)?;
        Ok((slot, len.max(min_size_bytes)))
    }

    /// Return the current byte length of an opened segment file (`file`).
    fn segment_len(&self, file: FileSlot) -> io::Result<u64>;

    /// Extend an already-opened segment file in-place to `new_size_bytes` (must be a multiple of
    /// 4096 and `>=` its current length), preserving `file`'s `FileSlot` registration.
    fn grow_segment(&mut self, file: FileSlot, new_size_bytes: u64) -> io::Result<()>;

    /// Register the shard's `DmaBufferPool` pages with the kernel (`IORING_REGISTER_BUFFERS` on Linux).
    fn register_dma_pool(&mut self, pool: &DmaBufferPool) -> io::Result<()>;

    /// Queue an aligned 4 KiB durable FUA write from `pool.page(buf_idx)` to `(file, byte_offset)`.
    fn submit_write_sector_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()>;

    /// Queue an aligned 4 KiB direct write without a per-sector hardware cache flush (used for
    /// streaming multi-megabyte CAS blobs followed by a single `sync_file_data` barrier at the end).
    fn submit_write_sector_unflushed(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        self.submit_write_sector_fua(file, byte_offset, buf_idx, pool, user_data)
    }

    /// Issue a single hardware media flush barrier (`F_FULLFSYNC` on macOS `StrictFua`,
    /// `fdatasync` on Linux) after streaming a multi-sector CAS blob.
    fn sync_file_data(&mut self, _file: FileSlot) -> io::Result<()> {
        Ok(())
    }

    /// Queue an aligned 4 KiB direct read from `(file, byte_offset)` into `pool.page_mut(buf_idx)`.
    fn submit_read_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()>;

    /// Submit queued operations and reap up to `out.len()` completions (`min_complete` blocks until met).
    fn flush_and_reap(
        &mut self,
        min_complete: usize,
        out: &mut [IoCompletion],
    ) -> io::Result<usize>;

    /// Push an unmatched `IoCompletion` back onto the driver's stash queue so synchronous
    /// helpers (`ColdSleepStore`, `Blake3CasArena`, `SuperBlockStore`) NEVER drop in-flight
    /// `SegmentedWal` completions on the floor!
    fn stash_completion(&mut self, cqe: IoCompletion);

    /// Reap completions until a completion matching `expected_ud` arrives, preserving every
    /// non-matching completion in FIFO order inside the driver's stash queue so `SegmentedWal`
    /// receives 100% of its completions on subsequent `flush_and_reap` calls (`0` heap allocs).
    fn flush_and_reap_tagged(
        &mut self,
        expected_ud: u64,
        zero_err_msg: &'static str,
    ) -> io::Result<IoCompletion> {
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        let mut deferred_stack = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 64];
        let mut deferred_len = 0usize;
        let mut deferred_overflow: Vec<IoCompletion> = Vec::new();
        let mut matched: Option<IoCompletion> = None;
        let mut loop_err: Option<io::Error> = None;

        while matched.is_none() {
            match self.flush_and_reap(1, &mut cqes) {
                Ok(0) => {
                    loop_err = Some(io::Error::other(zero_err_msg));
                    break;
                }
                Ok(n) => {
                    for cqe in &cqes[..n] {
                        if matched.is_none() && cqe.user_data == expected_ud {
                            matched = Some(*cqe);
                        } else if deferred_len < deferred_stack.len() {
                            deferred_stack[deferred_len] = *cqe;
                            deferred_len += 1;
                        } else {
                            deferred_overflow.push(*cqe);
                        }
                    }
                }
                Err(e) => {
                    loop_err = Some(e);
                    break;
                }
            }
        }

        for item in &deferred_stack[..deferred_len] {
            self.stash_completion(*item);
        }
        for item in deferred_overflow {
            self.stash_completion(item);
        }

        match (matched, loop_err) {
            (Some(cqe), _) => Ok(cqe),
            (None, Some(e)) => Err(e),
            (None, None) => Err(io::Error::other(zero_err_msg)),
        }
    }

    /// Persist a multi-sector contiguous payload (`payload`, zero-padded to a 4 KiB sector multiple)
    /// at `(file, byte_offset)` with a single trailing hardware durability barrier (`F_FULLFSYNC` /
    /// `IORING_OP_FSYNC(DATASYNC)`), avoiding O(N) per-sector cache flushes on multi-MiB CAS blobs.
    fn write_contiguous_blob_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        payload: &[u8],
        scratch_buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data_base: u64,
    ) -> io::Result<()> {
        let sectors_needed = payload.len().div_ceil(SECTOR_SIZE).max(1) as u64;
        let tag_base = if user_data_base >= 0x0001_0000_0000_0000 {
            user_data_base & 0xFFFF_0000_0000_0000
        } else {
            0xCA50_0000_0000_0000
        };
        for s in 0..sectors_needed {
            let chunk_start = (s as usize) * SECTOR_SIZE;
            let chunk_end = (chunk_start + SECTOR_SIZE).min(payload.len());
            let dst = &mut pool.page_mut(scratch_buf_idx).bytes;
            if chunk_start < payload.len() {
                let slice_len = chunk_end - chunk_start;
                dst[..slice_len].copy_from_slice(&payload[chunk_start..chunk_end]);
                if slice_len < SECTOR_SIZE {
                    dst[slice_len..].fill(0);
                }
            } else {
                dst.fill(0);
            }
            let expected_ud = tag_base | (s & 0xFFFF_FFFF_FFFF);
            self.submit_write_sector_fua(
                file,
                byte_offset + s * (SECTOR_SIZE as u64),
                scratch_buf_idx,
                pool,
                expected_ud,
            )?;
            let cqe = self.flush_and_reap_tagged(expected_ud, "CAS sector write yielded 0 CQEs")?;
            if cqe.result != (SECTOR_SIZE as i32) {
                return Err(io::Error::other("CAS sector write failed"));
            }
        }
        Ok(())
    }

    fn read_contiguous_blob(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        out_buf: &mut [u8],
        scratch_buf_idx: u16,
        pool: &mut DmaBufferPool,
    ) -> io::Result<()> {
        let sectors_needed = out_buf.len().div_ceil(SECTOR_SIZE).max(1) as u64;
        for s in 0..sectors_needed {
            let expected_ud = 0xCA52_0000_0000_0000 | (s & 0xFFFF_FFFF_FFFF);
            self.submit_read_sector(
                file,
                byte_offset + s * (SECTOR_SIZE as u64),
                scratch_buf_idx,
                pool,
                expected_ud,
            )?;
            let cqe = self.flush_and_reap_tagged(expected_ud, "CAS sector read yielded 0 CQEs")?;
            if cqe.result != (SECTOR_SIZE as i32) {
                return Err(io::Error::other("CAS sector read failed"));
            }
            let chunk_start = (s as usize) * SECTOR_SIZE;
            if chunk_start < out_buf.len() {
                let chunk_end = (chunk_start + SECTOR_SIZE).min(out_buf.len());
                let slice_len = chunk_end - chunk_start;
                out_buf[chunk_start..chunk_end]
                    .copy_from_slice(&pool.page(scratch_buf_idx).bytes[..slice_len]);
            }
        }
        Ok(())
    }
}

// ============================================================================
// 1. Deterministic Fault-Injecting NVMe Simulator (`SimDriver`)
// ============================================================================

/// Programmable hardware fault rule for VOPR-style deterministic chaos testing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimFault {
    /// Only write the first `valid_prefix_bytes` (`1..4095`) of the 4 KiB sector, leaving prior
    /// NAND bytes intact in the tail (simulates torn power-loss write).
    TornWrite {
        file: FileSlot,
        sector_idx: u64,
        valid_prefix_bytes: u16,
    },
    /// Silently drop an `RWF_DSYNC` write while still reporting `result = 4096` (tests `prev_sector_mac`
    /// lost-write / misdirected-write detection!).
    SilentDroppedWrite { file: FileSlot, sector_idx: u64 },
    /// Write the 4 KiB sector to `wrong_sector_idx` instead of `sector_idx` (controller firmware bug).
    MisdirectedWrite {
        file: FileSlot,
        sector_idx: u64,
        wrong_sector_idx: u64,
    },
    /// Flip `bit_mask` at `byte_in_sector` on disk after writing (silent NAND bit-rot).
    BitFlipOnDisk {
        file: FileSlot,
        sector_idx: u64,
        byte_in_sector: u16,
        xor_mask: u8,
    },
    /// Return `-EIO` (`-5`) on write completion.
    IoError { file: FileSlot, sector_idx: u64 },
}

struct SimFile {
    name: String,
    sectors: Vec<[u8; SECTOR_SIZE]>,
    volatile_sectors: Vec<[u8; SECTOR_SIZE]>,
    volatile_dirty_words: Vec<u64>,
    has_volatile_dirty: bool,
}

impl SimFile {
    fn new(name: String, num_sectors: usize) -> Self {
        Self {
            name,
            sectors: vec![[0u8; SECTOR_SIZE]; num_sectors],
            volatile_sectors: vec![[0u8; SECTOR_SIZE]; num_sectors],
            volatile_dirty_words: vec![0u64; num_sectors.div_ceil(64)],
            has_volatile_dirty: false,
        }
    }

    #[inline]
    fn set_volatile_sector(&mut self, idx: usize, bytes: &[u8; SECTOR_SIZE]) {
        self.volatile_sectors[idx] = *bytes;
        self.volatile_dirty_words[idx / 64] |= 1u64 << (idx % 64);
        self.has_volatile_dirty = true;
    }

    #[inline]
    fn clear_volatile_bit(&mut self, idx: usize) {
        if idx / 64 < self.volatile_dirty_words.len() {
            self.volatile_dirty_words[idx / 64] &= !(1u64 << (idx % 64));
        }
    }

    #[inline]
    fn is_volatile_dirty(&self, idx: usize) -> bool {
        self.has_volatile_dirty
            && (idx / 64 < self.volatile_dirty_words.len())
            && (self.volatile_dirty_words[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    fn flush_volatile_to_durable(&mut self) {
        if !self.has_volatile_dirty {
            return;
        }
        for (w_idx, word) in self.volatile_dirty_words.iter_mut().enumerate() {
            let mut bits = *word;
            *word = 0;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let sec = w_idx * 64 + bit;
                if sec < self.sectors.len() {
                    self.sectors[sec] = self.volatile_sectors[sec];
                }
            }
        }
        self.has_volatile_dirty = false;
    }

    fn discard_volatile(&mut self) {
        if !self.has_volatile_dirty {
            return;
        }
        self.volatile_dirty_words.fill(0);
        self.has_volatile_dirty = false;
    }
}

#[derive(Clone, Copy)]
#[allow(clippy::large_enum_variant)]
enum PendingOpKind {
    Read,
    Write {
        file: FileSlot,
        sector_idx: u64,
        data: [u8; SECTOR_SIZE],
        fault: Option<SimFault>,
        fua: bool,
    },
}

#[derive(Clone, Copy)]
struct PendingOp {
    ready_at_tick: u64,
    completion: IoCompletion,
    kind: PendingOpKind,
}

/// Deterministic, zero-syscall in-memory NVMe block simulator with programmable hardware faults
/// and completion reordering/stalls.
pub struct SimDriver {
    files: Vec<SimFile>,
    pending: Vec<PendingOp>,
    stashed_cqes: VecDeque<IoCompletion>,
    faults: Vec<SimFault>,
    now_tick: u64,
    default_write_latency_ticks: u64,
    stall_extra_ticks: u64,
    rng_state: u64,
    reorder_completions: bool,
    power_loss_torn_prefix_bytes: Option<u16>,
}

impl SimDriver {
    pub fn new(seed: u64) -> Self {
        Self {
            files: Vec::with_capacity(16),
            pending: Vec::with_capacity(256),
            stashed_cqes: VecDeque::with_capacity(256),
            faults: Vec::with_capacity(64),
            now_tick: 0,
            default_write_latency_ticks: 1,
            stall_extra_ticks: 0,
            rng_state: seed ^ 0x9E37_79B9_7F4A_7C15,
            reorder_completions: false,
            power_loss_torn_prefix_bytes: None,
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        // SplitMix64 deterministic PRNG.
        self.rng_state = self.rng_state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn set_reorder_completions(&mut self, enable: bool) {
        self.reorder_completions = enable;
    }

    /// Arm partial/torn sector writes (`valid_prefix_bytes` in `1..4095`) on any uncompleted
    /// in-flight write when `simulate_power_loss_reset` fires.
    pub fn set_power_loss_torn_bytes(&mut self, valid_prefix_bytes: Option<u16>) {
        self.power_loss_torn_prefix_bytes = valid_prefix_bytes;
    }

    /// Inject an NVMe GC gray-failure latency stall (in simulated ticks) for subsequent writes.
    pub fn set_write_stall_ticks(&mut self, extra_ticks: u64) {
        self.stall_extra_ticks = extra_ticks;
    }

    pub fn current_tick(&self) -> u64 {
        self.now_tick
    }

    pub fn advance_ticks(&mut self, delta: u64) {
        self.now_tick = self.now_tick.saturating_add(delta);
    }

    /// Arm a one-shot hardware fault rule.
    pub fn inject_fault(&mut self, fault: SimFault) {
        self.faults.push(fault);
    }

    /// Directly corrupt a single byte on the simulated NAND platter (for bit-rot recovery tests).
    pub fn corrupt_sector_byte(
        &mut self,
        file: FileSlot,
        sector_idx: u64,
        byte_offset: usize,
        xor_mask: u8,
    ) {
        assert!(byte_offset < SECTOR_SIZE);
        let f = &mut self.files[file.0 as usize];
        f.sectors[sector_idx as usize][byte_offset] ^= xor_mask;
        f.clear_volatile_bit(sector_idx as usize);
    }

    /// Directly inspect raw 4 KiB sector bytes on simulated NAND.
    pub fn raw_sector(&self, file: FileSlot, sector_idx: u64) -> &[u8; SECTOR_SIZE] {
        &self.files[file.0 as usize].sectors[sector_idx as usize]
    }

    /// Overwrite a sector with arbitrary raw bytes (e.g. simulating pre-existing recycled segment garbage).
    pub fn overwrite_raw_sector(
        &mut self,
        file: FileSlot,
        sector_idx: u64,
        bytes: &[u8; SECTOR_SIZE],
    ) {
        let f = &mut self.files[file.0 as usize];
        f.sectors[sector_idx as usize] = *bytes;
        f.clear_volatile_bit(sector_idx as usize);
    }

    /// Simulate sudden power loss: drop all un-reaped in-flight writes (except any armed torn-write
    /// prefix) and discard any unflushed volatile page-cache writes without advancing state.
    pub fn simulate_power_loss_reset(&mut self) {
        let global_torn = self.power_loss_torn_prefix_bytes;
        for op in &self.pending {
            if let PendingOpKind::Write {
                file,
                sector_idx,
                ref data,
                fault,
                ..
            } = op.kind
            {
                let torn_prefix = match fault {
                    Some(SimFault::TornWrite {
                        valid_prefix_bytes, ..
                    }) => Some(valid_prefix_bytes),
                    _ => global_torn,
                };
                if let Some(valid_prefix_bytes) = torn_prefix {
                    let n = (valid_prefix_bytes as usize).min(SECTOR_SIZE);
                    let f = &mut self.files[file.0 as usize];
                    if (sector_idx as usize) < f.sectors.len() {
                        f.sectors[sector_idx as usize][..n].copy_from_slice(&data[..n]);
                        f.clear_volatile_bit(sector_idx as usize);
                    }
                }
            }
        }
        for f in &mut self.files {
            f.discard_volatile();
        }
        self.pending.clear();
        self.stashed_cqes.clear();
        self.faults.clear();
        self.stall_extra_ticks = 0;
        self.power_loss_torn_prefix_bytes = None;
    }

    fn apply_reaped_write(
        &mut self,
        file: FileSlot,
        sector_idx: u64,
        src: &[u8; SECTOR_SIZE],
        fault: Option<SimFault>,
        fua: bool,
    ) {
        let f = &mut self.files[file.0 as usize];
        match fault {
            Some(SimFault::IoError { .. }) | Some(SimFault::SilentDroppedWrite { .. }) => {}
            Some(SimFault::MisdirectedWrite {
                wrong_sector_idx, ..
            }) => {
                let dst_idx = wrong_sector_idx as usize;
                if fua {
                    f.sectors[dst_idx] = *src;
                    f.clear_volatile_bit(dst_idx);
                } else {
                    f.set_volatile_sector(dst_idx, src);
                }
            }
            Some(SimFault::TornWrite {
                valid_prefix_bytes, ..
            }) => {
                let n = (valid_prefix_bytes as usize).min(SECTOR_SIZE);
                let dst_idx = sector_idx as usize;
                f.sectors[dst_idx][..n].copy_from_slice(&src[..n]);
                f.clear_volatile_bit(dst_idx);
            }
            Some(SimFault::BitFlipOnDisk {
                byte_in_sector,
                xor_mask,
                ..
            }) => {
                let mut mutated = *src;
                mutated[(byte_in_sector as usize) % SECTOR_SIZE] ^= xor_mask;
                let dst_idx = sector_idx as usize;
                if fua {
                    f.sectors[dst_idx] = mutated;
                    f.clear_volatile_bit(dst_idx);
                } else {
                    f.set_volatile_sector(dst_idx, &mutated);
                }
            }
            None => {
                let dst_idx = sector_idx as usize;
                if fua {
                    f.sectors[dst_idx] = *src;
                    f.clear_volatile_bit(dst_idx);
                } else {
                    f.set_volatile_sector(dst_idx, src);
                }
            }
        }
    }

    fn enqueue_sector_write(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
        fua: bool,
    ) -> io::Result<()> {
        assert_eq!(
            byte_offset % (SECTOR_SIZE as u64),
            0,
            "O_DIRECT write offset must be 4 KiB aligned"
        );
        let sector_idx = byte_offset / (SECTOR_SIZE as u64);
        assert!(
            (sector_idx as usize) < self.files[file.0 as usize].sectors.len(),
            "SimDriver write sector_idx {} out of bounds (len {})",
            sector_idx,
            self.files[file.0 as usize].sectors.len()
        );
        if self.pending.len() == self.pending.capacity() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "SimDriver submission queue full",
            ));
        }

        let data = pool.page(buf_idx).bytes;
        let fault = self.take_matching_fault(file, sector_idx);
        if let Some(SimFault::MisdirectedWrite {
            wrong_sector_idx, ..
        }) = fault
        {
            assert!(
                (wrong_sector_idx as usize) < self.files[file.0 as usize].sectors.len(),
                "SimDriver misdirected sector_idx {} out of bounds",
                wrong_sector_idx
            );
        }

        let result: i32 = match fault {
            Some(SimFault::IoError { .. }) | Some(SimFault::TornWrite { .. }) => -libc::EIO,
            Some(SimFault::SilentDroppedWrite { .. })
            | Some(SimFault::MisdirectedWrite { .. })
            | Some(SimFault::BitFlipOnDisk { .. })
            | None => SECTOR_SIZE as i32,
        };

        let jitter = if self.reorder_completions {
            self.next_u64() % 4
        } else {
            0
        };
        let ready_at_tick =
            self.now_tick + self.default_write_latency_ticks + self.stall_extra_ticks + jitter;

        self.pending.push(PendingOp {
            ready_at_tick,
            completion: IoCompletion { user_data, result },
            kind: PendingOpKind::Write {
                file,
                sector_idx,
                data,
                fault,
                fua,
            },
        });
        Ok(())
    }

    fn take_matching_fault(&mut self, file: FileSlot, sector_idx: u64) -> Option<SimFault> {
        let pos = self.faults.iter().position(|f| match *f {
            SimFault::TornWrite {
                file: f_slot,
                sector_idx: s_idx,
                ..
            }
            | SimFault::SilentDroppedWrite {
                file: f_slot,
                sector_idx: s_idx,
            }
            | SimFault::MisdirectedWrite {
                file: f_slot,
                sector_idx: s_idx,
                ..
            }
            | SimFault::BitFlipOnDisk {
                file: f_slot,
                sector_idx: s_idx,
                ..
            }
            | SimFault::IoError {
                file: f_slot,
                sector_idx: s_idx,
            } => f_slot == file && s_idx == sector_idx,
        });
        pos.map(|idx| self.faults.swap_remove(idx))
    }

    fn open_segment_inner(
        &mut self,
        path: &Path,
        size_bytes: u64,
        allow_larger: bool,
    ) -> io::Result<(FileSlot, u64)> {
        assert_eq!(
            size_bytes % (SECTOR_SIZE as u64),
            0,
            "segment size must be a multiple of 4096"
        );
        let name = path.to_string_lossy().into_owned();
        if let Some((idx, existing)) = self
            .files
            .iter_mut()
            .enumerate()
            .find(|(_, f)| f.name == name)
        {
            let needed = (size_bytes / SECTOR_SIZE as u64) as usize;
            if existing.sectors.len() > needed && !allow_larger {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing destructive truncation of existing segment {}: on-disk bytes {} exceeds requested {}",
                        name,
                        existing.sectors.len() * SECTOR_SIZE,
                        size_bytes
                    ),
                ));
            }
            if existing.sectors.len() < needed {
                existing.sectors.resize(needed, [0u8; SECTOR_SIZE]);
                existing.volatile_sectors.resize(needed, [0u8; SECTOR_SIZE]);
                existing
                    .volatile_dirty_words
                    .resize(needed.div_ceil(64), 0u64);
            }
            let actual_bytes = (existing.sectors.len() as u64) * (SECTOR_SIZE as u64);
            return Ok((FileSlot(idx as u16), actual_bytes));
        }

        let num_sectors = (size_bytes / SECTOR_SIZE as u64) as usize;
        let slot = FileSlot(self.files.len() as u16);
        self.files.push(SimFile::new(name, num_sectors));
        Ok((slot, size_bytes))
    }
}

impl IoDriver for SimDriver {
    fn open_segment(&mut self, path: &Path, size_bytes: u64) -> io::Result<FileSlot> {
        self.open_segment_inner(path, size_bytes, false).map(|(slot, _)| slot)
    }

    fn open_segment_at_least(
        &mut self,
        path: &Path,
        min_size_bytes: u64,
    ) -> io::Result<(FileSlot, u64)> {
        self.open_segment_inner(path, min_size_bytes, true)
    }

    fn segment_len(&self, file: FileSlot) -> io::Result<u64> {
        let f = self
            .files
            .get(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        Ok((f.sectors.len() as u64) * (SECTOR_SIZE as u64))
    }

    fn grow_segment(&mut self, file: FileSlot, new_size_bytes: u64) -> io::Result<()> {
        if new_size_bytes == 0 || !new_size_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "grow_segment size must be a positive multiple of 4096",
            ));
        }
        let f = self
            .files
            .get_mut(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        let new_sectors = (new_size_bytes / SECTOR_SIZE as u64) as usize;
        if new_sectors < f.sectors.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "refusing to shrink simulated segment",
            ));
        }
        if new_sectors > f.sectors.len() {
            f.sectors.resize(new_sectors, [0u8; SECTOR_SIZE]);
            f.volatile_sectors.resize(new_sectors, [0u8; SECTOR_SIZE]);
            f.volatile_dirty_words.resize(new_sectors.div_ceil(64), 0u64);
        }
        Ok(())
    }

    fn register_dma_pool(&mut self, _pool: &DmaBufferPool) -> io::Result<()> {
        Ok(())
    }

    fn submit_write_sector_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        self.enqueue_sector_write(file, byte_offset, buf_idx, pool, user_data, true)
    }

    fn submit_write_sector_unflushed(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        self.enqueue_sector_write(file, byte_offset, buf_idx, pool, user_data, false)
    }

    fn sync_file_data(&mut self, file: FileSlot) -> io::Result<()> {
        self.files[file.0 as usize].flush_volatile_to_durable();
        Ok(())
    }

    fn submit_read_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        assert_eq!(
            byte_offset % (SECTOR_SIZE as u64),
            0,
            "O_DIRECT read offset must be 4 KiB aligned"
        );
        if self.pending.len() == self.pending.capacity() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "SimDriver submission queue full",
            ));
        }
        let sector_idx = (byte_offset / SECTOR_SIZE as u64) as usize;
        let f = &self.files[file.0 as usize];
        let src = if f.is_volatile_dirty(sector_idx) {
            &f.volatile_sectors[sector_idx]
        } else {
            &f.sectors[sector_idx]
        };
        pool.page_mut(buf_idx).bytes.copy_from_slice(src);

        self.pending.push(PendingOp {
            ready_at_tick: self.now_tick + 1,
            completion: IoCompletion {
                user_data,
                result: SECTOR_SIZE as i32,
            },
            kind: PendingOpKind::Read,
        });
        Ok(())
    }

    fn flush_and_reap(
        &mut self,
        min_complete: usize,
        out: &mut [IoCompletion],
    ) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let mut count = 0usize;
        while count < out.len() {
            let Some(stashed) = self.stashed_cqes.pop_front() else {
                break;
            };
            out[count] = stashed;
            count += 1;
        }
        while count < out.len() {
            // Reap any ready completions at `now_tick` and apply durable/volatile writes upon completion.
            let mut idx = 0;
            while idx < self.pending.len() && count < out.len() {
                if self.pending[idx].ready_at_tick <= self.now_tick {
                    let item = self.pending.swap_remove(idx);
                    if let PendingOpKind::Write {
                        file,
                        sector_idx,
                        ref data,
                        fault,
                        fua,
                    } = item.kind
                    {
                        self.apply_reaped_write(file, sector_idx, data, fault, fua);
                    }
                    out[count] = item.completion;
                    count += 1;
                } else {
                    idx += 1;
                }
            }
            if count >= min_complete || self.pending.is_empty() {
                if min_complete == 0 && !self.pending.is_empty() {
                    self.now_tick = self.now_tick.saturating_add(1);
                }
                break;
            }
            // Fast-forward simulated clock to earliest pending completion.
            if let Some(next_tick) = self.pending.iter().map(|p| p.ready_at_tick).min() {
                self.now_tick = next_tick;
            } else {
                break;
            }
        }
        Ok(count)
    }

    fn stash_completion(&mut self, cqe: IoCompletion) {
        self.stashed_cqes.push_back(cqe);
    }
}

// ============================================================================
// 2. macOS Native Pre-Allocated `F_NOCACHE` Backend (`DarwinDriver`)
// ============================================================================

#[cfg(target_os = "macos")]
pub struct DarwinDriver {
    fds: Vec<libc::c_int>,
    completions: Vec<IoCompletion>,
    stashed_cqes: VecDeque<IoCompletion>,
    durability: DurabilityMode,
}

#[cfg(target_os = "macos")]
impl DarwinDriver {
    pub fn new(durability: DurabilityMode, queue_depth: usize) -> Self {
        Self {
            fds: Vec::with_capacity(16),
            completions: Vec::with_capacity(queue_depth.max(64)),
            stashed_cqes: VecDeque::with_capacity(queue_depth.max(256)),
            durability,
        }
    }

    fn open_segment_inner(
        &mut self,
        path: &Path,
        size_bytes: u64,
        allow_larger: bool,
    ) -> io::Result<(FileSlot, u64)> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        assert_eq!(size_bytes % (SECTOR_SIZE as u64), 0);
        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in path"))?;

        // SAFETY: Valid CString path probed before `O_CREAT` so newly created directory entries are fsynced.
        let existed_before = unsafe {
            let mut pre_st: libc::stat = std::mem::zeroed();
            libc::stat(c_path.as_ptr(), &mut pre_st) == 0
        };

        // SAFETY: Valid CString path opened RW.
        let fd = unsafe { libc::open(c_path.as_ptr(), libc::O_CREAT | libc::O_RDWR, 0o644) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }

        // Bypass macOS unified buffer cache (`F_NOCACHE`, macOS counterpart to `O_DIRECT`).
        // SAFETY: Valid open fd.
        let actual_size = unsafe {
            if libc::fcntl(fd, libc::F_NOCACHE, 1) == -1 {
                let err = io::Error::last_os_error();
                let _ = libc::close(fd);
                return Err(err);
            }

            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) == -1 {
                let err = io::Error::last_os_error();
                let _ = libc::close(fd);
                return Err(err);
            }
            let cur_size = st.st_size.max(0) as u64;
            if cur_size > size_bytes && !allow_larger {
                let _ = libc::close(fd);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing destructive truncation of existing segment {:?}: on-disk bytes {} exceeds requested {}",
                        path, cur_size, size_bytes
                    ),
                ));
            }
            let target_size = if cur_size > size_bytes {
                cur_size.next_multiple_of(SECTOR_SIZE as u64)
            } else {
                size_bytes
            };
            if cur_size < target_size {
                // Pre-allocate only the missing extent via `F_PREALLOCATE` + `ftruncate`
                // so reopening an existing segment never allocates `+target_size` past EOF.
                let mut store = libc::fstore_t {
                    fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
                    fst_posmode: libc::F_PEOFPOSMODE,
                    fst_offset: 0,
                    fst_length: (target_size - cur_size) as libc::off_t,
                    fst_bytesalloc: 0,
                };
                if libc::fcntl(fd, libc::F_PREALLOCATE, &mut store) == -1 {
                    store.fst_flags = libc::F_ALLOCATEALL;
                    let _ = libc::fcntl(fd, libc::F_PREALLOCATE, &mut store);
                }
                if libc::ftruncate(fd, target_size as libc::off_t) == -1 {
                    let err = io::Error::last_os_error();
                    let _ = libc::close(fd);
                    return Err(err);
                }
            }

            if !existed_before || cur_size < target_size {
                let sync_rc = if self.durability == DurabilityMode::StrictFua {
                    let full_rc = libc::fcntl(fd, libc::F_FULLFSYNC);
                    if full_rc == -1 {
                        libc::fsync(fd)
                    } else {
                        0
                    }
                } else {
                    libc::fsync(fd)
                };
                if sync_rc == -1 {
                    let err = io::Error::last_os_error();
                    let _ = libc::close(fd);
                    return Err(err);
                }
                if let Err(err) = fsync_parent_dir(path) {
                    let _ = libc::close(fd);
                    return Err(err);
                }
            }
            target_size
        };

        let slot = FileSlot(self.fds.len() as u16);
        self.fds.push(fd);
        Ok((slot, actual_size))
    }
}

#[cfg(target_os = "macos")]
impl Drop for DarwinDriver {
    fn drop(&mut self) {
        for &fd in &self.fds {
            if fd >= 0 {
                // SAFETY: Valid file descriptor owned by `DarwinDriver`.
                unsafe {
                    let _ = libc::close(fd);
                }
            }
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[inline]
unsafe fn pwrite_retry_eintr(
    fd: libc::c_int,
    buf: *const libc::c_void,
    count: usize,
    offset: libc::off_t,
) -> isize {
    loop {
        let rc = unsafe { libc::pwrite(fd, buf, count, offset) };
        if rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return rc;
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[inline]
unsafe fn pread_retry_eintr(
    fd: libc::c_int,
    buf: *mut libc::c_void,
    count: usize,
    offset: libc::off_t,
) -> isize {
    loop {
        let rc = unsafe { libc::pread(fd, buf, count, offset) };
        if rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return rc;
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn fsync_parent_dir(path: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let c_dir = CString::new(parent.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in parent path"))?;
    // SAFETY: Valid CString directory path opened read-only.
    let dir_fd = unsafe { libc::open(c_dir.as_ptr(), libc::O_RDONLY) };
    if dir_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: Valid `dir_fd`.
    let rc = unsafe { libc::fsync(dir_fd) };
    let saved_err = if rc == -1 {
        Some(io::Error::last_os_error())
    } else {
        None
    };
    // SAFETY: Valid `dir_fd` owned locally.
    unsafe {
        let _ = libc::close(dir_fd);
    }
    if let Some(err) = saved_err {
        let raw = err.raw_os_error();
        if raw != Some(libc::EINVAL) && raw != Some(libc::ENOTSUP) {
            return Err(err);
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
impl IoDriver for DarwinDriver {
    fn durability(&self) -> DurabilityMode {
        self.durability
    }

    fn open_segment(&mut self, path: &Path, size_bytes: u64) -> io::Result<FileSlot> {
        self.open_segment_inner(path, size_bytes, false)
            .map(|(slot, _)| slot)
    }

    fn open_segment_at_least(
        &mut self,
        path: &Path,
        min_size_bytes: u64,
    ) -> io::Result<(FileSlot, u64)> {
        self.open_segment_inner(path, min_size_bytes, true)
    }

    fn segment_len(&self, file: FileSlot) -> io::Result<u64> {
        let &fd = self
            .fds
            .get(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        // SAFETY: `fd` is a valid open descriptor owned by `DarwinDriver`.
        unsafe {
            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(st.st_size.max(0) as u64)
        }
    }

    fn grow_segment(&mut self, file: FileSlot, new_size_bytes: u64) -> io::Result<()> {
        if new_size_bytes == 0 || !new_size_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "grow_segment size must be a positive multiple of 4096",
            ));
        }
        let &fd = self
            .fds
            .get(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        // SAFETY: `fd` is a valid open descriptor owned by `DarwinDriver`.
        unsafe {
            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) == -1 {
                return Err(io::Error::last_os_error());
            }
            let cur_size = st.st_size.max(0) as u64;
            if new_size_bytes < cur_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to shrink segment file",
                ));
            }
            if new_size_bytes == cur_size {
                return Ok(());
            }
            let mut store = libc::fstore_t {
                fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
                fst_posmode: libc::F_PEOFPOSMODE,
                fst_offset: 0,
                fst_length: (new_size_bytes - cur_size) as libc::off_t,
                fst_bytesalloc: 0,
            };
            if libc::fcntl(fd, libc::F_PREALLOCATE, &mut store) == -1 {
                store.fst_flags = libc::F_ALLOCATEALL;
                let _ = libc::fcntl(fd, libc::F_PREALLOCATE, &mut store);
            }
            if libc::ftruncate(fd, new_size_bytes as libc::off_t) == -1 {
                return Err(io::Error::last_os_error());
            }
            let sync_rc = if self.durability == DurabilityMode::StrictFua {
                let full_rc = libc::fcntl(fd, libc::F_FULLFSYNC);
                if full_rc == -1 {
                    libc::fsync(fd)
                } else {
                    0
                }
            } else {
                libc::fsync(fd)
            };
            if sync_rc == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    fn register_dma_pool(&mut self, _pool: &DmaBufferPool) -> io::Result<()> {
        Ok(())
    }

    fn submit_write_sector_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let page: &DmaPage4K = pool.page(buf_idx);

        // SAFETY: `page.bytes` is a 4096-byte aligned buffer and `fd` is valid.
        let written = unsafe {
            pwrite_retry_eintr(
                fd,
                page.bytes.as_ptr().cast(),
                SECTOR_SIZE,
                byte_offset as libc::off_t,
            )
        };
        let result = if written < 0 {
            -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else if self.durability == DurabilityMode::StrictFua {
            // SAFETY: Valid `fd`; `F_FULLFSYNC` flushes Darwin NVMe controller cache.
            let rc = unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) };
            if rc == -1 {
                -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
            } else {
                written as i32
            }
        } else {
            written as i32
        };

        debug_assert!(self.completions.len() < self.completions.capacity());
        self.completions.push(IoCompletion { user_data, result });
        Ok(())
    }

    fn submit_write_sector_unflushed(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let page: &DmaPage4K = pool.page(buf_idx);

        // SAFETY: `page.bytes` is a 4096-byte aligned buffer and `fd` is valid (`F_NOCACHE`).
        let written = unsafe {
            pwrite_retry_eintr(
                fd,
                page.bytes.as_ptr().cast(),
                SECTOR_SIZE,
                byte_offset as libc::off_t,
            )
        };
        let result = if written < 0 {
            -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else {
            written as i32
        };

        debug_assert!(self.completions.len() < self.completions.capacity());
        self.completions.push(IoCompletion { user_data, result });
        Ok(())
    }

    fn sync_file_data(&mut self, file: FileSlot) -> io::Result<()> {
        if self.durability == DurabilityMode::StrictFua {
            let fd = self.fds[file.0 as usize];
            // SAFETY: Valid `fd`; flushes all preceding `pwrite` sectors on `fd` to Darwin NVMe NAND.
            let rc = unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    fn submit_read_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let page: &mut DmaPage4K = pool.page_mut(buf_idx);

        // SAFETY: `page.bytes` is a valid 4096-byte aligned destination buffer.
        let n = unsafe {
            pread_retry_eintr(
                fd,
                page.bytes.as_mut_ptr().cast(),
                SECTOR_SIZE,
                byte_offset as libc::off_t,
            )
        };
        let result = if n < 0 {
            -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else {
            n as i32
        };

        debug_assert!(self.completions.len() < self.completions.capacity());
        self.completions.push(IoCompletion { user_data, result });
        Ok(())
    }

    fn flush_and_reap(
        &mut self,
        _min_complete: usize,
        out: &mut [IoCompletion],
    ) -> io::Result<usize> {
        let mut count = 0usize;
        while count < out.len() {
            let Some(stashed) = self.stashed_cqes.pop_front() else {
                break;
            };
            out[count] = stashed;
            count += 1;
        }
        if count < out.len() && !self.completions.is_empty() {
            let rem = (out.len() - count).min(self.completions.len());
            for (i, item) in self.completions.drain(..rem).enumerate() {
                out[count + i] = item;
            }
            count += rem;
        }
        Ok(count)
    }

    fn stash_completion(&mut self, cqe: IoCompletion) {
        self.stashed_cqes.push_back(cqe);
    }

    fn write_contiguous_blob_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        payload: &[u8],
        scratch_buf_idx: u16,
        pool: &mut DmaBufferPool,
        _user_data_base: u64,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let full_bytes = (payload.len() / SECTOR_SIZE) * SECTOR_SIZE;
        let mut written_prefix = 0usize;
        while written_prefix < full_bytes {
            // SAFETY: Valid slice range within `payload` and valid `fd`.
            let n = unsafe {
                pwrite_retry_eintr(
                    fd,
                    payload.as_ptr().add(written_prefix).cast(),
                    full_bytes - written_prefix,
                    (byte_offset + written_prefix as u64) as libc::off_t,
                )
            };
            if n <= 0 {
                return Err(io::Error::last_os_error());
            }
            written_prefix += n as usize;
        }

        if payload.len() > full_bytes || payload.is_empty() {
            let tail = &payload[full_bytes..];
            let dst = &mut pool.page_mut(scratch_buf_idx).bytes;
            dst[..tail.len()].copy_from_slice(tail);
            if tail.len() < SECTOR_SIZE {
                dst[tail.len()..].fill(0);
            }
            // SAFETY: `dst` is a 4096-byte aligned page and `fd` is valid.
            let n = unsafe {
                pwrite_retry_eintr(
                    fd,
                    dst.as_ptr().cast(),
                    SECTOR_SIZE,
                    (byte_offset + full_bytes as u64) as libc::off_t,
                )
            };
            if n != SECTOR_SIZE as isize {
                return Err(io::Error::last_os_error());
            }
        }

        if self.durability == DurabilityMode::StrictFua {
            // SAFETY: Valid `fd`; single `F_FULLFSYNC` flushes all written CAS sectors at once!
            let rc = unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    fn read_contiguous_blob(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        out_buf: &mut [u8],
        scratch_buf_idx: u16,
        pool: &mut DmaBufferPool,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let full_bytes = (out_buf.len() / SECTOR_SIZE) * SECTOR_SIZE;
        let mut read_prefix = 0usize;
        while read_prefix < full_bytes {
            // SAFETY: Valid mutable slice range within `out_buf` and valid `fd`.
            let n = unsafe {
                pread_retry_eintr(
                    fd,
                    out_buf.as_mut_ptr().add(read_prefix).cast(),
                    full_bytes - read_prefix,
                    (byte_offset + read_prefix as u64) as libc::off_t,
                )
            };
            if n <= 0 {
                return Err(io::Error::last_os_error());
            }
            read_prefix += n as usize;
        }

        if out_buf.len() > full_bytes {
            let tail_len = out_buf.len() - full_bytes;
            let page_ptr = pool.page_mut(scratch_buf_idx).bytes.as_mut_ptr();
            // SAFETY: `scratch_buf_idx` page is 4096-byte aligned and `fd` is valid.
            let n = unsafe {
                pread_retry_eintr(
                    fd,
                    page_ptr.cast(),
                    SECTOR_SIZE,
                    (byte_offset + full_bytes as u64) as libc::off_t,
                )
            };
            if n != SECTOR_SIZE as isize {
                return Err(io::Error::other("CAS tail sector read failed"));
            }
            out_buf[full_bytes..]
                .copy_from_slice(&pool.page(scratch_buf_idx).bytes[..tail_len]);
        }
        Ok(())
    }
}

// ============================================================================
// 3. Bare-Metal Linux 6.1+ `io_uring` Backend (`UringDriver`)
// ============================================================================

#[cfg(target_os = "linux")]
#[repr(C, align(4096))]
struct AlignedReadBounce([u8; 1_048_576]);

#[cfg(target_os = "linux")]
impl AlignedReadBounce {
    fn new_boxed() -> Box<Self> {
        let layout = std::alloc::Layout::new::<Self>();
        // SAFETY: `AlignedReadBounce` is a plain `[u8; 1_048_576]` valid for all-zero bytes,
        // and `layout` has non-zero size (`1_048_576`) and 4096-byte alignment. Allocating
        // directly on the heap avoids placing a 1 MiB temporary on 2 MiB debug test stacks.
        unsafe {
            let ptr = std::alloc::alloc_zeroed(layout) as *mut Self;
            if ptr.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            Box::from_raw(ptr)
        }
    }
}

#[cfg(target_os = "linux")]
pub struct UringDriver {
    entries: u32,
    ring: Option<io_uring::IoUring>,
    stashed_cqes: VecDeque<IoCompletion>,
    fds: Vec<libc::c_int>,
    files_registered: bool,
    buffers_registered: bool,
    fallback_sync: bool,
    kernel_in_flight: usize,
    bounce: Box<AlignedReadBounce>,
}

#[cfg(target_os = "linux")]
impl UringDriver {
    /// Prepare a `UringDriver` whose `SINGLE_ISSUER | COOP_TASKRUN | DEFER_TASKRUN` kernel ring
    /// is lazily initialized on the first `open_segment` / `register_dma_pool` call on the
    /// owning pinned shard thread (satisfying Linux 6.1+'s strict `TID` check without `-EEXIST`!).
    ///
    /// If `io_uring_setup` or buffer/file registration fails with `EPERM`, `ENOSYS`, or `ENOMEM`
    /// (e.g., default Docker seccomp or tight `RLIMIT_MEMLOCK`), `UringDriver` transparently falls
    /// back to aligned synchronous `pread`/`pwrite` + `fdatasync` queued into `stashed_cqes`.
    pub fn new(entries: u32) -> io::Result<Self> {
        Ok(Self {
            entries: entries.max(32),
            ring: None,
            stashed_cqes: VecDeque::with_capacity((entries as usize).max(256)),
            fds: Vec::with_capacity(32),
            files_registered: false,
            buffers_registered: false,
            fallback_sync: false,
            kernel_in_flight: 0,
            bounce: AlignedReadBounce::new_boxed(),
        })
    }

    /// Construct a `UringDriver` pinned directly to synchronous `pread`/`pwrite` + `fdatasync`
    /// fallback mode (used to exercise container seccomp / `RLIMIT_MEMLOCK` fallback paths).
    pub fn new_sync_fallback(entries: u32) -> io::Result<Self> {
        let mut drv = Self::new(entries)?;
        drv.fallback_sync = true;
        Ok(drv)
    }

    #[inline]
    pub fn is_using_sync_fallback(&self) -> bool {
        self.fallback_sync
    }

    #[inline]
    pub fn is_uring_native(&self) -> bool {
        !self.fallback_sync
    }

    #[inline]
    fn is_uring_fallback_err(err: &io::Error) -> bool {
        matches!(
            err.raw_os_error(),
            Some(libc::EPERM) | Some(libc::ENOSYS) | Some(libc::ENOMEM)
        )
    }

    fn switch_to_sync_fallback(&mut self) {
        if let Some(ref ring) = self.ring {
            if self.files_registered {
                let _ = ring.submitter().unregister_files();
            }
            if self.buffers_registered {
                let _ = ring.submitter().unregister_buffers();
            }
        }
        self.ring = None;
        self.files_registered = false;
        self.buffers_registered = false;
        self.fallback_sync = true;
        self.kernel_in_flight = 0;
    }

    #[inline]
    fn ensure_ring(&mut self) -> io::Result<Option<&mut io_uring::IoUring>> {
        if self.fallback_sync {
            return Ok(None);
        }
        if self.ring.is_none() {
            match io_uring::IoUring::builder()
                .setup_single_issuer()
                .setup_coop_taskrun()
                .setup_taskrun_flag()
                .setup_defer_taskrun()
                .build(self.entries)
                .or_else(|_| io_uring::IoUring::new(self.entries))
            {
                Ok(r) => self.ring = Some(r),
                Err(e) if Self::is_uring_fallback_err(&e) => {
                    self.switch_to_sync_fallback();
                    return Ok(None);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(self.ring.as_mut())
    }

    fn sync_registered_files(&mut self) -> io::Result<()> {
        if self.fallback_sync {
            return Ok(());
        }
        let fds_snapshot = self.fds.clone();
        let was_reg = self.files_registered;
        let Some(ring) = self.ensure_ring()? else {
            return Ok(());
        };
        if was_reg {
            let _ = ring.submitter().unregister_files();
            self.files_registered = false;
        }
        if !fds_snapshot.is_empty() {
            let reg_res = {
                let Some(ring) = self.ensure_ring()? else {
                    return Ok(());
                };
                ring.submitter().register_files(&fds_snapshot)
            };
            match reg_res {
                Ok(()) => {
                    self.files_registered = true;
                }
                Err(e) if Self::is_uring_fallback_err(&e) && self.kernel_in_flight == 0 => {
                    self.switch_to_sync_fallback();
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    #[inline]
    fn sync_pwrite_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
        fua: bool,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let page: &DmaPage4K = pool.page(buf_idx);
        // SAFETY: `page.bytes` is 4096-byte aligned (valid for `O_DIRECT`) and `fd` is valid.
        let written = unsafe {
            pwrite_retry_eintr(
                fd,
                page.bytes.as_ptr().cast(),
                SECTOR_SIZE,
                byte_offset as libc::off_t,
            )
        };
        let result = if written < 0 {
            -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else if fua {
            // SAFETY: Valid `fd`; flushes data to durable storage.
            let rc = unsafe { libc::fdatasync(fd) };
            if rc != 0 {
                -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
            } else {
                written as i32
            }
        } else {
            written as i32
        };
        self.stashed_cqes.push_back(IoCompletion { user_data, result });
        Ok(())
    }

    #[inline]
    fn sync_pread_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let fd = self.fds[file.0 as usize];
        let page: &mut DmaPage4K = pool.page_mut(buf_idx);
        // SAFETY: `page.bytes` is 4096-byte aligned (valid for `O_DIRECT`) and `fd` is valid.
        let n = unsafe {
            pread_retry_eintr(
                fd,
                page.bytes.as_mut_ptr().cast(),
                SECTOR_SIZE,
                byte_offset as libc::off_t,
            )
        };
        let result = if n < 0 {
            -io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else {
            n as i32
        };
        self.stashed_cqes.push_back(IoCompletion { user_data, result });
        Ok(())
    }

    fn open_segment_inner(
        &mut self,
        path: &Path,
        size_bytes: u64,
        allow_larger: bool,
    ) -> io::Result<(FileSlot, u64)> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        assert_eq!(size_bytes % (SECTOR_SIZE as u64), 0);
        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in path"))?;

        // SAFETY: Valid CString path probed before `O_CREAT` so newly created directory entries are fsynced.
        let existed_before = unsafe {
            let mut pre_st: libc::stat = std::mem::zeroed();
            libc::stat(c_path.as_ptr(), &mut pre_st) == 0
        };

        // Open with `O_DIRECT` to bypass Linux page cache completely; fallback without O_DIRECT on tmpfs.
        // SAFETY: Valid CString path.
        let mut fd = unsafe {
            libc::open(
                c_path.as_ptr(),
                libc::O_CREAT | libc::O_RDWR | libc::O_DIRECT,
                0o644,
            )
        };
        if fd < 0 {
            // SAFETY: Fallback for filesystems like tmpfs in CI that reject O_DIRECT.
            fd = unsafe { libc::open(c_path.as_ptr(), libc::O_CREAT | libc::O_RDWR, 0o644) };
        }
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }

        // Pre-allocate contiguous extents via `fallocate` so `RWF_DSYNC` never updates inode metadata.
        // SAFETY: Valid fd.
        let actual_size = unsafe {
            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) != 0 {
                let err = io::Error::last_os_error();
                let _ = libc::close(fd);
                return Err(err);
            }
            let cur_size = st.st_size.max(0) as u64;
            if cur_size > size_bytes && !allow_larger {
                let _ = libc::close(fd);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing destructive truncation of existing segment {:?}: on-disk bytes {} exceeds requested {}",
                        path, cur_size, size_bytes
                    ),
                ));
            }
            let target_size = if cur_size > size_bytes {
                cur_size.next_multiple_of(SECTOR_SIZE as u64)
            } else {
                size_bytes
            };
            if cur_size < target_size {
                let rc = libc::fallocate(fd, 0, 0, target_size as libc::off_t);
                if rc != 0 && libc::ftruncate(fd, target_size as libc::off_t) != 0 {
                    let err = io::Error::last_os_error();
                    let _ = libc::close(fd);
                    return Err(err);
                }
            }
            if !existed_before || cur_size < target_size {
                if libc::fsync(fd) != 0 {
                    let err = io::Error::last_os_error();
                    let _ = libc::close(fd);
                    return Err(err);
                }
                if let Err(err) = fsync_parent_dir(path) {
                    let _ = libc::close(fd);
                    return Err(err);
                }
            }
            target_size
        };

        let slot = FileSlot(self.fds.len() as u16);
        self.fds.push(fd);
        self.sync_registered_files()?;
        Ok((slot, actual_size))
    }
}

#[cfg(target_os = "linux")]
impl Drop for UringDriver {
    fn drop(&mut self) {
        if let Some(ref ring) = self.ring {
            if self.files_registered {
                let _ = ring.submitter().unregister_files();
            }
            if self.buffers_registered {
                let _ = ring.submitter().unregister_buffers();
            }
        }
        for &fd in &self.fds {
            if fd >= 0 {
                // SAFETY: Valid file descriptor owned by `UringDriver`.
                unsafe {
                    let _ = libc::close(fd);
                }
            }
        }
    }
}

#[cfg(target_os = "linux")]
impl IoDriver for UringDriver {
    fn open_segment(&mut self, path: &Path, size_bytes: u64) -> io::Result<FileSlot> {
        self.open_segment_inner(path, size_bytes, false)
            .map(|(slot, _)| slot)
    }

    fn open_segment_at_least(
        &mut self,
        path: &Path,
        min_size_bytes: u64,
    ) -> io::Result<(FileSlot, u64)> {
        self.open_segment_inner(path, min_size_bytes, true)
    }

    fn segment_len(&self, file: FileSlot) -> io::Result<u64> {
        let &fd = self
            .fds
            .get(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        // SAFETY: `fd` is a valid open descriptor owned by `UringDriver`.
        unsafe {
            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(st.st_size.max(0) as u64)
        }
    }

    fn grow_segment(&mut self, file: FileSlot, new_size_bytes: u64) -> io::Result<()> {
        if new_size_bytes == 0 || !new_size_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "grow_segment size must be a positive multiple of 4096",
            ));
        }
        let &fd = self
            .fds
            .get(file.0 as usize)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid FileSlot"))?;
        // SAFETY: `fd` is a valid open descriptor owned by `UringDriver`. Extending the inode
        // in-place preserves the existing `fd` and its registered `IORING_REGISTER_FILES` `FileSlot`.
        unsafe {
            let mut st: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut st) != 0 {
                return Err(io::Error::last_os_error());
            }
            let cur_size = st.st_size.max(0) as u64;
            if new_size_bytes < cur_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to shrink segment file",
                ));
            }
            if new_size_bytes == cur_size {
                return Ok(());
            }
            let delta = (new_size_bytes - cur_size) as libc::off_t;
            let rc = libc::posix_fallocate(fd, cur_size as libc::off_t, delta);
            if rc != 0 && libc::ftruncate(fd, new_size_bytes as libc::off_t) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::fsync(fd) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    fn register_dma_pool(&mut self, pool: &DmaBufferPool) -> io::Result<()> {
        if self.fallback_sync {
            return Ok(());
        }
        let iovecs = pool.as_iovecs();
        let reg_res = {
            let Some(ring) = self.ensure_ring()? else {
                return Ok(());
            };
            // SAFETY: `pool` is backed by a reference-counted `HugeArena` whose memory outlives I/O operations.
            unsafe { ring.submitter().register_buffers(&iovecs) }
        };
        match reg_res {
            Ok(()) => {
                self.buffers_registered = true;
                Ok(())
            }
            Err(e) if Self::is_uring_fallback_err(&e) && self.kernel_in_flight == 0 => {
                self.switch_to_sync_fallback();
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn submit_write_sector_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        use io_uring::{opcode, types};

        let _ = self.ensure_ring()?;
        if self.fallback_sync || !self.buffers_registered || !self.files_registered {
            return self.sync_pwrite_sector(file, byte_offset, buf_idx, pool, user_data, true);
        }

        let ptr = pool.page(buf_idx).bytes.as_ptr();
        let entry = opcode::WriteFixed::new(
            types::Fixed(file.0 as u32),
            ptr,
            SECTOR_SIZE as u32,
            buf_idx,
        )
        .offset(byte_offset)
        .rw_flags(libc::RWF_DSYNC)
        .build()
        .user_data(user_data);

        let ring = self.ring.as_mut().unwrap();
        // SAFETY: `ptr` belongs to registered `buf_idx` in `DmaBufferPool` and stays live until CQE.
        unsafe {
            ring.submission()
                .push(&entry)
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "io_uring SQ full"))?;
        }
        self.kernel_in_flight += 1;
        Ok(())
    }

    fn submit_write_sector_unflushed(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        use io_uring::{opcode, types};

        let _ = self.ensure_ring()?;
        if self.fallback_sync || !self.buffers_registered || !self.files_registered {
            return self.sync_pwrite_sector(file, byte_offset, buf_idx, pool, user_data, false);
        }

        let ptr = pool.page(buf_idx).bytes.as_ptr();
        let entry = opcode::WriteFixed::new(
            types::Fixed(file.0 as u32),
            ptr,
            SECTOR_SIZE as u32,
            buf_idx,
        )
        .offset(byte_offset)
        .build()
        .user_data(user_data);

        let ring = self.ring.as_mut().unwrap();
        // SAFETY: `ptr` belongs to registered `buf_idx` in `DmaBufferPool` and stays live until CQE.
        unsafe {
            ring.submission()
                .push(&entry)
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "io_uring SQ full"))?;
        }
        self.kernel_in_flight += 1;
        Ok(())
    }

    fn sync_file_data(&mut self, file: FileSlot) -> io::Result<()> {
        let fd = self.fds[file.0 as usize];
        // SAFETY: Valid `fd`; flushes all preceding unflushed sectors to NVMe media.
        let rc = unsafe { libc::fdatasync(fd) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn submit_read_sector(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        buf_idx: u16,
        pool: &mut DmaBufferPool,
        user_data: u64,
    ) -> io::Result<()> {
        use io_uring::{opcode, types};

        let _ = self.ensure_ring()?;
        if self.fallback_sync || !self.buffers_registered || !self.files_registered {
            return self.sync_pread_sector(file, byte_offset, buf_idx, pool, user_data);
        }

        let ptr = pool.page_mut(buf_idx).bytes.as_mut_ptr();
        let entry = opcode::ReadFixed::new(
            types::Fixed(file.0 as u32),
            ptr,
            SECTOR_SIZE as u32,
            buf_idx,
        )
        .offset(byte_offset)
        .build()
        .user_data(user_data);

        let ring = self.ring.as_mut().unwrap();
        // SAFETY: `ptr` belongs to registered `buf_idx` in `DmaBufferPool` and stays live until CQE.
        unsafe {
            ring.submission()
                .push(&entry)
                .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "io_uring SQ full"))?;
        }
        self.kernel_in_flight += 1;
        Ok(())
    }

    fn flush_and_reap(
        &mut self,
        min_complete: usize,
        out: &mut [IoCompletion],
    ) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let mut count = 0usize;
        while count < out.len() {
            let Some(stashed) = self.stashed_cqes.pop_front() else {
                break;
            };
            out[count] = stashed;
            count += 1;
        }
        if count >= out.len() || self.fallback_sync {
            return Ok(count);
        }
        let rem_min = min_complete.saturating_sub(count);
        let kernel_pending = self.kernel_in_flight;
        let Some(ring) = self.ensure_ring()? else {
            return Ok(count);
        };
        let sq_len = ring.submission().len();
        let cq_ready = ring.completion().len();

        if sq_len == 0 && cq_ready == 0 && kernel_pending == 0 {
            return Ok(count);
        }

        let target_ready = rem_min.min(kernel_pending.max(cq_ready));
        if target_ready > 0 && cq_ready < target_ready {
            let need = target_ready - cq_ready;
            loop {
                match ring.submit_and_wait(need) {
                    Ok(_) => break,
                    Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        } else if sq_len > 0 || (cq_ready == 0 && kernel_pending > 0) {
            // Submit queued SQEs and harvest any `DEFER_TASKRUN` completions non-blockingly (`GETEVENTS`, want=0).
            let to_submit = ring.submission().len() as u32;
            ring.submission().sync();
            loop {
                // SAFETY: `min_complete = 0` with `EnterFlags::GETEVENTS` submits `to_submit` SQEs and
                // runs deferred `task_work` immediately without blocking or passing a sigmask.
                let res = unsafe {
                    ring.submitter().enter::<libc::sigset_t>(
                        to_submit,
                        0,
                        io_uring::EnterFlags::GETEVENTS.bits(),
                        None,
                    )
                };
                match res {
                    Ok(_) => break,
                    Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }

        let mut cq = ring.completion();
        let mut reaped_from_ring = 0usize;
        // CRITICAL: Check `count < out.len()` BEFORE calling `cq.next()` so we NEVER pop and discard
        // the `(out.len() + 1)`-th CQE from the kernel CQ ring when `cq.len() > out.len()`!
        while count < out.len() {
            let Some(cqe) = cq.next() else {
                break;
            };
            out[count] = IoCompletion {
                user_data: cqe.user_data(),
                result: cqe.result(),
            };
            count += 1;
            reaped_from_ring += 1;
        }
        drop(cq);
        self.kernel_in_flight = self.kernel_in_flight.saturating_sub(reaped_from_ring);
        Ok(count)
    }

    fn stash_completion(&mut self, cqe: IoCompletion) {
        self.stashed_cqes.push_back(cqe);
    }

    fn write_contiguous_blob_fua(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        payload: &[u8],
        _scratch_buf_idx: u16,
        _pool: &mut DmaBufferPool,
        user_data_base: u64,
    ) -> io::Result<()> {
        use io_uring::{opcode, types};

        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        let _ = self.ensure_ring()?;
        let fd = self.fds[file.0 as usize];
        let total_bytes = payload.len().div_ceil(SECTOR_SIZE).max(1) * SECTOR_SIZE;
        let bounce_cap = self.bounce.0.len();
        let mut written_off = 0usize;
        while written_off < total_bytes {
            let chunk_bytes = (total_bytes - written_off).min(bounce_cap);
            if written_off < payload.len() {
                let copy_len = (payload.len() - written_off).min(chunk_bytes);
                self.bounce.0[..copy_len]
                    .copy_from_slice(&payload[written_off..written_off + copy_len]);
                if copy_len < chunk_bytes {
                    self.bounce.0[copy_len..chunk_bytes].fill(0);
                }
            } else {
                self.bounce.0[..chunk_bytes].fill(0);
            }
            let mut sub_off = 0usize;
            while sub_off < chunk_bytes {
                // SAFETY: `self.bounce` is 4096-byte aligned (`O_DIRECT` compliant),
                // `chunk_bytes - sub_off` is 4096-byte aligned when `sub_off` is sector-aligned,
                // and `fd` is a valid open file descriptor.
                let n = unsafe {
                    pwrite_retry_eintr(
                        fd,
                        self.bounce.0.as_ptr().add(sub_off).cast(),
                        chunk_bytes - sub_off,
                        (byte_offset + (written_off + sub_off) as u64) as libc::off_t,
                    )
                };
                if n <= 0 {
                    return Err(io::Error::last_os_error());
                }
                sub_off += n as usize;
            }
            written_off += chunk_bytes;
        }

        if self.fallback_sync || !self.files_registered {
            return self.sync_file_data(file);
        }

        let tag_base = if user_data_base >= 0x0001_0000_0000_0000 {
            user_data_base & 0xFFFF_0000_0000_0000
        } else {
            0xCA50_0000_0000_0000
        };
        // Single trailing `IORING_OP_FSYNC(DATASYNC)` barrier for the entire multi-MiB blob!
        let expected_fsync_ud = 0xCA5F_0000_0000_0000 | ((tag_base >> 48) & 0xFFFF);
        let fsync_entry = opcode::Fsync::new(types::Fixed(file.0 as u32))
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(expected_fsync_ud);
        {
            let ring = self.ring.as_mut().unwrap();
            // SAFETY: Valid registered fixed file slot.
            unsafe {
                ring.submission()
                    .push(&fsync_entry)
                    .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "io_uring SQ full"))?;
            }
            self.kernel_in_flight += 1;
        }
        let fsync_cqe =
            self.flush_and_reap_tagged(expected_fsync_ud, "CAS fdatasync yielded 0 CQEs")?;
        if fsync_cqe.result < 0 {
            return Err(io::Error::from_raw_os_error(-fsync_cqe.result));
        }
        Ok(())
    }

    fn read_contiguous_blob(
        &mut self,
        file: FileSlot,
        byte_offset: u64,
        out_buf: &mut [u8],
        _scratch_buf_idx: u16,
        _pool: &mut DmaBufferPool,
    ) -> io::Result<()> {
        debug_assert_eq!(byte_offset % (SECTOR_SIZE as u64), 0);
        if out_buf.is_empty() {
            return Ok(());
        }
        let fd = self.fds[file.0 as usize];
        let mut copied = 0usize;
        while copied < out_buf.len() {
            let rem = out_buf.len() - copied;
            let want_exact = rem.min(self.bounce.0.len());
            let aligned_read = want_exact.div_ceil(SECTOR_SIZE) * SECTOR_SIZE;
            let mut got = 0usize;
            while got < aligned_read {
                // SAFETY: `self.bounce` is `align(4096)` (satisfying Linux `O_DIRECT`), `aligned_read <= 65536`,
                // and `(byte_offset + copied + got)` is `4096`-byte aligned.
                let n = unsafe {
                    libc::pread(
                        fd,
                        self.bounce.0.as_mut_ptr().add(got).cast(),
                        aligned_read - got,
                        (byte_offset + (copied + got) as u64) as libc::off_t,
                    )
                };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(err);
                }
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "CAS contiguous pread EOF",
                    ));
                }
                got += n as usize;
            }
            out_buf[copied..copied + want_exact].copy_from_slice(&self.bounce.0[..want_exact]);
            copied += want_exact;
        }
        Ok(())
    }
}

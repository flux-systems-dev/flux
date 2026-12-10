//! Ping-Pong redundant 4 KiB `SuperBlock` persisting consensus epoch, active segment metadata,
//! and hash-chain anchor atomically across power failures.

use flux_io::{DmaBufferPool, FileSlot, IoDriver, SECTOR_SIZE};
use std::io;
use xxhash_rust::xxh3::xxh3_128_with_seed;

/// ASCII `"SBFX"` (`0x5342_4658`).
pub const SUPERBLOCK_MAGIC: u32 = 0x5342_4658;
pub const SUPERBLOCK_FILE_BYTES: u64 = (SECTOR_SIZE as u64) * 2; // Ping-pong slots 0 and 1.

/// Durable per-shard root anchor updated via alternating 4 KiB FUA writes (`slot = sequence & 1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SuperBlockData {
    pub sequence: u64,
    pub cluster_id: u64,
    pub shard_id: u32,
    pub voted_for: u32,
    pub consensus_term: u64,
    pub active_segment_id: u32,
    pub _pad: u32,
    pub segment_epoch: u64,
    pub base_lsn: u64,
    pub anchor_prev_mac: u128,
    pub last_log_term: u64,
}

impl SuperBlockData {
    pub fn encode_into(&self, raw: &mut [u8; SECTOR_SIZE]) {
        raw.fill(0);
        raw[16..24].copy_from_slice(&self.sequence.to_le_bytes());
        raw[24..32].copy_from_slice(&self.cluster_id.to_le_bytes());
        raw[32..36].copy_from_slice(&self.shard_id.to_le_bytes());
        raw[36..40].copy_from_slice(&self.voted_for.to_le_bytes());
        raw[40..48].copy_from_slice(&self.consensus_term.to_le_bytes());
        raw[48..52].copy_from_slice(&self.active_segment_id.to_le_bytes());
        raw[52..56].copy_from_slice(&0u32.to_le_bytes());
        raw[56..64].copy_from_slice(&self.segment_epoch.to_le_bytes());
        raw[64..72].copy_from_slice(&self.base_lsn.to_le_bytes());
        raw[72..88].copy_from_slice(&self.anchor_prev_mac.to_le_bytes());
        raw[88..92].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
        raw[92..100].copy_from_slice(&self.last_log_term.to_le_bytes());

        let checksum = xxh3_128_with_seed(&raw[16..SECTOR_SIZE], self.cluster_id);
        raw[0..16].copy_from_slice(&checksum.to_le_bytes());
    }

    pub fn decode_from(
        raw: &[u8; SECTOR_SIZE],
        expected_cluster_id: u64,
        expected_shard_id: u32,
    ) -> Option<Self> {
        let magic = u32::from_le_bytes(raw[88..92].try_into().unwrap());
        if magic != SUPERBLOCK_MAGIC {
            return None;
        }
        let stored_sum = u128::from_le_bytes(raw[0..16].try_into().unwrap());
        let calc_sum = xxh3_128_with_seed(&raw[16..SECTOR_SIZE], expected_cluster_id);
        if stored_sum != calc_sum {
            return None;
        }
        let cluster_id = u64::from_le_bytes(raw[24..32].try_into().unwrap());
        let shard_id = u32::from_le_bytes(raw[32..36].try_into().unwrap());
        if cluster_id != expected_cluster_id || shard_id != expected_shard_id {
            return None;
        }
        let consensus_term = u64::from_le_bytes(raw[40..48].try_into().unwrap());
        let base_lsn = u64::from_le_bytes(raw[64..72].try_into().unwrap());
        let raw_llt = u64::from_le_bytes(raw[92..100].try_into().unwrap());
        let last_log_term = if raw_llt == 0 && base_lsn > 0 {
            consensus_term
        } else {
            raw_llt
        };
        Some(Self {
            sequence: u64::from_le_bytes(raw[16..24].try_into().unwrap()),
            cluster_id,
            shard_id,
            voted_for: u32::from_le_bytes(raw[36..40].try_into().unwrap()),
            consensus_term,
            active_segment_id: u32::from_le_bytes(raw[48..52].try_into().unwrap()),
            _pad: 0,
            segment_epoch: u64::from_le_bytes(raw[56..64].try_into().unwrap()),
            base_lsn,
            anchor_prev_mac: u128::from_le_bytes(raw[72..88].try_into().unwrap()),
            last_log_term,
        })
    }
}

/// Manages atomic ping-pong writes and crash recovery of `SuperBlockData`.
pub struct SuperBlockStore {
    file: FileSlot,
    dma_buf_idx: u16,
    current: SuperBlockData,
    pending_snapshot_end_lsn: Option<u64>,
    was_freshly_initialized: bool,
}

const SB_READ_TAG: u64 = 0x5342_0001_0000_0000;
const SB_WRITE_TAG: u64 = 0x5342_0002_0000_0000;

fn reap_tagged_sb_sector<D: IoDriver>(
    driver: &mut D,
    expected_ud: u64,
    err_msg: &'static str,
) -> io::Result<()> {
    let cqe = driver.flush_and_reap_tagged(expected_ud, err_msg)?;
    if cqe.result == (SECTOR_SIZE as i32) {
        Ok(())
    } else if cqe.result < 0 {
        Err(io::Error::from_raw_os_error(-cqe.result))
    } else {
        Err(io::Error::other(err_msg))
    }
}

impl SuperBlockStore {
    /// Alias for `open_or_init`: format a brand-new dual-slot `SuperBlock` or recover an existing one.
    #[inline]
    pub fn open_or_format<D: IoDriver>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        file: FileSlot,
        initial: SuperBlockData,
    ) -> io::Result<Self> {
        Self::open_or_init(driver, pool, file, initial)
    }

    /// Format or recover an existing ping-pong `SuperBlock` file.
    pub fn open_or_init<D: IoDriver>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        file: FileSlot,
        initial: SuperBlockData,
    ) -> io::Result<Self> {
        let dma_buf_idx = pool
            .acquire()
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "no DMA page for SuperBlock"))?;

        let read0_ud = SB_READ_TAG;
        driver
            .submit_read_sector(file, 0, dma_buf_idx, pool, read0_ud)
            .inspect_err(|_| pool.release(dma_buf_idx))?;
        if let Err(err) = reap_tagged_sb_sector(driver, read0_ud, "SuperBlock slot 0 read failed") {
            pool.release(dma_buf_idx);
            return Err(err);
        }
        let raw0_all_zero = pool.page(dma_buf_idx).bytes.iter().all(|&b| b == 0);
        let slot0 = SuperBlockData::decode_from(
            &pool.page(dma_buf_idx).bytes,
            initial.cluster_id,
            initial.shard_id,
        );
        let snap_end0 = u64::from_le_bytes(pool.page(dma_buf_idx).bytes[100..108].try_into().unwrap());

        let read1_ud = SB_READ_TAG | 1;
        driver
            .submit_read_sector(file, SECTOR_SIZE as u64, dma_buf_idx, pool, read1_ud)
            .inspect_err(|_| pool.release(dma_buf_idx))?;
        if let Err(err) = reap_tagged_sb_sector(driver, read1_ud, "SuperBlock slot 1 read failed") {
            pool.release(dma_buf_idx);
            return Err(err);
        }
        let raw1_all_zero = pool.page(dma_buf_idx).bytes.iter().all(|&b| b == 0);
        let slot1 = SuperBlockData::decode_from(
            &pool.page(dma_buf_idx).bytes,
            initial.cluster_id,
            initial.shard_id,
        );
        let snap_end1 = u64::from_le_bytes(pool.page(dma_buf_idx).bytes[100..108].try_into().unwrap());

        let (recovered, recovered_snap_end) = match (slot0, slot1) {
            (Some(a), Some(b)) => {
                if b.sequence > a.sequence {
                    (Some(b), (snap_end1 > 0).then_some(snap_end1))
                } else {
                    (Some(a), (snap_end0 > 0).then_some(snap_end0))
                }
            }
            (Some(a), None) => (Some(a), (snap_end0 > 0).then_some(snap_end0)),
            (None, Some(b)) => (Some(b), (snap_end1 > 0).then_some(snap_end1)),
            (None, None) => {
                // Once initial dual-slot formatting completes, NEITHER slot is ever all-zero again.
                // If at least one slot is still untouched all-zeros (`raw0_all_zero || raw1_all_zero`),
                // either this is a brand-new file or power was lost mid-write on Slot 0 during first boot;
                // only reject when BOTH slots contain non-zero corrupt bytes!
                if !raw0_all_zero && !raw1_all_zero {
                    pool.release(dma_buf_idx);
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "both superblock slots corrupt",
                    ));
                }
                (None, None)
            }
        };

        let mut store = Self {
            file,
            dma_buf_idx,
            current: recovered.unwrap_or(initial),
            pending_snapshot_end_lsn: recovered_snap_end,
            was_freshly_initialized: recovered.is_none(),
        };

        if recovered.is_none() {
            // Format BOTH ping-pong slots cleanly and sync file data on initial creation so a
            // torn write on either slot never bricks first boot.
            let init0 = store.current;
            if let Err(e) = store.write_slot_sync(driver, pool, 0, &init0) {
                pool.release(dma_buf_idx);
                return Err(e);
            }
            let mut init1 = init0;
            init1.sequence = init0.sequence.wrapping_add(1);
            if let Err(e) = store.write_slot_sync(driver, pool, 1, &init1) {
                pool.release(dma_buf_idx);
                return Err(e);
            }
            if let Err(e) = driver.sync_file_data(file) {
                pool.release(dma_buf_idx);
                return Err(e);
            }
            store.current = init1;
        }

        Ok(store)
    }

    #[inline]
    pub fn data(&self) -> &SuperBlockData {
        &self.current
    }

    #[inline]
    pub fn pending_snapshot_end_lsn(&self) -> Option<u64> {
        self.pending_snapshot_end_lsn
    }

    #[inline]
    pub fn set_pending_snapshot_end_lsn(&mut self, end_lsn: Option<u64>) {
        self.pending_snapshot_end_lsn = end_lsn.filter(|&v| v > 0);
    }

    #[inline]
    pub fn was_freshly_initialized(&self) -> bool {
        self.was_freshly_initialized
    }

    /// Persist a new `SuperBlockData` into the alternating ping-pong slot (`(seq + 1) & 1`).
    pub fn commit_update<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        mut next: SuperBlockData,
    ) -> io::Result<()> {
        next.sequence = self.current.sequence.wrapping_add(1);
        let slot = next.sequence & 1;
        self.write_slot_sync(driver, pool, slot, &next)?;
        self.current = next;
        Ok(())
    }

    fn write_slot_sync<D: IoDriver>(
        &self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        slot: u64,
        data: &SuperBlockData,
    ) -> io::Result<()> {
        let raw = &mut pool.page_mut(self.dma_buf_idx).bytes;
        data.encode_into(raw);
        if let Some(end_lsn) = self.pending_snapshot_end_lsn {
            raw[100..108].copy_from_slice(&end_lsn.to_le_bytes());
            let checksum = xxh3_128_with_seed(&raw[16..SECTOR_SIZE], data.cluster_id);
            raw[0..16].copy_from_slice(&checksum.to_le_bytes());
        }
        let expected_ud = SB_WRITE_TAG | (slot & 1);
        driver.submit_write_sector_fua(
            self.file,
            slot * (SECTOR_SIZE as u64),
            self.dma_buf_idx,
            pool,
            expected_ud,
        )?;
        reap_tagged_sb_sector(driver, expected_ud, "SuperBlock FUA write failed")
    }
}

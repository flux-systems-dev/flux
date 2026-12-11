//! 32-Slot Pipelined Self-Clocking `SegmentedWal` and deterministic hash-chain crash recovery.
//!
//! Unlike naive double-buffering (which suffers head-of-line blocking on batch `k + 1` whenever
//! batch `k` hits a 50ms local SSD GC stall), this WAL maintains a 32-slot pre-registered 4 KiB
//! DMA ring (`WAL_PIPELINE_SLOTS = 32`), allowing up to 31 concurrent NVMe FUA writes in flight
//! so the Leader keeps sealing and replicating sectors to healthy peers with zero p99 stalls!

use crate::sector::{
    compute_segment_genesis_mac, decode_and_verify_chained_sector, decode_and_verify_sector_self,
    pack_record_into_sector_body, seal_raw_sector_in_place, RecordFrameHeader, SectorRecordIter,
    encode_durable_gap, first_unconfirmed_lsn, SectorVerifyError, WalSectorHeader,
    FLUX_WAL_MAGIC, SECTOR_FLAG_SEGMENT_SEAL, SECTOR_FLAG_SEGMENT_START,
};
use crate::superblock::SuperBlockStore;
use flux_io::{DmaBufferPool, DmaPage4K, FileSlot, IoCompletion, IoDriver, SECTOR_SIZE};
use std::io;

pub const WAL_COMPLETION_TAG_MASK: u64 = 0xFFFF_0000_0000_0000;
pub const WAL_WRITE_USER_DATA_TAG: u64 = 0x4657_0000_0000_0000; // "FW"
pub const WAL_PIPELINE_SLOTS: usize = 32;
const WAL_SLOT_SHIFT: u32 = 43;
const WAL_SLOT_MASK: u64 = (WAL_PIPELINE_SLOTS as u64) - 1; // 5 bits (bits 43..48)
pub const WAL_LSN_LOW_MASK: u64 = (1u64 << WAL_SLOT_SHIFT) - 1; // 43-bit LSN generation tag

#[inline]
pub const fn encode_wal_write_user_data(slot_idx: usize, lsn: u64) -> u64 {
    WAL_WRITE_USER_DATA_TAG
        | (((slot_idx as u64) & WAL_SLOT_MASK) << WAL_SLOT_SHIFT)
        | (lsn & WAL_LSN_LOW_MASK)
}

#[inline]
pub const fn decode_wal_write_user_data(user_data: u64) -> (usize, u64) {
    let slot_idx = (((user_data >> WAL_SLOT_SHIFT) & WAL_SLOT_MASK) as usize) & (WAL_PIPELINE_SLOTS - 1);
    let lsn_low = user_data & WAL_LSN_LOW_MASK;
    (slot_idx, lsn_low)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalAppendError {
    /// Current 4 KiB staging buffer is full; seal/flush before appending.
    StagingSectorFull,
    /// Active WAL segment reached capacity; rotate/recycle segment.
    SegmentFull,
}

/// Diagnostic outcome from scanning and verifying a WAL segment after a crash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecoveryReport {
    pub valid_sectors_replayed: u64,
    pub records_replayed: u64,
    pub next_lsn: u64,
    pub tail_mac: u128,
    pub tail_stop_reason: Option<SectorVerifyError>,
    pub mid_log_corruption_hole: Option<MidLogCorruptionHole>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MidLogCorruptionHole {
    pub hole_sector_idx: u64,
    pub hole_expected_lsn: u64,
    pub higher_valid_lsn_found: u64,
}

#[derive(Clone, Copy)]
pub struct WalActiveSegmentAnchor {
    segment_file: FileSlot,
    segment_id: u32,
    segment_epoch: u64,
    base_lsn: u64,
    next_sector_idx: u64,
    next_lsn: u64,
    chain_prev_mac: u128,
    last_log_term: u64,
    local_durable_lsn: Option<u64>,
    next_frame_seq: u64,
}

#[derive(Clone, Copy)]
struct PipelineSlotState {
    dma_buf_idx: u16,
    in_flight: bool,
    completed_out_of_order: bool,
    failed_errno: i32,
    lsn: u64,
}

/// 32-slot pipelined WAL engine owned by a single shard core (`0` runtime heap allocations).
pub struct SegmentedWal {
    cluster_id: u64,
    shard_id: u32,
    consensus_term: u64,
    last_log_term: u64,
    segment_files: [FileSlot; 2],
    segment_file: FileSlot,
    segment_id: u32,
    segment_epoch: u64,
    base_lsn: u64,
    max_sectors_per_segment: u64,
    pending_shadow_sb: Option<(u32, u64, u64, u128, u64)>,

    ring: [PipelineSlotState; WAL_PIPELINE_SLOTS],
    /// Slot currently accumulating incoming workflow frames (`0..32`).
    staging_slot: usize,
    /// Oldest un-reaped slot index (`0..32`) for contiguous `local_durable_lsn` retirement.
    retire_head_slot: usize,
    /// Most recently sealed & submitted slot index (`0..32`) for zero-copy replication access.
    last_submitted_slot: usize,
    in_flight_count: usize,
    chain_broken: bool,

    recovery_buf_idx: u16,

    next_sector_idx: u64,
    next_lsn: u64,
    chain_prev_mac: u128,
    local_durable_lsn: Option<u64>,

    staging_valid_bytes: u16,
    staging_record_count: u16,
    next_frame_seq: u64,
}

impl SegmentedWal {
    pub fn open_and_recover<D, F>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &SuperBlockStore,
        segment_file: FileSlot,
        segment_size_bytes: u64,
        on_record: F,
    ) -> io::Result<(Self, WalRecoveryReport)>
    where
        D: IoDriver,
        F: FnMut(u64, RecordFrameHeader, &[u8]),
    {
        Self::open_and_recover_dual(
            driver,
            pool,
            sb,
            [segment_file, segment_file],
            segment_size_bytes,
            on_record,
        )
    }

    pub fn open_and_recover_dual<D, F>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &SuperBlockStore,
        segment_files: [FileSlot; 2],
        segment_size_bytes: u64,
        mut on_record: F,
    ) -> io::Result<(Self, WalRecoveryReport)>
    where
        D: IoDriver,
        F: FnMut(u64, RecordFrameHeader, &[u8]),
    {
        Self::open_and_recover_dual_io(
            driver,
            pool,
            sb,
            segment_files,
            segment_size_bytes,
            |_drv, _pl, lsn, hdr, payload| on_record(lsn, hdr, payload),
        )
    }

    pub fn open_and_recover_dual_io<D, F>(
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &SuperBlockStore,
        segment_files: [FileSlot; 2],
        segment_size_bytes: u64,
        mut on_record: F,
    ) -> io::Result<(Self, WalRecoveryReport)>
    where
        D: IoDriver,
        F: FnMut(&mut D, &mut DmaBufferPool, u64, RecordFrameHeader, &[u8]),
    {
        if segment_size_bytes == 0 || !segment_size_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "WAL segment_size_bytes must be a positive multiple of 4096",
            ));
        }
        let max_sectors = segment_size_bytes / (SECTOR_SIZE as u64);

        let mut ring = [PipelineSlotState {
            dma_buf_idx: 0,
            in_flight: false,
            completed_out_of_order: false,
            failed_errno: 0,
            lsn: 0,
        }; WAL_PIPELINE_SLOTS];

        for slot in &mut ring {
            let idx = pool.acquire().ok_or_else(|| {
                io::Error::new(io::ErrorKind::OutOfMemory, "insufficient DMA pages for 32-slot WAL ring")
            })?;
            pool.page_mut(idx).bytes.fill(0);
            slot.dma_buf_idx = idx;
        }

        let recovery_buf_idx = pool
            .acquire()
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "no recovery DMA buf"))?;

        let sb_data = *sb.data();
        let segment_file = segment_files[(sb_data.active_segment_id & 1) as usize];
        let mut expected_lsn = sb_data.base_lsn;
        let mut expected_prev_mac = sb_data.anchor_prev_mac;
        let mut last_log_term = if sb_data.base_lsn == 0 {
            0
        } else {
            sb_data.last_log_term
        };
        let mut valid_sectors = 0u64;
        let mut records_replayed = 0u64;
        let mut max_frame_seq = 0u64;
        let mut tail_stop_reason = None;
        let mut mid_log_corruption_hole = None;

        const WAL_RECOVERY_READ_TAG: u64 = 0x4652_0001_0000_0000;
        const WAL_RECOVERY_CHUNK_SECTORS: u64 = 64; // 256 KiB aligned sequential read chunk
        let chunk_sectors_cap = WAL_RECOVERY_CHUNK_SECTORS.min(max_sectors).max(1) as usize;
        let mut chunk_pages = vec![DmaPage4K::default(); chunk_sectors_cap];

        let mut batch_start: u64 = 0;
        'recovery: while batch_start < max_sectors {
            let batch_sectors = WAL_RECOVERY_CHUNK_SECTORS.min(max_sectors - batch_start);
            let batch_bytes = (batch_sectors as usize) * SECTOR_SIZE;
            // SAFETY: `DmaPage4K` is `#[repr(C, align(4096))]` wrapping `[u8; SECTOR_SIZE]` with
            // `size_of::<DmaPage4K>() == SECTOR_SIZE`, and `batch_bytes <= chunk_pages.len() * SECTOR_SIZE`.
            let chunk_bytes_slice = unsafe {
                std::slice::from_raw_parts_mut(chunk_pages.as_mut_ptr().cast::<u8>(), batch_bytes)
            };
            let batch_ok = driver
                .read_contiguous_blob(
                    segment_file,
                    batch_start * (SECTOR_SIZE as u64),
                    chunk_bytes_slice,
                    recovery_buf_idx,
                    pool,
                )
                .is_ok();

            for i in 0..(batch_sectors as usize) {
                let sector_idx = batch_start + (i as u64);
                let raw_copy: [u8; SECTOR_SIZE] = if batch_ok {
                    chunk_pages[i].bytes
                } else {
                    let expected_ud = WAL_RECOVERY_READ_TAG | (sector_idx & 0xFFFF_FFFF);
                    driver.submit_read_sector(
                        segment_file,
                        sector_idx * (SECTOR_SIZE as u64),
                        recovery_buf_idx,
                        pool,
                        expected_ud,
                    )?;
                    let cqe = driver
                        .flush_and_reap_tagged(expected_ud, "WAL recovery sector read failed")?;
                    if cqe.result != (SECTOR_SIZE as i32) {
                        return Err(io::Error::other("WAL recovery sector read failed"));
                    }
                    pool.page(recovery_buf_idx).bytes
                };

                match decode_and_verify_chained_sector(
                    &raw_copy,
                    sb_data.cluster_id,
                    sb_data.shard_id,
                    expected_lsn,
                    expected_prev_mac,
                ) {
                    Ok(hdr) => {
                        let iter = SectorRecordIter::new(&raw_copy, &hdr).map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidData, "corrupt WAL frame bounds")
                        })?;
                        for item in iter {
                            let (frame_hdr, payload) = item.map_err(|_| {
                                io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "corrupt WAL record frame",
                                )
                            })?;
                            if (frame_hdr.flags & (1 << 2)) == 0 {
                                max_frame_seq =
                                    max_frame_seq.max(frame_hdr.sequence.saturating_add(1));
                            }
                            records_replayed += 1;
                            on_record(driver, pool, hdr.lsn, frame_hdr, payload);
                        }
                        expected_prev_mac = hdr.checksum_xxh3;
                        last_log_term = hdr.consensus_term;
                        expected_lsn += 1;
                        valid_sectors += 1;
                    }
                    Err(stop_err) => {
                        tail_stop_reason = Some(stop_err);
                        let lookahead_start = sector_idx + 1;
                        let lookahead_end = (sector_idx + 64).min(max_sectors);
                        if lookahead_start < lookahead_end {
                            let batch_end = batch_start + batch_sectors;
                            let in_chunk_end = if batch_ok {
                                lookahead_end.min(batch_end)
                            } else {
                                lookahead_start
                            };
                            for probe_idx in lookahead_start..in_chunk_end {
                                let probe_raw =
                                    &chunk_pages[(probe_idx - batch_start) as usize].bytes;
                                if let Some(hole) = Self::check_lookahead_probe_sector(
                                    probe_raw,
                                    sb_data.cluster_id,
                                    sb_data.shard_id,
                                    sb_data.base_lsn,
                                    sector_idx,
                                    expected_lsn,
                                    last_log_term,
                                    probe_idx,
                                ) {
                                    mid_log_corruption_hole = Some(hole);
                                    break;
                                }
                            }
                            if mid_log_corruption_hole.is_none() && in_chunk_end < lookahead_end {
                                let rem_sectors = (lookahead_end - in_chunk_end) as usize;
                                let rem_bytes = rem_sectors * SECTOR_SIZE;
                                // SAFETY: `rem_sectors <= 63 <= chunk_pages.len()` and `DmaPage4K`
                                // is 4096-byte aligned with exact size `SECTOR_SIZE`.
                                let probe_slice = unsafe {
                                    std::slice::from_raw_parts_mut(
                                        chunk_pages.as_mut_ptr().cast::<u8>(),
                                        rem_bytes,
                                    )
                                };
                                if driver
                                    .read_contiguous_blob(
                                        segment_file,
                                        in_chunk_end * (SECTOR_SIZE as u64),
                                        probe_slice,
                                        recovery_buf_idx,
                                        pool,
                                    )
                                    .is_ok()
                                {
                                    for (j, page) in
                                        chunk_pages.iter().enumerate().take(rem_sectors)
                                    {
                                        let probe_idx = in_chunk_end + (j as u64);
                                        if let Some(hole) = Self::check_lookahead_probe_sector(
                                            &page.bytes,
                                            sb_data.cluster_id,
                                            sb_data.shard_id,
                                            sb_data.base_lsn,
                                            sector_idx,
                                            expected_lsn,
                                            last_log_term,
                                            probe_idx,
                                        ) {
                                            mid_log_corruption_hole = Some(hole);
                                            break;
                                        }
                                    }
                                } else {
                                    for probe_idx in in_chunk_end..lookahead_end {
                                        let probe_ud =
                                            WAL_RECOVERY_READ_TAG | (probe_idx & 0xFFFF_FFFF);
                                        driver.submit_read_sector(
                                            segment_file,
                                            probe_idx * (SECTOR_SIZE as u64),
                                            recovery_buf_idx,
                                            pool,
                                            probe_ud,
                                        )?;
                                        let Ok(cqe) = driver.flush_and_reap_tagged(
                                            probe_ud,
                                            "WAL recovery probe read failed",
                                        ) else {
                                            break;
                                        };
                                        if cqe.result != (SECTOR_SIZE as i32) {
                                            break;
                                        }
                                        let probe_raw = &pool.page(recovery_buf_idx).bytes;
                                        if let Some(hole) = Self::check_lookahead_probe_sector(
                                            probe_raw,
                                            sb_data.cluster_id,
                                            sb_data.shard_id,
                                            sb_data.base_lsn,
                                            sector_idx,
                                            expected_lsn,
                                            last_log_term,
                                            probe_idx,
                                        ) {
                                            mid_log_corruption_hole = Some(hole);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        break 'recovery;
                    }
                }
            }
            batch_start += batch_sectors;
        }

        let local_durable_lsn = if valid_sectors > 0 {
            Some(expected_lsn - 1)
        } else {
            sb_data.base_lsn.checked_sub(1)
        };

        let wal = Self {
            cluster_id: sb_data.cluster_id,
            shard_id: sb_data.shard_id,
            consensus_term: sb_data.consensus_term.max(last_log_term),
            last_log_term,
            segment_files,
            segment_file,
            segment_id: sb_data.active_segment_id,
            segment_epoch: sb_data.segment_epoch,
            base_lsn: sb_data.base_lsn,
            max_sectors_per_segment: max_sectors,
            pending_shadow_sb: None,
            ring,
            staging_slot: 0,
            retire_head_slot: 0,
            last_submitted_slot: 0,
            in_flight_count: 0,
            chain_broken: false,
            recovery_buf_idx,
            next_sector_idx: valid_sectors,
            next_lsn: expected_lsn,
            chain_prev_mac: expected_prev_mac,
            local_durable_lsn,
            staging_valid_bytes: 0,
            staging_record_count: 0,
            next_frame_seq: max_frame_seq,
        };

        let report = WalRecoveryReport {
            valid_sectors_replayed: valid_sectors,
            records_replayed,
            next_lsn: expected_lsn,
            tail_mac: expected_prev_mac,
            tail_stop_reason,
            mid_log_corruption_hole,
        };

        Ok((wal, report))
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn check_lookahead_probe_sector(
        probe_raw: &[u8; SECTOR_SIZE],
        cluster_id: u64,
        shard_id: u32,
        base_lsn: u64,
        hole_sector_idx: u64,
        expected_lsn: u64,
        last_log_term: u64,
        probe_idx: u64,
    ) -> Option<MidLogCorruptionHole> {
        let probe_hdr = decode_and_verify_sector_self(probe_raw, cluster_id, shard_id).ok()?;
        if probe_hdr.lsn == base_lsn.saturating_add(probe_idx)
            && probe_hdr.consensus_term >= last_log_term
        {
            // An intact sector after the damaged one is normal when sectors
            // were still in the write pipeline at the crash or write failure.
            // It is damage to acknowledged data only if a later sector attests
            // that the damaged one had been durable (or says nothing at all).
            let attests_hole_was_durable = first_unconfirmed_lsn(probe_hdr.lsn, probe_hdr.flags)
                .is_none_or(|first| first > expected_lsn);
            if attests_hole_was_durable {
                return Some(MidLogCorruptionHole {
                    hole_sector_idx,
                    hole_expected_lsn: expected_lsn,
                    higher_valid_lsn_found: probe_hdr.lsn,
                });
            }
        }
        None
    }

    #[inline]
    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    #[inline]
    pub fn next_sector_idx(&self) -> u64 {
        self.next_sector_idx
    }

    #[inline]
    pub fn clear_durable_lsn_for_incomplete_snapshot(&mut self) {
        self.local_durable_lsn = None;
    }

    #[inline]
    pub fn max_sectors_per_segment(&self) -> u64 {
        self.max_sectors_per_segment
    }

    #[inline]
    pub fn active_segment_id(&self) -> u32 {
        self.segment_id
    }

    #[inline]
    pub fn segment_epoch(&self) -> u64 {
        self.segment_epoch
    }

    #[inline]
    pub fn base_lsn(&self) -> u64 {
        self.base_lsn
    }

    #[inline]
    pub fn last_log_term(&self) -> u64 {
        self.last_log_term
    }

    #[inline]
    pub fn local_durable_lsn(&self) -> Option<u64> {
        self.local_durable_lsn
    }

    /// True once a sector write has failed: the log accepts no more sectors until restart.
    #[inline]
    pub fn is_write_failed(&self) -> bool {
        self.chain_broken
    }

    #[inline]
    pub fn has_staged_records(&self) -> bool {
        self.staging_record_count > 0
    }

    #[inline]
    pub fn is_flush_in_flight(&self) -> bool {
        self.in_flight_count > 0
    }

    #[inline]
    pub fn in_flight_count(&self) -> usize {
        self.in_flight_count
    }

    #[inline]
    pub fn can_pipeline_submit(&self) -> bool {
        // Reserve 1 slot for `staging_slot` while up to `WAL_PIPELINE_SLOTS - 1` (31) flushes are in flight!
        self.in_flight_count < (WAL_PIPELINE_SLOTS - 1)
    }

    #[inline]
    pub fn consensus_term(&self) -> u64 {
        self.consensus_term
    }

    #[inline]
    pub fn set_consensus_term(&mut self, term: u64) {
        assert!(term >= self.consensus_term, "consensus term cannot regress");
        self.consensus_term = term;
    }

    #[inline]
    pub fn chain_prev_mac(&self) -> u128 {
        self.chain_prev_mac
    }

    #[inline]
    pub fn append_record(
        &mut self,
        pool: &mut DmaBufferPool,
        record_kind: u16,
        flags: u16,
        payload: &[u8],
    ) -> Result<u64, WalAppendError> {
        self.append_record_at_time(pool, record_kind, flags, 0, payload)
    }

    #[inline]
    pub fn append_record_at_time(
        &mut self,
        pool: &mut DmaBufferPool,
        record_kind: u16,
        flags: u16,
        custom_seq_or_ts: u64,
        payload: &[u8],
    ) -> Result<u64, WalAppendError> {
        if self.next_sector_idx >= self.max_sectors_per_segment {
            return Err(WalAppendError::SegmentFull);
        }

        let use_custom = (flags & (1 << 2)) != 0;
        let seq = if use_custom {
            custom_seq_or_ts
        } else {
            self.next_frame_seq
        };
        let frame = RecordFrameHeader {
            record_kind,
            flags,
            payload_len: payload.len() as u32,
            sequence: seq,
        };

        let staging_buf_idx = self.ring[self.staging_slot].dma_buf_idx;
        let raw = &mut pool.page_mut(staging_buf_idx).bytes;
        let Some(new_valid_bytes) =
            pack_record_into_sector_body(raw, self.staging_valid_bytes, frame, payload)
        else {
            return Err(WalAppendError::StagingSectorFull);
        };

        self.staging_valid_bytes = new_valid_bytes;
        self.staging_record_count += 1;
        if !use_custom {
            self.next_frame_seq = seq.wrapping_add(1);
        }
        Ok(self.next_lsn)
    }

    /// Seal `staging_slot` and pipeline its 4 KiB `RWF_DSYNC` write immediately whenever
    /// `in_flight_count < 31` — never blocking behind a stalled earlier local NVMe write!
    #[inline]
    pub fn maybe_seal_and_submit<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
    ) -> io::Result<Option<u64>> {
        if !self.can_pipeline_submit() || self.staging_record_count == 0 {
            return Ok(None);
        }
        if self.next_sector_idx >= self.max_sectors_per_segment {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "WAL segment exhausted",
            ));
        }
        // After a failed sector write nothing later can ever become durable in this segment, so
        // sealing more sectors would only put intact data behind a hole. Stop here: recovery
        // then finds an unacknowledged tail, not damage in the middle of the log.
        if self.chain_broken {
            return Err(io::Error::other(
                "WAL halted after a failed sector write; restart the node to recover",
            ));
        }

        let slot_idx = self.staging_slot;
        debug_assert!(!self.ring[slot_idx].in_flight && !self.ring[slot_idx].completed_out_of_order);

        let lsn = self.next_lsn;
        let sector_idx = self.next_sector_idx;
        let mut flags = 0u32;
        if sector_idx == 0 {
            flags |= SECTOR_FLAG_SEGMENT_START;
        }
        if sector_idx + 1 == self.max_sectors_per_segment {
            flags |= SECTOR_FLAG_SEGMENT_SEAL;
        }
        let first_unconfirmed = self.local_durable_lsn.map_or(self.base_lsn, |d| d + 1);
        flags |= encode_durable_gap(lsn.saturating_sub(first_unconfirmed));

        let hdr = WalSectorHeader {
            checksum_xxh3: 0,
            prev_sector_mac: self.chain_prev_mac,
            lsn,
            consensus_term: self.consensus_term,
            shard_id: self.shard_id,
            valid_bytes: self.staging_valid_bytes,
            record_count: self.staging_record_count,
            flags,
            magic: 0,
        };

        let buf_idx = self.ring[slot_idx].dma_buf_idx;
        let new_mac =
            seal_raw_sector_in_place(&mut pool.page_mut(buf_idx).bytes, hdr, self.cluster_id);

        // Submit to the underlying I/O driver BEFORE mutating WAL cursors/ring state (`codex 08` /
        // `claude 5.4`), so a transient `WouldBlock` / submission failure leaves staged records and
        // chain state 100% intact for retry!
        let user_data = encode_wal_write_user_data(slot_idx, lsn);
        driver.submit_write_sector_fua(
            self.segment_file,
            sector_idx * (SECTOR_SIZE as u64),
            buf_idx,
            pool,
            user_data,
        )?;

        self.ring[slot_idx].in_flight = true;
        self.ring[slot_idx].completed_out_of_order = false;
        self.ring[slot_idx].failed_errno = 0;
        self.ring[slot_idx].lsn = lsn;

        self.last_submitted_slot = slot_idx;
        self.staging_slot = (slot_idx + 1) & (WAL_PIPELINE_SLOTS - 1);
        self.in_flight_count += 1;

        self.staging_valid_bytes = 0;
        self.staging_record_count = 0;

        self.chain_prev_mac = new_mac;
        self.last_log_term = self.consensus_term;
        self.next_lsn = lsn + 1;
        self.next_sector_idx = sector_idx + 1;

        Ok(Some(lsn))
    }

    /// Access the immutable 4 KiB bytes of the most recently sealed & submitted sector for peer replication.
    #[inline]
    pub fn flushing_sector_bytes<'a>(&self, pool: &'a DmaBufferPool) -> &'a [u8; SECTOR_SIZE] {
        let buf_idx = self.ring[self.last_submitted_slot].dma_buf_idx;
        &pool.page(buf_idx).bytes
    }

    /// Retire completed NVMe writes in strict contiguous LSN order (even if NVMe completes out-of-order!)
    /// and self-clock any waiting staged batch if the pipeline was previously full.
    #[inline]
    pub fn on_completion<D: IoDriver>(
        &mut self,
        cqe: IoCompletion,
        driver: &mut D,
        pool: &mut DmaBufferPool,
    ) -> io::Result<Option<u64>> {
        if (cqe.user_data & WAL_COMPLETION_TAG_MASK) != WAL_WRITE_USER_DATA_TAG {
            return Ok(None);
        }
        let (slot_idx, cqe_lsn_low) = decode_wal_write_user_data(cqe.user_data);
        if !self.ring[slot_idx].in_flight
            || (self.ring[slot_idx].lsn & WAL_LSN_LOW_MASK) != cqe_lsn_low
        {
            // Ignore late/stale CQE from an aborted shadow rollover or truncated tail (`codex 62`).
            return Ok(None);
        }

        let cqe_failed_errno = if cqe.result == (SECTOR_SIZE as i32) {
            0
        } else if cqe.result < 0 {
            -cqe.result
        } else {
            -1
        };

        self.ring[slot_idx].completed_out_of_order = true;
        self.ring[slot_idx].failed_errno = cqe_failed_errno;

        // Advance `retire_head_slot` contiguously as far as completed slots permit (including
        // draining out-of-order completed slots cleanly if an earlier slot failed with `-EIO`!).
        let mut newly_retired_lsn = None;
        while self.in_flight_count > 0 && self.ring[self.retire_head_slot].completed_out_of_order {
            let head = &mut self.ring[self.retire_head_slot];
            let lsn = head.lsn;
            let slot_err = head.failed_errno;
            head.in_flight = false;
            head.completed_out_of_order = false;
            head.failed_errno = 0;
            self.retire_head_slot = (self.retire_head_slot + 1) & (WAL_PIPELINE_SLOTS - 1);
            self.in_flight_count -= 1;
            if slot_err != 0 {
                self.chain_broken = true;
            } else if !self.chain_broken {
                self.local_durable_lsn = Some(lsn);
                newly_retired_lsn = Some(lsn);
            }
        }

        if cqe_failed_errno > 0 {
            return Err(io::Error::from_raw_os_error(cqe_failed_errno));
        } else if cqe_failed_errno < 0 {
            return Err(io::Error::other("short WAL sector write"));
        }

        if !self.chain_broken {
            let _ = self.maybe_seal_and_submit(driver, pool)?;
        }
        Ok(newly_retired_lsn)
    }

    #[inline]
    pub fn capture_active_state(&self) -> WalActiveSegmentAnchor {
        WalActiveSegmentAnchor {
            segment_file: self.segment_file,
            segment_id: self.segment_id,
            segment_epoch: self.segment_epoch,
            base_lsn: self.base_lsn,
            next_sector_idx: self.next_sector_idx,
            next_lsn: self.next_lsn,
            chain_prev_mac: self.chain_prev_mac,
            last_log_term: self.last_log_term,
            local_durable_lsn: self.local_durable_lsn,
            next_frame_seq: self.next_frame_seq,
        }
    }

    /// Roll back an aborted shadow-segment checkpoint (`write_rollover_checkpoint` or
    /// `publish_shadow_superblock` failure), draining any in-flight shadow I/Os and restoring
    /// the exact previous active segment state without touching the published `SuperBlock`.
    pub fn abort_shadow_segment<D: IoDriver>(
        &mut self,
        driver: &mut D,
        saved: WalActiveSegmentAnchor,
    ) {
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 16];
        let mut deferred = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 64];
        let mut deferred_len = 0usize;
        let mut guard = 0u32;
        while self.in_flight_count > 0 && guard < 1024 {
            guard += 1;
            let Ok(n) = driver.flush_and_reap(1, &mut cqes) else {
                break;
            };
            if n == 0 {
                break;
            }
            for cqe in &cqes[..n] {
                if (cqe.user_data & WAL_COMPLETION_TAG_MASK) == WAL_WRITE_USER_DATA_TAG {
                    let (slot_idx, cqe_lsn_low) = decode_wal_write_user_data(cqe.user_data);
                    if self.ring[slot_idx].in_flight
                        && (self.ring[slot_idx].lsn & WAL_LSN_LOW_MASK) == cqe_lsn_low
                    {
                        self.ring[slot_idx].in_flight = false;
                        self.ring[slot_idx].completed_out_of_order = false;
                        self.ring[slot_idx].failed_errno = 0;
                        self.in_flight_count = self.in_flight_count.saturating_sub(1);
                    }
                } else if deferred_len < deferred.len() {
                    deferred[deferred_len] = *cqe;
                    deferred_len += 1;
                }
            }
        }
        for item in &deferred[..deferred_len] {
            driver.stash_completion(*item);
        }
        for slot in &mut self.ring {
            slot.in_flight = false;
            slot.completed_out_of_order = false;
            slot.failed_errno = 0;
        }
        self.staging_slot = 0;
        self.retire_head_slot = 0;
        self.last_submitted_slot = 0;
        self.in_flight_count = 0;
        self.chain_broken = false;
        self.staging_valid_bytes = 0;
        self.staging_record_count = 0;
        self.pending_shadow_sb = None;
        self.segment_file = saved.segment_file;
        self.segment_id = saved.segment_id;
        self.segment_epoch = saved.segment_epoch;
        self.base_lsn = saved.base_lsn;
        self.next_sector_idx = saved.next_sector_idx;
        self.next_lsn = saved.next_lsn;
        self.chain_prev_mac = saved.chain_prev_mac;
        self.last_log_term = saved.last_log_term;
        self.local_durable_lsn = saved.local_durable_lsn;
        self.next_frame_seq = saved.next_frame_seq;
    }

    /// Begin writing a replacement checkpoint into the inactive alternating segment file
    /// (`segment_files[(new_segment_id & 1)]`) WITHOUT publishing a new `SuperBlock` yet!
    /// Any `SIGKILL` or power loss before `publish_shadow_superblock` leaves the previous
    /// segment file and previous `SuperBlock` 100% intact and recoverable!
    pub fn begin_shadow_segment(&mut self, new_segment_id: u32) -> (u64, u64, u128) {
        assert!(
            self.in_flight_count == 0 && self.staging_record_count == 0,
            "cannot begin shadow segment with pending/in-flight writes"
        );
        let new_epoch = self.segment_epoch + 1;
        let new_base_lsn = self.next_lsn;
        let anchor_llt = self.last_log_term;
        let new_genesis_mac =
            compute_segment_genesis_mac(self.cluster_id, self.shard_id, new_segment_id, new_epoch);

        self.segment_file = self.segment_files[(new_segment_id & 1) as usize];
        self.segment_id = new_segment_id;
        self.segment_epoch = new_epoch;
        self.base_lsn = new_base_lsn;
        self.next_sector_idx = 0;
        self.chain_prev_mac = new_genesis_mac;
        self.chain_broken = false;
        self.pending_shadow_sb = Some((
            new_segment_id,
            new_epoch,
            new_base_lsn,
            new_genesis_mac,
            anchor_llt,
        ));
        (new_epoch, new_base_lsn, new_genesis_mac)
    }

    /// Atomically publish the new `SuperBlock` ONLY AFTER 100% of the replacement checkpoint
    /// sectors in the alternating segment file have completed durable FUA/RWF_DSYNC!
    pub fn publish_shadow_superblock<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &mut SuperBlockStore,
    ) -> io::Result<()> {
        assert!(
            self.in_flight_count == 0 && self.staging_record_count == 0,
            "cannot publish shadow superblock while checkpoint writes are in flight"
        );
        let Some((new_seg_id, new_epoch, new_base_lsn, new_genesis_mac, anchor_llt)) =
            self.pending_shadow_sb.take()
        else {
            return Ok(());
        };
        let mut next_sb = *sb.data();
        next_sb.consensus_term = self.consensus_term;
        next_sb.active_segment_id = new_seg_id;
        next_sb.segment_epoch = new_epoch;
        next_sb.base_lsn = new_base_lsn;
        next_sb.anchor_prev_mac = new_genesis_mac;
        next_sb.last_log_term = anchor_llt;
        sb.set_pending_snapshot_end_lsn(None);
        sb.commit_update(driver, pool, next_sb)
    }

    /// Install a Leader's current segment epoch anchor onto a lagging Follower so subsequent
    /// `AppendSector` frames from `base_lsn ..= max_durable` verify & persist into the Follower's
    /// local WAL segment!
    #[allow(clippy::too_many_arguments)]
    pub fn install_snapshot_segment<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &mut SuperBlockStore,
        term: u64,
        active_segment_id: u32,
        segment_epoch: u64,
        base_lsn: u64,
        anchor_prev_mac: u128,
        anchor_last_log_term: u64,
    ) -> io::Result<()> {
        assert!(
            self.in_flight_count == 0 && self.staging_record_count == 0,
            "cannot install snapshot segment with pending writes"
        );
        let next_llt = if base_lsn == 0 {
            0
        } else {
            anchor_last_log_term
        };
        let next_term = self.consensus_term.max(term).max(next_llt);
        let mut next_sb = *sb.data();
        next_sb.consensus_term = next_term;
        next_sb.active_segment_id = active_segment_id;
        next_sb.segment_epoch = segment_epoch;
        next_sb.base_lsn = base_lsn;
        next_sb.anchor_prev_mac = anchor_prev_mac;
        next_sb.last_log_term = next_llt;
        sb.commit_update(driver, pool, next_sb)?;

        self.consensus_term = next_term;
        self.last_log_term = next_llt;
        self.segment_file = self.segment_files[(active_segment_id & 1) as usize];
        self.segment_id = active_segment_id;
        self.segment_epoch = segment_epoch;
        self.base_lsn = base_lsn;
        self.next_sector_idx = 0;
        self.next_lsn = base_lsn;
        self.chain_prev_mac = anchor_prev_mac;
        self.local_durable_lsn = base_lsn.checked_sub(1);
        self.chain_broken = false;
        self.pending_shadow_sb = None;
        Ok(())
    }

    pub fn recycle_segment_zero_fill_free<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &mut SuperBlockStore,
        new_segment_id: u32,
    ) -> io::Result<()> {
        let _ = self.begin_shadow_segment(new_segment_id);
        self.publish_shadow_superblock(driver, pool, sb)
    }

    pub fn append_replicated_sector<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        raw_sector: &[u8; SECTOR_SIZE],
    ) -> Result<u64, io::Error> {
        if !self.can_pipeline_submit() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "follower WAL pipeline full",
            ));
        }
        if self.next_sector_idx >= self.max_sectors_per_segment {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "follower WAL segment exhausted",
            ));
        }
        let hdr = decode_and_verify_chained_sector(
            raw_sector,
            self.cluster_id,
            self.shard_id,
            self.next_lsn,
            self.chain_prev_mac,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad replica sector: {e:?}")))?;

        if hdr.consensus_term < self.last_log_term {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "non-monotonic sector log term",
            ));
        }

        let slot_idx = self.staging_slot;
        let buf_idx = self.ring[slot_idx].dma_buf_idx;
        let sector_idx = self.next_sector_idx;
        pool.page_mut(buf_idx).bytes.copy_from_slice(raw_sector);

        // Submit BEFORE mutating WAL cursors/ring state (`codex 08` / `claude 5.4`).
        let user_data = encode_wal_write_user_data(slot_idx, hdr.lsn);
        if let Err(e) = driver.submit_write_sector_fua(
            self.segment_file,
            sector_idx * (SECTOR_SIZE as u64),
            buf_idx,
            pool,
            user_data,
        ) {
            pool.page_mut(buf_idx).bytes.fill(0);
            return Err(e);
        }

        self.consensus_term = self.consensus_term.max(hdr.consensus_term);
        self.ring[slot_idx].in_flight = true;
        self.ring[slot_idx].completed_out_of_order = false;
        self.ring[slot_idx].failed_errno = 0;
        self.ring[slot_idx].lsn = hdr.lsn;

        self.last_submitted_slot = slot_idx;
        self.staging_slot = (slot_idx + 1) & (WAL_PIPELINE_SLOTS - 1);
        self.in_flight_count += 1;

        self.chain_prev_mac = hdr.checksum_xxh3;
        self.last_log_term = hdr.consensus_term;
        self.next_lsn = hdr.lsn + 1;
        self.next_sector_idx = sector_idx + 1;

        Ok(hdr.lsn)
    }

    pub fn read_sector_sync<'a, D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &'a mut DmaBufferPool,
        sector_idx: u64,
    ) -> io::Result<(WalSectorHeader, &'a [u8; SECTOR_SIZE])> {
        const WAL_READ_TAG: u64 = 0x4652_0000_0000_0000;
        let expected_ud = WAL_READ_TAG | (sector_idx & 0xFFFF_FFFF);
        driver.submit_read_sector(
            self.segment_file,
            sector_idx * (SECTOR_SIZE as u64),
            self.recovery_buf_idx,
            pool,
            expected_ud,
        )?;
        let cqe = driver.flush_and_reap_tagged(expected_ud, "sector read yielded 0 CQEs")?;
        if cqe.result != (SECTOR_SIZE as i32) {
            return Err(io::Error::other("sector read failed"));
        }
        let raw = &pool.page(self.recovery_buf_idx).bytes;
        let hdr = decode_and_verify_sector_self(raw, self.cluster_id, self.shard_id)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))?;
        Ok((hdr, raw))
    }

    /// Zero physical sectors `[from_sector_idx .. end_sector_excl.min(max_sectors_per_segment))`
    /// on the active segment (used when truncating corrupt mid-log holes on clustered followers).
    pub fn zap_sectors_from<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        from_sector_idx: u64,
        end_sector_excl: u64,
    ) -> io::Result<()> {
        let end = end_sector_excl.min(self.max_sectors_per_segment);
        if from_sector_idx >= end {
            return Ok(());
        }
        pool.page_mut(self.recovery_buf_idx).bytes.fill(0);
        for zap_idx in from_sector_idx..end {
            let expected_ud = 0x5A41_5000_0000_0000 | (zap_idx & 0xFFFF_FFFF);
            driver.submit_write_sector_fua(
                self.segment_file,
                zap_idx * (SECTOR_SIZE as u64),
                self.recovery_buf_idx,
                pool,
                expected_ud,
            )?;
            let cqe =
                driver.flush_and_reap_tagged(expected_ud, "WAL zap sector yielded 0 CQEs")?;
            if cqe.result != (SECTOR_SIZE as i32) {
                return Err(io::Error::other("WAL zap sector write failed"));
            }
        }
        Ok(())
    }

    /// Roll back any uncommitted divergent sectors (`> committed_lsn`) written by a deposed
    /// minority-partition leader, zeroing their on-disk headers so power-loss recovery can never
    /// resurrect stale-term frames and restoring the exact `chain_prev_mac` at `committed_lsn`.
    pub fn truncate_uncommitted_tail<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sb: &SuperBlockStore,
        committed_lsn: Option<u64>,
    ) -> io::Result<()> {
        // Reset staged uncommitted state BEFORE draining in-flight CQEs so `on_completion`
        // (`maybe_seal_and_submit`) can never auto-seal and submit staged uncommitted bytes!
        let cur_staging_buf = self.ring[self.staging_slot].dma_buf_idx;
        pool.page_mut(cur_staging_buf).bytes.fill(0);
        self.staging_valid_bytes = 0;
        self.staging_record_count = 0;

        let base_lsn = sb.data().base_lsn;
        let keep_sectors = match committed_lsn {
            None => 0,
            Some(c) if c < base_lsn => 0,
            Some(c) => (c - base_lsn) + 1,
        };
        let keep_lsn_excl = base_lsn.saturating_add(keep_sectors);

        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 16];
        let mut deferred = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 64];
        let mut deferred_len = 0usize;
        let mut deferred_overflow: Vec<IoCompletion> = Vec::new();
        let mut committed_drain_err: Option<io::Error> = None;
        while self.in_flight_count > 0 {
            let n = match driver.flush_and_reap(1, &mut cqes) {
                Ok(n) => n,
                Err(e) => {
                    committed_drain_err = Some(e);
                    break;
                }
            };
            if n == 0 {
                // No further operations remain queued in the driver (`claude 5.5`): exit cleanly!
                break;
            }
            for cqe in &cqes[..n] {
                if (cqe.user_data & WAL_COMPLETION_TAG_MASK) == WAL_WRITE_USER_DATA_TAG {
                    let (slot_idx, _) = decode_wal_write_user_data(cqe.user_data);
                    let slot_lsn = self.ring[slot_idx].lsn;
                    if let Err(e) = self.on_completion(*cqe, driver, pool) {
                        if slot_lsn < keep_lsn_excl && committed_drain_err.is_none() {
                            committed_drain_err = Some(e);
                        }
                    }
                } else if deferred_len < deferred.len() {
                    deferred[deferred_len] = *cqe;
                    deferred_len += 1;
                } else {
                    deferred_overflow.push(*cqe);
                }
            }
        }
        for item in &deferred[..deferred_len] {
            driver.stash_completion(*item);
        }
        for item in deferred_overflow {
            driver.stash_completion(item);
        }
        if let Some(err) = committed_drain_err {
            return Err(err);
        }

        let keep_sectors = keep_sectors.min(self.next_sector_idx);

        // Invalidate on-disk sectors `keep_sectors .. self.next_sector_idx` PLUS any pre-crash
        // out-of-order sectors beyond `next_sector_idx` (`claude 5.11`) so crash recovery or
        // lookahead probes can never re-link or resurface rolled-back sectors.
        if self.next_sector_idx > keep_sectors {
            self.zap_sectors_from(driver, pool, keep_sectors, self.next_sector_idx)?;
        }
        let scan_from = self.next_sector_idx.max(keep_sectors);
        let scan_end = (scan_from + 64).min(self.max_sectors_per_segment);
        for probe_idx in scan_from..scan_end {
            const WAL_PROBE_READ_TAG: u64 = 0x5A41_5200_0000_0000;
            let probe_ud = WAL_PROBE_READ_TAG | (probe_idx & 0xFFFF_FFFF);
            driver.submit_read_sector(
                self.segment_file,
                probe_idx * (SECTOR_SIZE as u64),
                self.recovery_buf_idx,
                pool,
                probe_ud,
            )?;
            let Ok(cqe) = driver.flush_and_reap_tagged(probe_ud, "WAL tail probe read failed")
            else {
                break;
            };
            if cqe.result != (SECTOR_SIZE as i32) {
                break;
            }
            let raw = &pool.page(self.recovery_buf_idx).bytes;
            let magic = u32::from_le_bytes(raw[60..64].try_into().unwrap());
            let sec_lsn = u64::from_le_bytes(raw[32..40].try_into().unwrap());
            if magic == FLUX_WAL_MAGIC && sec_lsn >= base_lsn.saturating_add(keep_sectors) {
                self.zap_sectors_from(driver, pool, probe_idx, probe_idx + 1)?;
            }
        }

        let (restored_mac, restored_llt) = if keep_sectors == 0 {
            (
                sb.data().anchor_prev_mac,
                if base_lsn == 0 {
                    0
                } else {
                    sb.data().last_log_term
                },
            )
        } else {
            let (hdr, _) = self.read_sector_sync(driver, pool, keep_sectors - 1)?;
            (hdr.checksum_xxh3, hdr.consensus_term)
        };

        for slot in &mut self.ring {
            slot.in_flight = false;
            slot.completed_out_of_order = false;
            slot.failed_errno = 0;
        }
        self.staging_slot = 0;
        pool.page_mut(self.ring[0].dma_buf_idx).bytes.fill(0);
        self.retire_head_slot = 0;
        self.last_submitted_slot = 0;
        self.in_flight_count = 0;
        self.chain_broken = false;
        self.staging_valid_bytes = 0;
        self.staging_record_count = 0;
        self.base_lsn = base_lsn;
        self.next_sector_idx = keep_sectors;
        self.next_lsn = base_lsn + keep_sectors;
        self.chain_prev_mac = restored_mac;
        self.last_log_term = restored_llt;
        self.local_durable_lsn = if keep_sectors == 0 {
            None
        } else {
            Some(base_lsn + keep_sectors - 1)
        };
        Ok(())
    }
}

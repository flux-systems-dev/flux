//! Cold-Sleep Eviction Engine & Pre-Sized 32-Byte SIMD SwissTable Index.
//!
//! Sleeping workflows evict their hot `ExecutionSlot` onto a local NVMe Cold Segment, leaving
//! ONLY a 32-byte `ColdIndexEntry` in RAM (~320 MB for 10,000,000 sleeping workflows).
//! Waking from a 30-day sleep costs one single 4 KiB `O_DIRECT` sector read.

use flux_io::{DmaBufferPool, FileSlot, IoDriver, SECTOR_SIZE};
use hashbrown::HashTable;
use std::io;
use std::mem::size_of;
use xxhash_rust::xxh3::xxh3_64;

/// Exact 32-byte resident index entry for an evicted sleeping workflow execution.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdIndexEntry {
    pub exec_key_hash: u64,
    pub root_id_lo: u64,
    pub sector_offset: u32,
    pub branch_id: u32,
    pub segment_id: u32,
    pub byte_len: u32,
}

const _: () = assert!(size_of::<ColdIndexEntry>() == 32);

/// Composite key uniquely identifying a root workflow or forked child branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExecutionKey {
    pub namespace_id: u32,
    pub root_exec_id: u128,
    pub branch_id: u32,
}

impl ExecutionKey {
    #[inline]
    pub fn fast_hash(&self) -> u64 {
        let mut buf = [0u8; 24];
        buf[0..4].copy_from_slice(&self.namespace_id.to_le_bytes());
        buf[4..20].copy_from_slice(&self.root_exec_id.to_le_bytes());
        buf[20..24].copy_from_slice(&self.branch_id.to_le_bytes());
        xxh3_64(&buf)
    }
}

pub const COLD_SNAPSHOT_MAGIC: u32 = 0x434F_4C44; // "COLD"
const COLD_WRITE_TAG: u64 = 0xC01D_0000_0000_0000;
const COLD_READ_TAG: u64 = 0xC01D_0001_0000_0000;

fn reap_tagged_cold_sector<D: IoDriver>(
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

/// Manages Cold State Segments and the pre-allocated 32-byte SwissTable lookup index.
pub struct ColdSleepStore {
    file: FileSlot,
    segment_id: u32,
    dma_buf_idx: u16,
    max_sectors: u32,
    next_sector: u32,
    free_sectors: Vec<u32>,
    index: HashTable<ColdIndexEntry>,
    max_entries: usize,
}

impl ColdSleepStore {
    pub fn new(
        pool: &mut DmaBufferPool,
        file: FileSlot,
        segment_bytes: u64,
        max_entries: usize,
    ) -> io::Result<Self> {
        if segment_bytes == 0 || !segment_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold segment_bytes must be a positive multiple of 4096",
            ));
        }
        let raw_sectors = segment_bytes / (SECTOR_SIZE as u64);
        let max_sectors = u32::try_from(raw_sectors).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold segment exceeds u32 sector offset limit",
            )
        })?;
        let dma_buf_idx = pool
            .acquire()
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "no DMA page for ColdSleepStore"))?;
        Ok(Self {
            file,
            segment_id: 0,
            dma_buf_idx,
            max_sectors,
            next_sector: 0,
            free_sectors: Vec::with_capacity((max_sectors as usize).min(max_entries.max(16))),
            index: HashTable::with_capacity(max_entries.saturating_mul(2).max(16)),
            max_entries,
        })
    }

    pub fn clear_all(&mut self) {
        self.index.clear();
        self.free_sectors.clear();
        self.next_sector = 0;
    }

    pub fn collect_sector_offsets(&self, out: &mut Vec<u32>) {
        out.clear();
        for e in self.index.iter() {
            out.push(e.sector_offset);
        }
    }

    #[inline]
    pub fn sleeping_count(&self) -> usize {
        self.index.len()
    }

    #[inline]
    pub fn contains(&self, key: &ExecutionKey) -> bool {
        let h = key.fast_hash();
        let lo = key.root_exec_id as u64;
        self.index
            .find(h, |e| {
                e.exec_key_hash == h && e.root_id_lo == lo && e.branch_id == key.branch_id
            })
            .is_some()
    }

    /// Read a cold-evicted workflow's snapshot bytes by `ExecutionKey` without waking or removing it.
    pub fn peek_by_key<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        key: &ExecutionKey,
        out_buf: &mut [u8],
    ) -> io::Result<Option<usize>> {
        let h = key.fast_hash();
        let lo = key.root_exec_id as u64;
        let Some(entry) = self
            .index
            .find(h, |e| {
                e.exec_key_hash == h && e.root_id_lo == lo && e.branch_id == key.branch_id
            })
            .copied()
        else {
            return Ok(None);
        };
        let (read_key, len) = self.peek_sector(driver, pool, entry.sector_offset, out_buf)?;
        if read_key != *key {
            return Ok(None);
        }
        Ok(Some(len))
    }

    /// Evict a serialized compact execution state (`<= 4060 bytes`) into a single 4 KiB sector
    /// and insert its 32-byte `ColdIndexEntry` with zero heap allocations.
    pub fn evict_to_cold<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        key: ExecutionKey,
        snapshot_bytes: &[u8],
    ) -> io::Result<ColdIndexEntry> {
        if snapshot_bytes.len() > SECTOR_SIZE - 36 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "compact cold descriptor must fit in a single 4 KiB sector",
            ));
        }
        let key_hash = key.fast_hash();
        let lo = key.root_exec_id as u64;
        let existing_sector = self
            .index
            .find(key_hash, |e| {
                e.exec_key_hash == key_hash && e.root_id_lo == lo && e.branch_id == key.branch_id
            })
            .map(|e| e.sector_offset);

        if existing_sector.is_none() && self.index.len() >= self.max_entries {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "pre-sized ColdSleepStore index full",
            ));
        }

        let (sector_offset, used_new_tail) = if let Some(sec) = existing_sector {
            (sec, false)
        } else if let Some(recycled) = self.free_sectors.pop() {
            (recycled, false)
        } else if self.next_sector < self.max_sectors {
            (self.next_sector, true)
        } else {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "cold segment full",
            ));
        };

        let raw = &mut pool.page_mut(self.dma_buf_idx).bytes;
        raw.fill(0);
        raw[0..4].copy_from_slice(&COLD_SNAPSHOT_MAGIC.to_le_bytes());
        raw[4..8].copy_from_slice(&key.namespace_id.to_le_bytes());
        raw[8..24].copy_from_slice(&key.root_exec_id.to_le_bytes());
        raw[24..28].copy_from_slice(&key.branch_id.to_le_bytes());
        raw[28..32].copy_from_slice(&(snapshot_bytes.len() as u32).to_le_bytes());
        let sum = xxh3_64(snapshot_bytes) as u32;
        raw[32..36].copy_from_slice(&sum.to_le_bytes());
        raw[36..36 + snapshot_bytes.len()].copy_from_slice(snapshot_bytes);

        let byte_offset = (sector_offset as u64)
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cold byte offset overflow"))?;
        let expected_ud = COLD_WRITE_TAG | (sector_offset as u64);
        driver.submit_write_sector_fua(
            self.file,
            byte_offset,
            self.dma_buf_idx,
            pool,
            expected_ud,
        )?;
        if let Err(e) = reap_tagged_cold_sector(driver, expected_ud, "cold snapshot write failed") {
            if existing_sector.is_none() && !used_new_tail && self.free_sectors.len() < self.free_sectors.capacity() {
                self.free_sectors.push(sector_offset);
            }
            return Err(e);
        }

        if used_new_tail {
            self.next_sector += 1;
        }
        let entry = ColdIndexEntry {
            exec_key_hash: key_hash,
            root_id_lo: lo,
            sector_offset,
            branch_id: key.branch_id,
            segment_id: self.segment_id,
            byte_len: snapshot_bytes.len() as u32,
        };

        // Replace existing cold entry if re-evicted, otherwise insert into pre-sized SwissTable.
        if let Some(existing) = self.index.find_mut(entry.exec_key_hash, |e| {
            e.exec_key_hash == entry.exec_key_hash
                && e.root_id_lo == entry.root_id_lo
                && e.branch_id == entry.branch_id
        }) {
            *existing = entry;
        } else {
            self.index
                .insert_unique(entry.exec_key_hash, entry, |e| e.exec_key_hash);
        }

        Ok(entry)
    }

    /// Read a cold sector without removing it from the index (used by visibility queries and
    /// Leader timer re-arming across failover).
    pub fn peek_sector<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        sector_offset: u32,
        out_buf: &mut [u8],
    ) -> io::Result<(ExecutionKey, usize)> {
        if sector_offset >= self.max_sectors {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold sector_offset out of bounds",
            ));
        }
        let byte_offset = (sector_offset as u64)
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cold byte offset overflow"))?;
        let expected_ud = COLD_READ_TAG | (sector_offset as u64);
        driver.submit_read_sector(
            self.file,
            byte_offset,
            self.dma_buf_idx,
            pool,
            expected_ud,
        )?;
        reap_tagged_cold_sector(driver, expected_ud, "cold sector read failed")?;
        let raw = &pool.page(self.dma_buf_idx).bytes;
        let magic = u32::from_le_bytes(raw[0..4].try_into().unwrap());
        if magic != COLD_SNAPSHOT_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad cold snapshot magic",
            ));
        }
        let ns = u32::from_le_bytes(raw[4..8].try_into().unwrap());
        let root_id = u128::from_le_bytes(raw[8..24].try_into().unwrap());
        let branch_id = u32::from_le_bytes(raw[24..28].try_into().unwrap());
        let len = u32::from_le_bytes(raw[28..32].try_into().unwrap()) as usize;
        let expected_sum = u32::from_le_bytes(raw[32..36].try_into().unwrap());
        if len > out_buf.len() || 36 + len > SECTOR_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold output buffer too small",
            ));
        }
        let payload = &raw[36..36 + len];
        if (xxh3_64(payload) as u32) != expected_sum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cold snapshot checksum mismatch",
            ));
        }
        out_buf[..len].copy_from_slice(payload);
        Ok((
            ExecutionKey {
                namespace_id: ns,
                root_exec_id: root_id,
                branch_id,
            },
            len,
        ))
    }

    /// Wake a sleeping workflow with a single 4 KiB `O_DIRECT` read, verifying its exact `ExecutionKey`
    /// and checksum, copying the snapshot into `out_buf`, and removing the cold index entry.
    pub fn wake_from_cold<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        key: &ExecutionKey,
        out_buf: &mut [u8],
    ) -> io::Result<usize> {
        let h = key.fast_hash();
        let lo = key.root_exec_id as u64;
        let entry = *self
            .index
            .find(h, |e| {
                e.exec_key_hash == h && e.root_id_lo == lo && e.branch_id == key.branch_id
            })
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "workflow not in cold index"))?;

        let (read_key, len) = self.peek_sector(driver, pool, entry.sector_offset, out_buf)?;
        if read_key != *key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cold key hash collision mismatch",
            ));
        }
        if let Ok(found) = self.index.find_entry(h, |e| {
            e.exec_key_hash == h && e.root_id_lo == lo && e.branch_id == key.branch_id
        }) {
            let _ = found.remove();
        }
        if self.free_sectors.len() < self.free_sectors.capacity() {
            self.free_sectors.push(entry.sector_offset);
        }
        Ok(len)
    }
}

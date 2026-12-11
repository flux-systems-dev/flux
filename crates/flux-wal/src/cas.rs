//! Out-of-Band SIMD `BLAKE3` Content-Addressed Arena (`Blake3CasArena`).
//!
//! Any workflow payload `> 2048 bytes` (e.g. 10–50 MB LLM context windows, DOM snapshots,
//! embeddings) bypasses the consensus log and injects only a 40-byte `CasTicket` into `WalSector4K`.
//! Identical contexts across `fork(32)` branches deduplicate automatically in ~15ns via a
//! pre-sized SwissTable (`hashbrown::HashTable`).

use flux_io::{DmaBufferPool, FileSlot, IoDriver, SECTOR_SIZE};
use hashbrown::HashTable;
use std::io;
use std::mem::size_of;

/// Exact 40-byte self-describing pointer injected into `WalSector4K` in place of multi-megabyte payloads:
/// `[blake3_256: 32B][byte_len: u32][start_sector: u32]`.
/// Carrying `start_sector` directly inside the 40-byte ticket preserves exact physical sector offsets
/// across `SegmentedWal` rollover and 3-node replica catch-up without sequential-offset drift!
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CasTicket {
    pub blake3_256: [u8; 32],
    pub byte_len: u32,
    pub start_sector: u32,
}

const _: () = assert!(size_of::<CasTicket>() == 40);

impl CasTicket {
    #[inline]
    pub fn to_bytes(&self) -> [u8; 40] {
        let mut out = [0u8; 40];
        out[0..32].copy_from_slice(&self.blake3_256);
        out[32..36].copy_from_slice(&self.byte_len.to_le_bytes());
        out[36..40].copy_from_slice(&self.start_sector.to_le_bytes());
        out
    }

    #[inline]
    pub fn from_bytes(raw: &[u8]) -> Option<Self> {
        if raw.len() != 40 {
            return None;
        }
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&raw[0..32]);
        let byte_len = u32::from_le_bytes(raw[32..36].try_into().unwrap());
        let start_sector = u32::from_le_bytes(raw[36..40].try_into().unwrap());
        Some(Self {
            blake3_256: hash,
            byte_len,
            start_sector,
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct CasIndexEntry {
    blake3_256: [u8; 32],
    start_sector: u64,
    byte_len: u64,
    last_repl_term: u64,
    last_repl_epoch: u64,
    last_repl_wrap: u64,
    last_repl_lsn: u64,
    verified_on_disk: bool,
}

impl CasIndexEntry {
    #[inline]
    fn short_hash(digest: &[u8; 32]) -> u64 {
        // BLAKE3 output bytes are already uniformly distributed cryptographic pseudorandom bits!
        u64::from_le_bytes(digest[0..8].try_into().unwrap())
    }
}

/// Content-addressed blob ring with pre-sized SwissTable deduplication index and
/// live-pinned circular sector recycling across unlimited workflow epochs.
pub struct Blake3CasArena {
    file: FileSlot,
    dma_buf_idx: u16,
    max_sectors: u64,
    next_sector: u64,
    index: HashTable<CasIndexEntry>,
    max_entries: usize,
    pinned_bitmap: Vec<u64>,
    dedup_hits: u64,
    physical_bytes_written: u64,
    wrap_count: u64,
    reclaimed_sectors: u64,
    saw_nonzero_start_sector: bool,
    has_legacy_zero_overlap: bool,
}

impl Blake3CasArena {
    /// Create a pre-allocated CAS arena capable of indexing `max_entries` unique blobs with zero
    /// runtime HashTable reallocations.
    pub fn new(
        pool: &mut DmaBufferPool,
        file: FileSlot,
        arena_bytes: u64,
        max_entries: usize,
    ) -> io::Result<Self> {
        if arena_bytes == 0 || !arena_bytes.is_multiple_of(SECTOR_SIZE as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CAS arena_bytes must be a positive multiple of 4096",
            ));
        }
        let max_sectors = arena_bytes / (SECTOR_SIZE as u64);
        if max_sectors > u32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CAS arena exceeds u32 CasTicket sector address space",
            ));
        }
        let dma_buf_idx = pool
            .acquire()
            .ok_or_else(|| io::Error::new(io::ErrorKind::OutOfMemory, "no DMA page for CAS"))?;
        let bitmap_words = (max_sectors as usize).div_ceil(64).max(1);
        Ok(Self {
            file,
            dma_buf_idx,
            max_sectors,
            next_sector: 0,
            index: HashTable::with_capacity(max_entries.saturating_mul(2).max(16)),
            max_entries,
            pinned_bitmap: vec![0u64; bitmap_words],
            dedup_hits: 0,
            physical_bytes_written: 0,
            wrap_count: 0,
            reclaimed_sectors: 0,
            saw_nonzero_start_sector: false,
            has_legacy_zero_overlap: false,
        })
    }

    #[inline]
    pub fn mark_sector_range_in_bitmap(
        bitmap: &mut [u64],
        start_sector: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) {
        let end = start_sector.saturating_add(sectors_needed).min(max_sectors);
        let mut s = start_sector;
        while s < end {
            let word = (s >> 6) as usize;
            let bit = (s & 63) as u32;
            if bit == 0 && s + 64 <= end {
                bitmap[word] = u64::MAX;
                s += 64;
            } else {
                bitmap[word] |= 1u64 << bit;
                s += 1;
            }
        }
    }

    #[inline]
    fn clear_sector_range_in_bitmap(
        bitmap: &mut [u64],
        start_sector: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) {
        let end = start_sector.saturating_add(sectors_needed).min(max_sectors);
        let mut s = start_sector;
        while s < end {
            let word = (s >> 6) as usize;
            let bit = (s & 63) as u32;
            if bit == 0 && s + 64 <= end {
                bitmap[word] = 0;
                s += 64;
            } else {
                bitmap[word] &= !(1u64 << bit);
                s += 1;
            }
        }
    }

    #[inline]
    fn bitmap_range_all_free(
        bitmap: &[u64],
        start_sector: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) -> bool {
        if sectors_needed == 0 || start_sector.saturating_add(sectors_needed) > max_sectors {
            return false;
        }
        let end = start_sector + sectors_needed;
        let mut s = start_sector;
        while s < end {
            let word = (s >> 6) as usize;
            let bit = (s & 63) as u32;
            if bit == 0 && s + 64 <= end {
                if bitmap[word] != 0 {
                    return false;
                }
                s += 64;
            } else {
                if (bitmap[word] & (1u64 << bit)) != 0 {
                    return false;
                }
                s += 1;
            }
        }
        true
    }

    /// Boyer-Moore bit-skipping search for `sectors_needed` contiguous unpinned sectors,
    /// starting at `cursor` and wrapping around `0..max_sectors`.
    fn find_free_sector_run(
        bitmap: &[u64],
        cursor: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) -> Option<u64> {
        if sectors_needed == 0 || sectors_needed > max_sectors {
            return None;
        }
        let limit = max_sectors - sectors_needed;
        let split = cursor.min(limit + 1);
        for (pass_idx, &(range_start, range_end_incl)) in
            [(split, limit), (0, split.saturating_sub(1))]
                .iter()
                .enumerate()
        {
            if pass_idx == 1 && split == 0 {
                continue;
            }
            if range_start > range_end_incl {
                continue;
            }
            let mut s = range_start;
            while s <= range_end_incl {
                if (s & 63) == 0 && bitmap[(s >> 6) as usize] == u64::MAX {
                    s += 64;
                    continue;
                }
                if Self::bitmap_range_all_free(bitmap, s, sectors_needed, max_sectors) {
                    return Some(s);
                }
                // Find highest set bit in `[s .. s + sectors_needed)`: no valid run can start `<= k`.
                let mut advance_to = s + 1;
                let mut off = sectors_needed;
                while off > 0 {
                    off -= 1;
                    let probe = s + off;
                    if (bitmap[(probe >> 6) as usize] & (1u64 << (probe & 63))) != 0 {
                        advance_to = probe + 1;
                        break;
                    }
                }
                s = advance_to;
            }
        }
        None
    }

    fn find_free_sector_run_no_wrap(
        bitmap: &[u64],
        cursor: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) -> Option<u64> {
        if sectors_needed == 0 || sectors_needed > max_sectors {
            return None;
        }
        let limit = max_sectors - sectors_needed;
        if cursor > limit {
            return None;
        }
        let mut s = cursor;
        while s <= limit {
            if (s & 63) == 0 && bitmap[(s >> 6) as usize] == u64::MAX {
                s += 64;
                continue;
            }
            if Self::bitmap_range_all_free(bitmap, s, sectors_needed, max_sectors) {
                return Some(s);
            }
            let mut advance_to = s + 1;
            let mut off = sectors_needed;
            while off > 0 {
                off -= 1;
                let probe = s + off;
                if (bitmap[(probe >> 6) as usize] & (1u64 << (probe & 63))) != 0 {
                    advance_to = probe + 1;
                    break;
                }
            }
            s = advance_to;
        }
        None
    }

    #[inline]
    fn bitmap_range_all_pinned(
        bitmap: &[u64],
        start_sector: u64,
        sectors_needed: u64,
        max_sectors: u64,
    ) -> bool {
        if sectors_needed == 0 || start_sector.saturating_add(sectors_needed) > max_sectors {
            return false;
        }
        let end = start_sector + sectors_needed;
        let mut s = start_sector;
        while s < end {
            let word = (s >> 6) as usize;
            let bit = (s & 63) as u32;
            if bit == 0 && s + 64 <= end {
                if bitmap[word] != u64::MAX {
                    return false;
                }
                s += 64;
            } else {
                if (bitmap[word] & (1u64 << bit)) == 0 {
                    return false;
                }
                s += 1;
            }
        }
        true
    }

    /// Clear all in-RAM index and bitmap state without freeing pre-allocated table capacity
    /// (`0` heap allocations; used before replaying truncated WAL tails or installing snapshots).
    pub fn reset_for_replay(&mut self) {
        self.index.clear();
        self.pinned_bitmap.fill(0);
        self.next_sector = 0;
        self.saw_nonzero_start_sector = false;
        self.has_legacy_zero_overlap = false;
        self.wrap_count = 0;
    }

    /// Stream `ticket`'s sectors through the pre-allocated 4 KiB CAS DMA page and verify its
    /// exact `BLAKE3` digest on disk (`0` heap allocations; safe inside `ZeroAllocScope`).
    pub fn verify_ticket_on_disk<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        ticket: &CasTicket,
    ) -> bool {
        self.verify_digest_at_sector(
            driver,
            pool,
            ticket.start_sector as u64,
            ticket.byte_len as u64,
            &ticket.blake3_256,
        )
    }

    fn verify_digest_at_sector<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        start_sector: u64,
        byte_len: u64,
        expected_digest: &[u8; 32],
    ) -> bool {
        let sectors_needed = byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
        let Some(end_sector) = start_sector.checked_add(sectors_needed) else {
            return false;
        };
        if end_sector > self.max_sectors {
            return false;
        }
        let mut hasher = blake3::Hasher::new();
        let mut rem = byte_len as usize;
        for s in 0..sectors_needed {
            let Some(byte_off) = (start_sector + s).checked_mul(SECTOR_SIZE as u64) else {
                return false;
            };
            let expected_ud = 0xCA5D_0000_0000_0000 | ((start_sector + s) & 0xFFFF_FFFF_FFFF);
            if driver
                .submit_read_sector(self.file, byte_off, self.dma_buf_idx, pool, expected_ud)
                .is_err()
            {
                return false;
            }
            let Ok(cqe) = driver.flush_and_reap_tagged(expected_ud, "CAS verify sector read failed")
            else {
                return false;
            };
            if cqe.result != (SECTOR_SIZE as i32) {
                return false;
            }
            let chunk_len = rem.min(SECTOR_SIZE);
            if chunk_len > 0 {
                hasher.update(&pool.page(self.dma_buf_idx).bytes[..chunk_len]);
                rem -= chunk_len;
            }
        }
        hasher.finalize().as_bytes() == expected_digest
    }

    /// Validate all crash-replayed CAS index entries against physical `.flux.cas` sectors,
    /// evicting and unpinning any historical swept/overwritten ticket whose on-disk bytes no
    /// longer match its `BLAKE3` digest (and resolving legacy `start_sector == 0` offsets).
    pub fn validate_recovered_index<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
    ) -> io::Result<usize> {
        if self.index.is_empty() {
            return Ok(0);
        }
        let legacy_mode = !self.saw_nonzero_start_sector && self.wrap_count == 0;
        let candidates: Vec<(u64, [u8; 32], u64, u64)> = self
            .index
            .iter()
            .filter(|e| !e.verified_on_disk)
            .map(|e| (CasIndexEntry::short_hash(&e.blake3_256), e.blake3_256, e.byte_len, e.start_sector))
            .collect();

        let mut evicted = 0usize;
        for (hash64, digest, byte_len, start_sec) in candidates {
            let secs = byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
            if self.verify_digest_at_sector(driver, pool, start_sec, byte_len, &digest) {
                if let Some(entry) = self.index.find_mut(hash64, |e| {
                    e.blake3_256 == digest && e.byte_len == byte_len && e.start_sector == start_sec
                }) {
                    entry.verified_on_disk = true;
                }
                continue;
            }

            let mut resolved_legacy_sec = None;
            if legacy_mode && start_sec == 0 {
                let max_probe = self
                    .next_sector
                    .clamp(64, 2048)
                    .min(self.max_sectors.saturating_sub(secs) + 1);
                for cand_sec in 1..max_probe {
                    if self.verify_digest_at_sector(driver, pool, cand_sec, byte_len, &digest) {
                        resolved_legacy_sec = Some(cand_sec);
                        break;
                    }
                }
            }

            if let Some(true_sec) = resolved_legacy_sec {
                self.next_sector = self.next_sector.max(true_sec + secs);
                Self::mark_sector_range_in_bitmap(
                    &mut self.pinned_bitmap,
                    true_sec,
                    secs,
                    self.max_sectors,
                );
                if let Some(entry) = self.index.find_mut(hash64, |e| {
                    e.blake3_256 == digest && e.byte_len == byte_len && e.start_sector == start_sec
                }) {
                    entry.start_sector = true_sec;
                    entry.verified_on_disk = true;
                }
            } else {
                if let Ok(found) = self.index.find_entry(hash64, |e| {
                    e.blake3_256 == digest && e.byte_len == byte_len && e.start_sector == start_sec
                }) {
                    let _ = found.remove();
                    evicted += 1;
                }
                Self::clear_sector_range_in_bitmap(
                    &mut self.pinned_bitmap,
                    start_sec,
                    secs,
                    self.max_sectors,
                );
            }
        }
        Ok(evicted)
    }

    /// Zero-stall in-RAM BLAKE3 deduplication lookup before draining any in-flight WAL sectors.
    /// Only matches entries verified as currently intact on disk (`verified_on_disk == true`),
    /// preventing deduplication against swept/overwritten pre-crash sectors!
    #[inline]
    pub fn lookup_existing(&mut self, payload: &[u8]) -> Option<CasTicket> {
        let byte_len_u32 = u32::try_from(payload.len()).ok()?;
        let digest = *blake3::hash(payload).as_bytes();
        let hash64 = CasIndexEntry::short_hash(&digest);
        let existing = self.index.find(hash64, |e| {
            e.verified_on_disk && e.blake3_256 == digest && e.byte_len == byte_len_u32 as u64
        })?;
        let start_sector = u32::try_from(existing.start_sector).ok()?;
        self.dedup_hits += 1;
        Some(CasTicket {
            blake3_256: existing.blake3_256,
            byte_len: byte_len_u32,
            start_sector,
        })
    }

    /// Record that `ReplicateCasBlob(ticket)` was queued ahead of WAL `lsn` in `(term, epoch)`.
    #[inline]
    pub fn mark_ticket_replicated(
        &mut self,
        ticket: &CasTicket,
        term: u64,
        epoch: u64,
        lsn: u64,
    ) {
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        let wrap_now = self.wrap_count;
        if let Some(existing) = self.index.find_mut(hash64, |e| {
            e.blake3_256 == ticket.blake3_256
                && e.byte_len == ticket.byte_len as u64
                && e.start_sector == ticket.start_sector as u64
        }) {
            existing.last_repl_term = term;
            existing.last_repl_epoch = epoch;
            existing.last_repl_wrap = wrap_now;
            existing.last_repl_lsn = lsn;
        }
    }

    /// Return `true` iff every peer in the quorum has contiguously acknowledged at least the WAL
    /// sector in the current `(term, epoch, wrap)` that followed `ReplicateCasBlob(ticket)`.
    #[inline]
    pub fn is_ticket_durable_on_all_peers(
        &self,
        ticket: &CasTicket,
        term: u64,
        epoch: u64,
        min_peer_durable_lsn: Option<u64>,
    ) -> bool {
        let Some(min_lsn) = min_peer_durable_lsn else {
            return false;
        };
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        self.index
            .find(hash64, |e| {
                e.blake3_256 == ticket.blake3_256
                    && e.byte_len == ticket.byte_len as u64
                    && e.start_sector == ticket.start_sector as u64
            })
            .is_some_and(|e| {
                e.last_repl_term > 0
                    && e.last_repl_term == term
                    && e.last_repl_epoch == epoch
                    && e.last_repl_wrap == self.wrap_count
                    && min_lsn >= e.last_repl_lsn
            })
    }

    /// Check whether `ticket` is still live in the in-RAM deduplication index (used to invalidate
    /// `ArchivedTerminalSummary` slots whose CAS sectors were reclaimed during GC pass 1).
    #[inline]
    pub fn contains_ticket(&self, ticket: &CasTicket) -> bool {
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        self.index
            .find(hash64, |e| {
                e.blake3_256 == ticket.blake3_256
                    && e.byte_len == ticket.byte_len as u64
                    && e.start_sector == ticket.start_sector as u64
            })
            .is_some()
    }

    #[inline]
    pub fn dedup_hits(&self) -> u64 {
        self.dedup_hits
    }

    #[inline]
    pub fn physical_bytes_written(&self) -> u64 {
        self.physical_bytes_written
    }

    #[inline]
    pub fn unique_blobs(&self) -> usize {
        self.index.len()
    }

    /// Verify that `ticket` is physically intact on `.flux.cas` and register it into the in-RAM
    /// deduplication index + pinned sector bitmap (used for edge-archived history CAS tickets).
    pub fn register_verified_ticket_if_intact<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        ticket: CasTicket,
    ) -> bool {
        if self.contains_ticket(&ticket) {
            return true;
        }
        if !self.verify_ticket_on_disk(driver, pool, &ticket) {
            return false;
        }
        self.replay_recovered_ticket(ticket);
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        if let Some(entry) = self.index.find_mut(hash64, |e| {
            e.blake3_256 == ticket.blake3_256
                && e.byte_len == ticket.byte_len as u64
                && e.start_sector == ticket.start_sector as u64
        }) {
            entry.verified_on_disk = true;
            return true;
        }
        false
    }

    /// Lazily register a recovered or edge-archived `CasTicket` into the in-RAM index and pinned
    /// sector bitmap WITHOUT performing synchronous disk reads (`verified_on_disk = false`).
    ///
    /// Returns `true` if the exact ticket is already indexed or was newly registered without
    /// conflicting with an already-indexed entry; returns `false` if out of bounds, capacity is
    /// full, or the sector range / digest is already owned by a different live entry.
    pub fn register_recovered_ticket_lazy(&mut self, ticket: &CasTicket) -> bool {
        if self.contains_ticket(ticket) {
            return true;
        }
        let byte_len_u64 = ticket.byte_len as u64;
        let start_sector = ticket.start_sector as u64;
        let sectors_needed = byte_len_u64.div_ceil(SECTOR_SIZE as u64).max(1);
        let Some(end_sector) = start_sector.checked_add(sectors_needed) else {
            return false;
        };
        if end_sector > self.max_sectors || self.index.len() >= self.max_entries {
            return false;
        }
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        if self
            .index
            .find(hash64, |e| e.blake3_256 == ticket.blake3_256 && e.byte_len == byte_len_u64)
            .is_some()
        {
            return false;
        }
        if !Self::bitmap_range_all_free(
            &self.pinned_bitmap,
            start_sector,
            sectors_needed,
            self.max_sectors,
        ) {
            return false;
        }
        if start_sector > 0 {
            self.saw_nonzero_start_sector = true;
        }
        Self::mark_sector_range_in_bitmap(
            &mut self.pinned_bitmap,
            start_sector,
            sectors_needed,
            self.max_sectors,
        );
        if self.wrap_count == 0 {
            self.next_sector = if end_sector >= self.max_sectors {
                0
            } else {
                self.next_sector.max(end_sector)
            };
        }
        self.physical_bytes_written += sectors_needed * (SECTOR_SIZE as u64);
        self.index.insert_unique(
            hash64,
            CasIndexEntry {
                blake3_256: ticket.blake3_256,
                start_sector,
                byte_len: byte_len_u64,
                last_repl_term: 0,
                last_repl_epoch: 0,
                last_repl_wrap: 0,
                last_repl_lsn: u64::MAX,
                verified_on_disk: false,
            },
            |e| CasIndexEntry::short_hash(&e.blake3_256),
        );
        true
    }

    #[inline]
    pub fn max_entries(&self) -> usize {
        self.max_entries
    }

    #[inline]
    pub fn max_sectors(&self) -> u64 {
        self.max_sectors
    }

    #[inline]
    pub fn wrap_count(&self) -> u64 {
        self.wrap_count
    }

    #[inline]
    pub fn reclaimed_sectors(&self) -> u64 {
        self.reclaimed_sectors
    }

    /// Sweep unpinned entries from the deduplication index using caller-supplied `mark_pins`
    /// (used on Followers when `max_entries` is reached across multi-epoch replication).
    pub fn sweep_unpinned_index<F>(&mut self, mut mark_pins: F)
    where
        F: FnMut(&mut [u64], u64),
    {
        self.pinned_bitmap.fill(0);
        mark_pins(&mut self.pinned_bitmap, self.max_sectors);
        let max_sec = self.max_sectors;
        let bm = &self.pinned_bitmap;
        let mut swept = 0u64;
        self.index.retain(|e| {
            let secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
            let pinned = Self::bitmap_range_all_pinned(bm, e.start_sector, secs, max_sec);
            if !pinned {
                swept += secs;
            }
            pinned
        });
        self.reclaimed_sectors += swept;
    }

    /// Re-populate the in-RAM deduplication index during WAL crash recovery in O(1) per unique
    /// `CasTicket` using the self-describing `ticket.start_sector` physical offset!
    pub fn replay_recovered_ticket(&mut self, ticket: CasTicket) {
        let byte_len_u64 = ticket.byte_len as u64;
        let start_sector = ticket.start_sector as u64;
        let sectors_needed = byte_len_u64.div_ceil(SECTOR_SIZE as u64).max(1);
        if start_sector > 0 {
            self.saw_nonzero_start_sector = true;
        }
        let modern_exact = start_sector > 0 || self.saw_nonzero_start_sector;
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);

        let mut relocated = false;
        let had_existing = if let Ok(found) = self.index.find_entry(hash64, |e| {
            e.blake3_256 == ticket.blake3_256 && e.byte_len == byte_len_u64
        }) {
            let (old_entry, _) = found.remove();
            self.dedup_hits += 1;
            if modern_exact && old_entry.start_sector != start_sector {
                relocated = true;
                Self::clear_sector_range_in_bitmap(
                    &mut self.pinned_bitmap,
                    old_entry.start_sector,
                    sectors_needed,
                    self.max_sectors,
                );
                self.reclaimed_sectors += sectors_needed;
            } else if !modern_exact {
                // Legacy `start_sector == 0` duplicate: re-insert and preserve unresolved legacy table.
                self.index.insert_unique(
                    hash64,
                    old_entry,
                    |e| CasIndexEntry::short_hash(&e.blake3_256),
                );
                if start_sector + sectors_needed <= self.max_sectors {
                    Self::mark_sector_range_in_bitmap(
                        &mut self.pinned_bitmap,
                        start_sector,
                        sectors_needed,
                        self.max_sectors,
                    );
                    self.next_sector = self.next_sector.max(start_sector + sectors_needed);
                }
                return;
            }
            true
        } else {
            false
        };

        // Fast-path O(sectors/64) bitmap probe: skip O(N) `HashTable::retain` completely when zero
        // bits are set in `[start_sector .. new_end)` (drops boot replay from O(N²) to O(N)!).
        let mut did_wrap_overwrite = false;
        if modern_exact && start_sector + sectors_needed <= self.max_sectors {
            let new_end = start_sector + sectors_needed;
            let mut overwrote_prior = false;
            let mut swept_sectors = 0u64;
            if self.has_legacy_zero_overlap
                || !Self::bitmap_range_all_free(
                    &self.pinned_bitmap,
                    start_sector,
                    sectors_needed,
                    self.max_sectors,
                )
            {
                let max_sec = self.max_sectors;
                let bm = &mut self.pinned_bitmap;
                self.index.retain(|e| {
                    let e_secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
                    let e_end = e.start_sector + e_secs;
                    let keep = !(e.start_sector < new_end && start_sector < e_end);
                    if !keep {
                        overwrote_prior = true;
                        swept_sectors += e_secs;
                        Self::clear_sector_range_in_bitmap(bm, e.start_sector, e_secs, max_sec);
                    }
                    keep
                });
            }
            self.reclaimed_sectors += swept_sectors;
            if relocated || overwrote_prior {
                did_wrap_overwrite = true;
                self.wrap_count += 1;
            }
        }
        if start_sector + sectors_needed <= self.max_sectors {
            Self::mark_sector_range_in_bitmap(
                &mut self.pinned_bitmap,
                start_sector,
                sectors_needed,
                self.max_sectors,
            );
            let next = start_sector + sectors_needed;
            self.next_sector = if modern_exact {
                if did_wrap_overwrite {
                    if next >= self.max_sectors {
                        0
                    } else {
                        next
                    }
                } else if next >= self.max_sectors {
                    0
                } else {
                    self.next_sector.max(next)
                }
            } else {
                self.next_sector.max(next)
            };
        }
        if self.index.len() >= self.max_entries || start_sector + sectors_needed > self.max_sectors {
            return;
        }
        if !had_existing || relocated {
            self.physical_bytes_written += sectors_needed * (SECTOR_SIZE as u64);
        }
        if !modern_exact && !self.index.is_empty() {
            self.has_legacy_zero_overlap = true;
        }
        self.index.insert_unique(
            hash64,
            CasIndexEntry {
                blake3_256: ticket.blake3_256,
                start_sector,
                byte_len: byte_len_u64,
                last_repl_term: 0,
                last_repl_epoch: 0,
                last_repl_wrap: 0,
                last_repl_lsn: u64::MAX,
                verified_on_disk: false,
            },
            |e| CasIndexEntry::short_hash(&e.blake3_256),
        );
    }

    /// Hash `payload` with SIMD BLAKE3; if already resident, return its 40-byte `CasTicket` in O(1)
    /// with zero disk writes. When the arena wraps or hits `max_entries`, invokes `collect_live_pins`
    /// (`pass 0` = mark currently hot steps; `pass 1` = evict terminal runs first, then mark) so
    /// unreferenced sectors are safely recycled while live pinned sectors are NEVER overwritten!
    pub fn put_blob_tracked_with_gc<D, F>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        payload: &[u8],
        mut collect_live_pins: F,
    ) -> io::Result<(CasTicket, bool)>
    where
        D: IoDriver,
        F: FnMut(&mut [u64], u64, usize),
    {
        let byte_len_u32 = u32::try_from(payload.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "CAS payload exceeds u32 max length")
        })?;
        let digest = *blake3::hash(payload).as_bytes();
        let hash64 = CasIndexEntry::short_hash(&digest);

        let sectors_needed = payload.len().div_ceil(SECTOR_SIZE).max(1) as u64;
        if let Some((existing_sec, existing_verified)) = self
            .index
            .find(hash64, |e| e.blake3_256 == digest && e.byte_len == payload.len() as u64)
            .map(|e| (e.start_sector, e.verified_on_disk))
        {
            let start_sec_u32 = u32::try_from(existing_sec).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "CAS sector exceeds u32")
            })?;
            let cand_ticket = CasTicket {
                blake3_256: digest,
                byte_len: byte_len_u32,
                start_sector: start_sec_u32,
            };
            if existing_verified || self.verify_ticket_on_disk(driver, pool, &cand_ticket) {
                if !existing_verified {
                    if let Some(entry) = self.index.find_mut(hash64, |e| {
                        e.blake3_256 == digest && e.byte_len == payload.len() as u64
                    }) {
                        entry.verified_on_disk = true;
                    }
                }
                self.dedup_hits += 1;
                return Ok((cand_ticket, false));
            }
            // Stale unverified crash-replayed entry whose physical sector was swept/overwritten:
            // evict it from the index and unpin its range so `payload` is physically persisted!
            if let Ok(found) = self.index.find_entry(hash64, |e| {
                e.blake3_256 == digest && e.byte_len == payload.len() as u64
            }) {
                let _ = found.remove();
            }
            Self::clear_sector_range_in_bitmap(
                &mut self.pinned_bitmap,
                existing_sec,
                sectors_needed,
                self.max_sectors,
            );
        }

        if sectors_needed > self.max_sectors {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "CAS blob larger than entire CAS arena",
            ));
        }

        let start_sector = if self.index.len() < self.max_entries
            && Self::bitmap_range_all_free(
                &self.pinned_bitmap,
                self.next_sector,
                sectors_needed,
                self.max_sectors,
            ) {
            self.next_sector
        } else if self.index.len() < self.max_entries
            && self.next_sector < self.max_sectors
            && Self::find_free_sector_run_no_wrap(
                &self.pinned_bitmap,
                self.next_sector,
                sectors_needed,
                self.max_sectors,
            )
            .is_some()
        {
            Self::find_free_sector_run_no_wrap(
                &self.pinned_bitmap,
                self.next_sector,
                sectors_needed,
                self.max_sectors,
            )
            .unwrap()
        } else {
            let mut found_sec: Option<u64> = None;
            for gc_pass in 0..5usize {
                self.pinned_bitmap.fill(0);
                collect_live_pins(&mut self.pinned_bitmap, self.max_sectors, gc_pass);
                let max_sec = self.max_sectors;
                let bm = &self.pinned_bitmap;
                let mut swept_sectors = 0u64;
                self.index.retain(|e| {
                    let secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
                    let pinned = Self::bitmap_range_all_pinned(bm, e.start_sector, secs, max_sec);
                    if !pinned {
                        swept_sectors += secs;
                    }
                    pinned
                });
                self.reclaimed_sectors += swept_sectors;
                self.wrap_count += 1;

                if self.index.len() < self.max_entries {
                    let cursor = if self.next_sector >= self.max_sectors {
                        0
                    } else {
                        self.next_sector
                    };
                    if let Some(sec) = Self::find_free_sector_run(
                        &self.pinned_bitmap,
                        cursor,
                        sectors_needed,
                        self.max_sectors,
                    ) {
                        found_sec = Some(sec);
                        break;
                    }
                }
            }
            match found_sec {
                Some(sec) => sec,
                None if self.index.len() >= self.max_entries => {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "CAS index pre-allocated capacity reached (all entries pinned)",
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        "CAS arena disk space exhausted (all sectors pinned)",
                    ));
                }
            }
        };

        let start_sec_u32 = u32::try_from(start_sector).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "CAS start_sector exceeds u32")
        })?;
        let byte_offset = start_sector
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "CAS byte offset overflow"))?;
        driver.write_contiguous_blob_fua(
            self.file,
            byte_offset,
            payload,
            self.dma_buf_idx,
            pool,
            0xCA50_0000_0000_0000,
        )?;

        if start_sector > 0 {
            self.saw_nonzero_start_sector = true;
        }
        let new_end = start_sector + sectors_needed;
        let mut overlap_swept = 0u64;
        if self.has_legacy_zero_overlap
            || !Self::bitmap_range_all_free(
                &self.pinned_bitmap,
                start_sector,
                sectors_needed,
                self.max_sectors,
            )
        {
            let max_sec = self.max_sectors;
            let bm = &mut self.pinned_bitmap;
            self.index.retain(|e| {
                let e_secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
                let e_end = e.start_sector + e_secs;
                let keep = !(e.start_sector < new_end && start_sector < e_end);
                if !keep {
                    overlap_swept += e_secs;
                    Self::clear_sector_range_in_bitmap(bm, e.start_sector, e_secs, max_sec);
                }
                keep
            });
        }
        self.reclaimed_sectors += overlap_swept;

        Self::mark_sector_range_in_bitmap(
            &mut self.pinned_bitmap,
            start_sector,
            sectors_needed,
            self.max_sectors,
        );
        self.next_sector = if new_end >= self.max_sectors { 0 } else { new_end };
        self.physical_bytes_written += sectors_needed * (SECTOR_SIZE as u64);
        self.index.insert_unique(
            hash64,
            CasIndexEntry {
                blake3_256: digest,
                start_sector,
                byte_len: payload.len() as u64,
                last_repl_term: 0,
                last_repl_epoch: 0,
                last_repl_wrap: 0,
                last_repl_lsn: u64::MAX,
                verified_on_disk: true,
            },
            |e| CasIndexEntry::short_hash(&e.blake3_256),
        );

        Ok((
            CasTicket {
                blake3_256: digest,
                byte_len: byte_len_u32,
                start_sector: start_sec_u32,
            },
            true,
        ))
    }

    /// Hash `payload` with SIMD BLAKE3; standalone non-wrapping variant (keeps all indexed entries pinned).
    pub fn put_blob_tracked<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        payload: &[u8],
    ) -> io::Result<(CasTicket, bool)> {
        let byte_len_u32 = u32::try_from(payload.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "CAS payload exceeds u32 max length")
        })?;
        let digest = *blake3::hash(payload).as_bytes();
        let hash64 = CasIndexEntry::short_hash(&digest);
        let sectors_needed = payload.len().div_ceil(SECTOR_SIZE).max(1) as u64;

        if let Some((existing_sec, existing_verified)) = self
            .index
            .find(hash64, |e| e.blake3_256 == digest && e.byte_len == payload.len() as u64)
            .map(|e| (e.start_sector, e.verified_on_disk))
        {
            let start_sec_u32 = u32::try_from(existing_sec).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "CAS sector exceeds u32")
            })?;
            let cand_ticket = CasTicket {
                blake3_256: digest,
                byte_len: byte_len_u32,
                start_sector: start_sec_u32,
            };
            if existing_verified || self.verify_ticket_on_disk(driver, pool, &cand_ticket) {
                if !existing_verified {
                    if let Some(entry) = self.index.find_mut(hash64, |e| {
                        e.blake3_256 == digest && e.byte_len == payload.len() as u64
                    }) {
                        entry.verified_on_disk = true;
                    }
                }
                self.dedup_hits += 1;
                return Ok((cand_ticket, false));
            }
            if let Ok(found) = self.index.find_entry(hash64, |e| {
                e.blake3_256 == digest && e.byte_len == payload.len() as u64
            }) {
                let _ = found.remove();
            }
            Self::clear_sector_range_in_bitmap(
                &mut self.pinned_bitmap,
                existing_sec,
                sectors_needed,
                self.max_sectors,
            );
        }

        if self.index.len() >= self.max_entries {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "CAS index pre-allocated capacity reached",
            ));
        }

        if self.next_sector.saturating_add(sectors_needed) > self.max_sectors {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "CAS arena disk space exhausted",
            ));
        }

        let start_sector = self.next_sector;
        let start_sec_u32 = u32::try_from(start_sector).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "CAS start_sector exceeds u32")
        })?;
        let byte_offset = start_sector
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "CAS byte offset overflow"))?;
        driver.write_contiguous_blob_fua(
            self.file,
            byte_offset,
            payload,
            self.dma_buf_idx,
            pool,
            0xCA50_0000_0000_0000,
        )?;

        if start_sector > 0 {
            self.saw_nonzero_start_sector = true;
        }
        let new_end = start_sector + sectors_needed;
        if self.has_legacy_zero_overlap
            || !Self::bitmap_range_all_free(
                &self.pinned_bitmap,
                start_sector,
                sectors_needed,
                self.max_sectors,
            )
        {
            let max_sec = self.max_sectors;
            let bm = &mut self.pinned_bitmap;
            self.index.retain(|e| {
                let e_secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
                let e_end = e.start_sector + e_secs;
                let keep = !(e.start_sector < new_end && start_sector < e_end);
                if !keep {
                    Self::clear_sector_range_in_bitmap(bm, e.start_sector, e_secs, max_sec);
                }
                keep
            });
        }
        Self::mark_sector_range_in_bitmap(
            &mut self.pinned_bitmap,
            start_sector,
            sectors_needed,
            self.max_sectors,
        );
        self.next_sector += sectors_needed;
        self.physical_bytes_written += sectors_needed * (SECTOR_SIZE as u64);
        self.index.insert_unique(
            hash64,
            CasIndexEntry {
                blake3_256: digest,
                start_sector,
                byte_len: payload.len() as u64,
                last_repl_term: 0,
                last_repl_epoch: 0,
                last_repl_wrap: 0,
                last_repl_lsn: u64::MAX,
                verified_on_disk: true,
            },
            |e| CasIndexEntry::short_hash(&e.blake3_256),
        );

        Ok((
            CasTicket {
                blake3_256: digest,
                byte_len: byte_len_u32,
                start_sector: start_sec_u32,
            },
            true,
        ))
    }

    /// Hash `payload` with SIMD BLAKE3; wraps & recycles unpinned CAS sectors while keeping
    /// every `CasTicket` in `extra_pins` pinned across all GC passes!
    pub fn put_blob_tracked_with_pins<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        payload: &[u8],
        extra_pins: &[CasTicket],
    ) -> io::Result<(CasTicket, bool)> {
        self.put_blob_tracked_with_gc(driver, pool, payload, |bitmap, max_sectors, _gc_pass| {
            for ep in extra_pins {
                let secs = (ep.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                Self::mark_sector_range_in_bitmap(
                    bitmap,
                    ep.start_sector as u64,
                    secs,
                    max_sectors,
                );
            }
        })
    }

    pub fn put_blob<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        payload: &[u8],
    ) -> io::Result<CasTicket> {
        self.put_blob_tracked(driver, pool, payload).map(|(t, _)| t)
    }

    /// Alias for `write_replicated_blob`: persist a replicated CAS blob onto a Follower at the
    /// exact `ticket.start_sector` offset chosen by the Leader, evicting overwritten index entries
    /// and tracking `reclaimed_sectors` + `wrap_count` on wrap.
    #[inline]
    pub fn put_blob_at_ticket<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        ticket: CasTicket,
        payload: &[u8],
    ) -> io::Result<()> {
        self.write_replicated_blob(driver, pool, ticket, payload)
    }

    /// Persist a replicated CAS blob onto a Follower at the exact `ticket.start_sector` offset
    /// chosen by the Leader, verifying its BLAKE3 digest before writing!
    pub fn write_replicated_blob<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        ticket: CasTicket,
        payload: &[u8],
    ) -> io::Result<()> {
        if payload.len() != ticket.byte_len as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replicated CAS payload length mismatch",
            ));
        }
        let actual = *blake3::hash(payload).as_bytes();
        if actual != ticket.blake3_256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "replicated CAS BLAKE3 mismatch",
            ));
        }
        let hash64_pre = CasIndexEntry::short_hash(&ticket.blake3_256);
        if self
            .index
            .find(hash64_pre, |e| {
                e.verified_on_disk
                    && e.blake3_256 == ticket.blake3_256
                    && e.byte_len == ticket.byte_len as u64
                    && e.start_sector == ticket.start_sector as u64
            })
            .is_some()
        {
            self.dedup_hits += 1;
            return Ok(());
        }
        let start_sector = ticket.start_sector as u64;
        let sectors_needed = payload.len().div_ceil(SECTOR_SIZE).max(1) as u64;
        let Some(new_end) = start_sector.checked_add(sectors_needed) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replicated CAS sector range overflow",
            ));
        };
        if new_end > self.max_sectors {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "replicated CAS sector out of bounds",
            ));
        }
        let byte_offset = start_sector
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "CAS byte offset overflow"))?;
        driver.write_contiguous_blob_fua(
            self.file,
            byte_offset,
            payload,
            self.dma_buf_idx,
            pool,
            0xCA51_0000_0000_0000,
        )?;
        let byte_len_u64 = ticket.byte_len as u64;
        let had_nonzero_before = self.saw_nonzero_start_sector;
        if start_sector > 0 {
            self.saw_nonzero_start_sector = true;
        }
        let mut overwrote_prior = false;
        let mut swept_sectors = 0u64;
        if let Ok(found) = self.index.find_entry(hash64_pre, |e| {
            e.blake3_256 == ticket.blake3_256 && e.byte_len == byte_len_u64
        }) {
            let (old_entry, _) = found.remove();
            let e_secs = old_entry.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
            overwrote_prior = true;
            swept_sectors += e_secs;
            Self::clear_sector_range_in_bitmap(
                &mut self.pinned_bitmap,
                old_entry.start_sector,
                e_secs,
                self.max_sectors,
            );
        }
        if self.has_legacy_zero_overlap
            || !Self::bitmap_range_all_free(
                &self.pinned_bitmap,
                start_sector,
                sectors_needed,
                self.max_sectors,
            )
        {
            let max_sec = self.max_sectors;
            let bm = &mut self.pinned_bitmap;
            self.index.retain(|e| {
                let e_secs = e.byte_len.div_ceil(SECTOR_SIZE as u64).max(1);
                let e_end = e.start_sector + e_secs;
                let keep = !(e.start_sector < new_end && start_sector < e_end);
                if !keep {
                    overwrote_prior = true;
                    swept_sectors += e_secs;
                    Self::clear_sector_range_in_bitmap(bm, e.start_sector, e_secs, max_sec);
                }
                keep
            });
        }
        self.reclaimed_sectors += swept_sectors;
        let wrapped_after_full = had_nonzero_before
            && start_sector < self.next_sector
            && self.physical_bytes_written
                >= self.max_sectors.saturating_mul(SECTOR_SIZE as u64);
        if overwrote_prior || wrapped_after_full {
            self.wrap_count += 1;
        }
        if self.index.len() >= self.max_entries {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "replicated CAS index capacity exhausted",
            ));
        }
        Self::mark_sector_range_in_bitmap(
            &mut self.pinned_bitmap,
            start_sector,
            sectors_needed,
            self.max_sectors,
        );
        self.next_sector = if overwrote_prior || wrapped_after_full {
            if new_end >= self.max_sectors {
                0
            } else {
                new_end
            }
        } else if new_end >= self.max_sectors {
            0
        } else {
            self.next_sector.max(new_end)
        };
        self.physical_bytes_written += sectors_needed * (SECTOR_SIZE as u64);
        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        self.index.insert_unique(
            hash64,
            CasIndexEntry {
                blake3_256: ticket.blake3_256,
                start_sector,
                byte_len: byte_len_u64,
                last_repl_term: 0,
                last_repl_epoch: 0,
                last_repl_wrap: 0,
                last_repl_lsn: u64::MAX,
                verified_on_disk: true,
            },
            |e| CasIndexEntry::short_hash(&e.blake3_256),
        );
        Ok(())
    }

    /// Advance `self.next_sector` past all non-zero physical sectors in `.flux.cas` at boot so
    /// legacy stores (whose 40-byte `CasTicket`s encoded `u64` length with upper 32 bits == 0,
    /// i.e. `start_sector == 0`) NEVER have their nonzero-offset blobs overwritten by new writes!
    pub fn scan_occupied_tail<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
    ) -> io::Result<()> {
        if self.saw_nonzero_start_sector || self.index.is_empty() {
            return Ok(());
        }
        const CHUNK_SECTORS: u64 = 64;
        const MAX_LEGACY_SCAN_SECTORS: u64 = 2048;
        let scan_limit = self.max_sectors.min(MAX_LEGACY_SCAN_SECTORS);
        let mut chunk_buf = vec![0u8; (CHUNK_SECTORS as usize) * SECTOR_SIZE];
        let mut zero_run = 0u32;
        let mut highest_nonzero_end = self.next_sector.min(scan_limit);
        let mut sec = self.next_sector;
        'scan: while sec < scan_limit {
            let batch_secs = CHUNK_SECTORS.min(scan_limit - sec);
            let batch_bytes = (batch_secs as usize) * SECTOR_SIZE;
            let byte_off = sec.checked_mul(SECTOR_SIZE as u64).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "CAS scan byte offset overflow")
            })?;
            if driver
                .read_contiguous_blob(
                    self.file,
                    byte_off,
                    &mut chunk_buf[..batch_bytes],
                    self.dma_buf_idx,
                    pool,
                )
                .is_ok()
            {
                for i in 0..(batch_secs as usize) {
                    let cur = sec + (i as u64);
                    let page = &chunk_buf[i * SECTOR_SIZE..(i + 1) * SECTOR_SIZE];
                    if page.iter().any(|&b| b != 0) {
                        highest_nonzero_end = highest_nonzero_end.max(cur + 1);
                        zero_run = 0;
                    } else {
                        zero_run += 1;
                        if cur >= highest_nonzero_end && zero_run >= 16 {
                            break 'scan;
                        }
                    }
                }
                sec += batch_secs;
            } else {
                let expected_ud = 0xCA5E_0000_0000_0000 | (sec & 0xFFFF_FFFF);
                driver.submit_read_sector(
                    self.file,
                    byte_off,
                    self.dma_buf_idx,
                    pool,
                    expected_ud,
                )?;
                let Ok(cqe) =
                    driver.flush_and_reap_tagged(expected_ud, "CAS scan sector read failed")
                else {
                    break;
                };
                if cqe.result != (SECTOR_SIZE as i32) {
                    break;
                }
                let page = &pool.page(self.dma_buf_idx).bytes;
                if page.iter().any(|&b| b != 0) {
                    highest_nonzero_end = highest_nonzero_end.max(sec + 1);
                    zero_run = 0;
                } else {
                    zero_run += 1;
                    if sec >= highest_nonzero_end && zero_run >= 16 {
                        break;
                    }
                }
                sec += 1;
            }
        }
        if highest_nonzero_end > 0 {
            Self::mark_sector_range_in_bitmap(
                &mut self.pinned_bitmap,
                0,
                highest_nonzero_end,
                self.max_sectors,
            );
        }
        self.next_sector = self.next_sector.max(highest_nonzero_end);
        Ok(())
    }

    fn try_read_at_sector<D: IoDriver>(
        &self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        start_sector: u64,
        sectors_needed: u64,
        out_buf: &mut [u8],
    ) -> io::Result<()> {
        if start_sector.saturating_add(sectors_needed) > self.max_sectors {
            return Err(io::Error::new(io::ErrorKind::NotFound, "CAS blob out of bounds"));
        }
        let byte_offset = start_sector
            .checked_mul(SECTOR_SIZE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "CAS byte offset overflow"))?;
        driver.read_contiguous_blob(
            self.file,
            byte_offset,
            out_buf,
            self.dma_buf_idx,
            pool,
        )
    }

    /// Read and cryptographically verify a blob into caller-supplied `out_buf` (`out_buf.len() == ticket.byte_len`).
    /// Transparently resolves and re-indexes legacy `[blake3:32, byte_len:u64]` tickets (`start_sector == 0`)
    /// by scanning physical CAS sectors via BLAKE3 verification!
    pub fn get_blob_into<D: IoDriver>(
        &mut self,
        driver: &mut D,
        pool: &mut DmaBufferPool,
        ticket: &CasTicket,
        out_buf: &mut [u8],
    ) -> io::Result<()> {
        if out_buf.len() != ticket.byte_len as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CAS output buffer length mismatch",
            ));
        }

        let hash64 = CasIndexEntry::short_hash(&ticket.blake3_256);
        let start_sector = self
            .index
            .find(hash64, |e| {
                e.blake3_256 == ticket.blake3_256 && e.byte_len == ticket.byte_len as u64
            })
            .map(|e| e.start_sector)
            .unwrap_or(ticket.start_sector as u64);

        let sectors_needed = out_buf.len().div_ceil(SECTOR_SIZE).max(1) as u64;
        if self
            .try_read_at_sector(driver, pool, start_sector, sectors_needed, out_buf)
            .is_ok()
            && *blake3::hash(out_buf).as_bytes() == ticket.blake3_256
        {
            if let Some(existing) = self.index.find_mut(hash64, |e| {
                e.blake3_256 == ticket.blake3_256
                    && e.byte_len == ticket.byte_len as u64
                    && e.start_sector == start_sector
            }) {
                existing.verified_on_disk = true;
            }
            return Ok(());
        }

        // Legacy `CasTicket` migration path (`[blake3:32, byte_len:u64]` had `start_sector == 0`
        // for all `< 4 GiB` blobs before arena wrap): scan bounded prefix for exact BLAKE3 match.
        // Modern tickets (`start_sector != 0`) or wrapped arenas (`wrap_count > 0`) return `Err`
        // in O(1) when a historical unpinned sector has been reclaimed!
        if ticket.start_sector == 0 && self.wrap_count == 0 {
            let max_probe = self
                .next_sector
                .clamp(64, 2048)
                .min(self.max_sectors.saturating_sub(sectors_needed) + 1);
            for cand_sec in 0..max_probe {
                if cand_sec == start_sector {
                    continue;
                }
                if self
                    .try_read_at_sector(driver, pool, cand_sec, sectors_needed, out_buf)
                    .is_ok()
                    && *blake3::hash(out_buf).as_bytes() == ticket.blake3_256
                {
                    self.next_sector = self.next_sector.max(cand_sec + sectors_needed);
                    Self::mark_sector_range_in_bitmap(
                        &mut self.pinned_bitmap,
                        cand_sec,
                        sectors_needed,
                        self.max_sectors,
                    );
                    if let Some(existing) = self.index.find_mut(hash64, |e| {
                        e.blake3_256 == ticket.blake3_256 && e.byte_len == ticket.byte_len as u64
                    }) {
                        existing.start_sector = cand_sec;
                        existing.verified_on_disk = true;
                    } else if self.index.len() < self.max_entries {
                        self.index.insert_unique(
                            hash64,
                            CasIndexEntry {
                                blake3_256: ticket.blake3_256,
                                start_sector: cand_sec,
                                byte_len: ticket.byte_len as u64,
                                last_repl_term: 0,
                                last_repl_epoch: 0,
                                last_repl_wrap: 0,
                                last_repl_lsn: u64::MAX,
                                verified_on_disk: true,
                            },
                            |e| CasIndexEntry::short_hash(&e.blake3_256),
                        );
                    }
                    return Ok(());
                }
            }
        }

        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "CAS BLAKE3 verification failed (silent disk corruption or missing blob)",
        ))
    }
}

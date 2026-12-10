//! 4 KiB DMA-aligned `WalSector4K` layout, 64-byte `WalSectorHeader`, `xxh3_128` hash-chaining,
//! and strict single-sector record frame packing (`<= 2048B` inline payload ceiling).

use flux_io::SECTOR_SIZE;
use std::mem::{align_of, size_of};
use xxhash_rust::xxh3::{xxh3_128, xxh3_128_with_seed};

/// ASCII `"FLUX"` (`0x464C_5558`).
pub const FLUX_WAL_MAGIC: u32 = 0x464C_5558;
/// Bytes available for packed transition records inside every 4 KiB sector (`4096 - 64`).
pub const WAL_BODY_BYTES: usize = SECTOR_SIZE - 64;
/// Maximum inline payload per transition record. Anything larger goes to `Blake3CasArena` as a
/// 40-byte `CasTicket`, guaranteeing no record ever spans two 4 KiB NVMe sectors.
pub const MAX_INLINE_PAYLOAD_BYTES: usize = 2048;

pub const SECTOR_FLAG_SEGMENT_START: u32 = 1 << 0;
pub const SECTOR_FLAG_SEGMENT_SEAL: u32 = 1 << 1;
pub const SECTOR_FLAG_SNAPSHOT_ANCHOR: u32 = 1 << 2;

/// Bits 24..32 of `flags` hold the writer's durability watermark at the moment it sealed the
/// sector: one more than the number of sectors directly before this one that it did not yet know
/// to be durable (`0` means "not recorded", as in sectors written before this field existed).
///
/// Sectors are submitted through a pipeline, so after a crash or a failed write a damaged
/// sector can be followed by intact ones. Recovery uses this watermark to tell the two cases
/// apart: if no later sector attests that the damaged one had been durable, nothing from the
/// damaged sector onward was ever acknowledged and the log simply ends there.
pub const SECTOR_FLAG_DURABLE_GAP_SHIFT: u32 = 24;
pub const SECTOR_FLAG_DURABLE_GAP_MASK: u32 = 0xFF << SECTOR_FLAG_DURABLE_GAP_SHIFT;
const DURABLE_GAP_MAX: u64 = 254;

/// Encodes "the `gap` sectors before this one were not yet known durable" into `flags` bits.
/// A gap too large to represent is recorded as the largest one, which only makes recovery more
/// conservative (it then attests less).
#[inline]
pub fn encode_durable_gap(gap: u64) -> u32 {
    ((gap.min(DURABLE_GAP_MAX) + 1) as u32) << SECTOR_FLAG_DURABLE_GAP_SHIFT
}

/// The lowest LSN that the writer of the sector at `lsn` did not yet know to be durable, or
/// `None` when the sector carries no watermark. Every LSN below the returned one was durable.
#[inline]
pub fn first_unconfirmed_lsn(lsn: u64, flags: u32) -> Option<u64> {
    let raw = ((flags & SECTOR_FLAG_DURABLE_GAP_MASK) >> SECTOR_FLAG_DURABLE_GAP_SHIFT) as u64;
    if raw == 0 {
        return None;
    }
    let gap = raw - 1;
    if gap >= DURABLE_GAP_MAX {
        // Saturated: the true gap may be larger, so this sector attests nothing.
        return Some(0);
    }
    Some(lsn.saturating_sub(gap))
}

/// Exact 64-byte (1 CPU cache line) header prefixing every 4 KiB NVMe WAL sector.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalSectorHeader {
    /// 0..16: `xxh3_128` over bytes `16..4096` seeded with `cluster_id`.
    pub checksum_xxh3: u128,
    /// 16..32: Cryptographic/hash-chain link to `LSN - 1` (or genesis seed on sector 0).
    pub prev_sector_mac: u128,
    /// 32..40: Strictly monotonic per-shard Log Sequence Number (1 sector = 1 LSN).
    pub lsn: u64,
    /// 40..48: Consensus view / term epoch.
    pub consensus_term: u64,
    /// 48..52: Owning virtual shard identifier.
    pub shard_id: u32,
    /// 52..54: Packed record bytes in `body` (`0..=4032`); remainder zero-padded.
    pub valid_bytes: u16,
    /// 54..56: Number of fused state-transition frames packed in `body`.
    pub record_count: u16,
    /// 56..60: Bitflags (`SECTOR_FLAG_*`).
    pub flags: u32,
    /// 60..64: `0x464C_5558` (`"FLUX"`).
    pub magic: u32,
}

const _: () = assert!(size_of::<WalSectorHeader>() == 64);
const _: () = assert!(align_of::<WalSectorHeader>() == 64);

/// Physical 4 KiB DMA-aligned unit submitted via `IORING_OP_WRITE_FIXED | RWF_DSYNC`
/// and replicated verbatim over `IORING_OP_SEND_ZC`.
#[repr(C, align(4096))]
#[derive(Clone, Copy)]
pub struct WalSector4K {
    pub header: WalSectorHeader,
    pub body: [u8; WAL_BODY_BYTES],
}

const _: () = assert!(size_of::<WalSector4K>() == SECTOR_SIZE);
const _: () = assert!(align_of::<WalSector4K>() == SECTOR_SIZE);

/// 16-byte header prefixing each packed record inside `WalSector4K::body` (8-byte aligned).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordFrameHeader {
    pub record_kind: u16,
    pub flags: u16,
    pub payload_len: u32,
    pub sequence: u64,
}

pub const RECORD_HEADER_BYTES: usize = size_of::<RecordFrameHeader>();
const _: () = assert!(RECORD_HEADER_BYTES == 16);

/// Compute the deterministic genesis `prev_sector_mac` anchor for `(cluster_id, shard_id, segment_id, epoch)`.
///
/// Seeding sector 0 with `segment_epoch` ensures recycled 1 GiB segment files never replay stale
/// `"FLUX"` sectors from prior epochs without needing expensive zero-fills.
#[inline]
pub fn compute_segment_genesis_mac(
    cluster_id: u64,
    shard_id: u32,
    segment_id: u32,
    segment_epoch: u64,
) -> u128 {
    let mut buf = [0u8; 28];
    buf[0..4].copy_from_slice(&FLUX_WAL_MAGIC.to_le_bytes());
    buf[4..12].copy_from_slice(&cluster_id.to_le_bytes());
    buf[12..16].copy_from_slice(&shard_id.to_le_bytes());
    buf[16..20].copy_from_slice(&segment_id.to_le_bytes());
    buf[20..28].copy_from_slice(&segment_epoch.to_le_bytes());
    xxh3_128(&buf)
}

/// Encode `header` (excluding `checksum_xxh3` at `0..16`) into `raw[16..64]`, compute `xxh3_128`
/// over `raw[16..4096]` with `cluster_id` seed, write `checksum_xxh3` into `raw[0..16]`,
/// and return the computed 128-bit sector MAC.
#[inline]
pub fn seal_raw_sector_in_place(
    raw: &mut [u8; SECTOR_SIZE],
    mut header: WalSectorHeader,
    cluster_id: u64,
) -> u128 {
    debug_assert!(header.valid_bytes as usize <= WAL_BODY_BYTES);
    header.magic = FLUX_WAL_MAGIC;

    // Zero any trailing slack bytes in `body[valid_bytes..4032]` for deterministic hashing.
    let valid_end = 64 + (header.valid_bytes as usize);
    if valid_end < SECTOR_SIZE {
        raw[valid_end..SECTOR_SIZE].fill(0);
    }

    raw[16..32].copy_from_slice(&header.prev_sector_mac.to_le_bytes());
    raw[32..40].copy_from_slice(&header.lsn.to_le_bytes());
    raw[40..48].copy_from_slice(&header.consensus_term.to_le_bytes());
    raw[48..52].copy_from_slice(&header.shard_id.to_le_bytes());
    raw[52..54].copy_from_slice(&header.valid_bytes.to_le_bytes());
    raw[54..56].copy_from_slice(&header.record_count.to_le_bytes());
    raw[56..60].copy_from_slice(&header.flags.to_le_bytes());
    raw[60..64].copy_from_slice(&header.magic.to_le_bytes());

    let checksum = xxh3_128_with_seed(&raw[16..SECTOR_SIZE], cluster_id);
    raw[0..16].copy_from_slice(&checksum.to_le_bytes());
    checksum
}

/// Sector validation failure reason during crash recovery or replication ingress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SectorVerifyError {
    /// Completely zeroed sector (unwritten pre-allocated tail).
    UnwrittenZeroSector,
    /// `magic != FLUX_WAL_MAGIC`.
    BadMagic(u32),
    /// `checksum_xxh3` mismatch (torn sector write or silent NAND bit-rot).
    ChecksumMismatch { expected: u128, actual: u128 },
    /// `shard_id` belongs to a different shard.
    WrongShard { expected: u32, actual: u32 },
    /// `valid_bytes > 4032` or malformed frame bounds inside `body`.
    MalformedBounds,
    /// `prev_sector_mac` or `lsn` broke the hash chain (stale recycled epoch sector or dropped write).
    ChainMismatch {
        expected_lsn: u64,
        actual_lsn: u64,
        expected_prev_mac: u128,
        actual_prev_mac: u128,
    },
}

/// Decode and cryptographically verify `raw` solely for self-integrity (`magic`, `shard_id`,
/// `valid_bytes`, and `xxh3_128` checksum), without checking `prev_sector_mac` yet.
#[inline]
pub fn decode_and_verify_sector_self(
    raw: &[u8; SECTOR_SIZE],
    cluster_id: u64,
    expected_shard_id: u32,
) -> Result<WalSectorHeader, SectorVerifyError> {
    let magic = u32::from_le_bytes(raw[60..64].try_into().unwrap());
    if magic == 0 && raw.iter().all(|&b| b == 0) {
        return Err(SectorVerifyError::UnwrittenZeroSector);
    }
    if magic != FLUX_WAL_MAGIC {
        return Err(SectorVerifyError::BadMagic(magic));
    }

    let stored_checksum = u128::from_le_bytes(raw[0..16].try_into().unwrap());
    let computed_checksum = xxh3_128_with_seed(&raw[16..SECTOR_SIZE], cluster_id);
    if stored_checksum != computed_checksum {
        return Err(SectorVerifyError::ChecksumMismatch {
            expected: computed_checksum,
            actual: stored_checksum,
        });
    }

    let prev_sector_mac = u128::from_le_bytes(raw[16..32].try_into().unwrap());
    let lsn = u64::from_le_bytes(raw[32..40].try_into().unwrap());
    let consensus_term = u64::from_le_bytes(raw[40..48].try_into().unwrap());
    let shard_id = u32::from_le_bytes(raw[48..52].try_into().unwrap());
    let valid_bytes = u16::from_le_bytes(raw[52..54].try_into().unwrap());
    let record_count = u16::from_le_bytes(raw[54..56].try_into().unwrap());
    let flags = u32::from_le_bytes(raw[56..60].try_into().unwrap());

    if shard_id != expected_shard_id {
        return Err(SectorVerifyError::WrongShard {
            expected: expected_shard_id,
            actual: shard_id,
        });
    }
    if (valid_bytes as usize) > WAL_BODY_BYTES {
        return Err(SectorVerifyError::MalformedBounds);
    }

    Ok(WalSectorHeader {
        checksum_xxh3: stored_checksum,
        prev_sector_mac,
        lsn,
        consensus_term,
        shard_id,
        valid_bytes,
        record_count,
        flags,
        magic,
    })
}

/// Verify both self-integrity AND strict `(expected_lsn, expected_prev_mac)` hash-chain continuity.
#[inline]
pub fn decode_and_verify_chained_sector(
    raw: &[u8; SECTOR_SIZE],
    cluster_id: u64,
    expected_shard_id: u32,
    expected_lsn: u64,
    expected_prev_mac: u128,
) -> Result<WalSectorHeader, SectorVerifyError> {
    let hdr = decode_and_verify_sector_self(raw, cluster_id, expected_shard_id)?;
    if hdr.lsn != expected_lsn || hdr.prev_sector_mac != expected_prev_mac {
        return Err(SectorVerifyError::ChainMismatch {
            expected_lsn,
            actual_lsn: hdr.lsn,
            expected_prev_mac,
            actual_prev_mac: hdr.prev_sector_mac,
        });
    }
    Ok(hdr)
}

/// Zero-allocation iterator over packed `(RecordFrameHeader, &[u8])` records inside a verified sector.
pub struct SectorRecordIter<'a> {
    body: &'a [u8],
    offset: usize,
    remaining_records: u16,
}

impl<'a> SectorRecordIter<'a> {
    #[inline]
    pub fn new(raw_sector: &'a [u8; SECTOR_SIZE], hdr: &WalSectorHeader) -> Result<Self, SectorVerifyError> {
        let valid = hdr.valid_bytes as usize;
        if valid > WAL_BODY_BYTES {
            return Err(SectorVerifyError::MalformedBounds);
        }
        Ok(Self {
            body: &raw_sector[64..64 + valid],
            offset: 0,
            remaining_records: hdr.record_count,
        })
    }
}

impl<'a> Iterator for SectorRecordIter<'a> {
    type Item = Result<(RecordFrameHeader, &'a [u8]), SectorVerifyError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining_records == 0 {
            return None;
        }
        if self.offset + RECORD_HEADER_BYTES > self.body.len() {
            self.remaining_records = 0;
            return Some(Err(SectorVerifyError::MalformedBounds));
        }

        let h_slice = &self.body[self.offset..self.offset + RECORD_HEADER_BYTES];
        let hdr = RecordFrameHeader {
            record_kind: u16::from_le_bytes(h_slice[0..2].try_into().unwrap()),
            flags: u16::from_le_bytes(h_slice[2..4].try_into().unwrap()),
            payload_len: u32::from_le_bytes(h_slice[4..8].try_into().unwrap()),
            sequence: u64::from_le_bytes(h_slice[8..16].try_into().unwrap()),
        };

        let payload_start = self.offset + RECORD_HEADER_BYTES;
        let payload_end = payload_start.saturating_add(hdr.payload_len as usize);
        if payload_end > self.body.len() {
            self.remaining_records = 0;
            return Some(Err(SectorVerifyError::MalformedBounds));
        }

        let payload = &self.body[payload_start..payload_end];
        self.offset = payload_end.next_multiple_of(8).min(self.body.len());
        self.remaining_records -= 1;
        Some(Ok((hdr, payload)))
    }
}

/// Helper to pack a single record into a staging sector's `raw[64..4096]` buffer at `cursor`.
/// Returns the updated `cursor` (`valid_bytes`) or `None` if insufficient space remains in this 4 KiB sector.
#[inline]
pub fn pack_record_into_sector_body(
    raw_sector: &mut [u8; SECTOR_SIZE],
    cursor: u16,
    frame: RecordFrameHeader,
    payload: &[u8],
) -> Option<u16> {
    assert_eq!(frame.payload_len as usize, payload.len());
    assert!(
        payload.len() <= MAX_INLINE_PAYLOAD_BYTES,
        "Inline WAL payload {} exceeds {}B ceiling; route via Blake3CasArena!",
        payload.len(),
        MAX_INLINE_PAYLOAD_BYTES
    );

    let start = (cursor as usize).next_multiple_of(8);
    let needed_end = start + RECORD_HEADER_BYTES + payload.len();
    if needed_end > WAL_BODY_BYTES {
        return None;
    }

    // Zero alignment padding between previous record and `start`.
    if start > cursor as usize {
        raw_sector[64 + (cursor as usize)..64 + start].fill(0);
    }

    let dst = &mut raw_sector[64 + start..64 + needed_end];
    dst[0..2].copy_from_slice(&frame.record_kind.to_le_bytes());
    dst[2..4].copy_from_slice(&frame.flags.to_le_bytes());
    dst[4..8].copy_from_slice(&frame.payload_len.to_le_bytes());
    dst[8..16].copy_from_slice(&frame.sequence.to_le_bytes());
    dst[16..16 + payload.len()].copy_from_slice(payload);

    Some(needed_end as u16)
}

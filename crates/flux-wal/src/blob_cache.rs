//! In-memory copies of verified arena blobs.
//!
//! The arena file is read with direct I/O, so nothing below the arena remembers a blob once it
//! has been read: replaying a history costs a device read per payload, every time it is
//! replayed. This cache keeps recently used blobs in one ring of memory reserved at boot.
//! Blobs are immutable and named by their digest, so a cached copy is never stale; whether a
//! blob may still be read at all stays the arena's decision.
//!
//! Nothing here allocates after construction.

use hashbrown::HashTable;
use std::collections::VecDeque;

/// A blob larger than this share of the ring is not cached: it would push out everything else.
const MAX_BLOB_SHARE: usize = 4;
/// The index is sized for blobs of this many bytes on average. Smaller blobs than that fill the
/// index before the ring, and the oldest then leave early.
const INDEX_BYTES_PER_ENTRY: usize = 1024;

#[derive(Clone, Copy)]
struct Entry {
    digest: [u8; 32],
    /// Where the blob starts in the sequence of all bytes ever written to the ring.
    start: u64,
    len: u32,
}

#[inline]
fn short_hash(digest: &[u8; 32]) -> u64 {
    // A cryptographic digest is uniformly distributed already.
    u64::from_le_bytes(digest[0..8].try_into().unwrap())
}

pub(crate) struct BlobReadCache {
    ring: Box<[u8]>,
    /// Bytes ever written, padding included; `head % ring.len()` is the write position.
    head: u64,
    /// One record per write, oldest first, as `(short hash, start)`. A blob written again
    /// leaves its earlier record behind; that record no longer matches the index and is
    /// dropped when its turn comes.
    order: VecDeque<(u64, u64)>,
    index: HashTable<Entry>,
    max_records: usize,
    hits: u64,
    misses: u64,
}

impl BlobReadCache {
    pub(crate) fn disabled() -> Self {
        Self::with_budget(0)
    }

    pub(crate) fn with_budget(budget_bytes: usize) -> Self {
        let max_records = if budget_bytes == 0 {
            0
        } else {
            (budget_bytes / INDEX_BYTES_PER_ENTRY).max(16)
        };
        Self {
            ring: vec![0u8; budget_bytes].into_boxed_slice(),
            head: 0,
            order: VecDeque::with_capacity(max_records),
            index: HashTable::with_capacity(max_records * 2),
            max_records,
            hits: 0,
            misses: 0,
        }
    }

    #[inline]
    pub(crate) fn budget_bytes(&self) -> usize {
        self.ring.len()
    }

    #[inline]
    pub(crate) fn hits(&self) -> u64 {
        self.hits
    }

    #[inline]
    pub(crate) fn misses(&self) -> u64 {
        self.misses
    }

    pub(crate) fn clear(&mut self) {
        self.index.clear();
        self.order.clear();
        self.head = 0;
    }

    /// Copies the blob into `out` if it is held. `out` must have the blob's exact length.
    pub(crate) fn read_into(&mut self, digest: &[u8; 32], out: &mut [u8]) -> bool {
        let found = self
            .index
            .find(short_hash(digest), |e| e.digest == *digest && e.len as usize == out.len())
            .copied();
        let Some(entry) = found else {
            self.misses += 1;
            return false;
        };
        let pos = (entry.start % self.ring.len() as u64) as usize;
        out.copy_from_slice(&self.ring[pos..pos + out.len()]);
        self.hits += 1;
        // A blob that is still being read moves to the front once it has aged into the older
        // half, so the ring takes back the blobs nobody reads rather than the ones in use.
        if self.head - entry.start > (self.ring.len() / 2) as u64 {
            self.insert(digest, out);
        }
        true
    }

    /// Stores a copy of a blob whose bytes are known to match `digest`.
    pub(crate) fn insert(&mut self, digest: &[u8; 32], bytes: &[u8]) {
        let ring_len = self.ring.len();
        if bytes.is_empty() || bytes.len() > ring_len / MAX_BLOB_SHARE {
            return;
        }
        // A blob is stored in one piece: one that would run past the end starts at the front.
        let mut pos = (self.head % ring_len as u64) as usize;
        if pos + bytes.len() > ring_len {
            self.head += (ring_len - pos) as u64;
            pos = 0;
        }
        let start = self.head;
        let end = start + bytes.len() as u64;
        while let Some(&(_, oldest_start)) = self.order.front() {
            if oldest_start + ring_len as u64 >= end && self.order.len() < self.max_records {
                break;
            }
            self.drop_oldest_record();
        }
        self.ring[pos..pos + bytes.len()].copy_from_slice(bytes);
        self.head = end;

        let short = short_hash(digest);
        let len = bytes.len() as u32;
        match self.index.find_mut(short, |e| e.digest == *digest) {
            Some(entry) => {
                entry.start = start;
                entry.len = len;
            }
            None => {
                self.index.insert_unique(
                    short,
                    Entry {
                        digest: *digest,
                        start,
                        len,
                    },
                    |e| short_hash(&e.digest),
                );
            }
        }
        self.order.push_back((short, start));
    }

    fn drop_oldest_record(&mut self) {
        let Some((short, start)) = self.order.pop_front() else {
            return;
        };
        if let Ok(current) = self.index.find_entry(short, |e| e.start == start) {
            let _ = current.remove();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flux_io::ZeroAllocScope;

    fn digest_of(bytes: &[u8]) -> [u8; 32] {
        *blake3::hash(bytes).as_bytes()
    }

    fn blob(tag: u32, len: usize) -> Vec<u8> {
        tag.to_le_bytes().iter().copied().cycle().take(len).collect()
    }

    fn holds(cache: &mut BlobReadCache, bytes: &[u8]) -> bool {
        let mut out = vec![0u8; bytes.len()];
        let hit = cache.read_into(&digest_of(bytes), &mut out);
        assert!(!hit || out == bytes, "a cached blob must come back unchanged");
        hit
    }

    #[test]
    fn a_disabled_cache_holds_nothing() {
        let mut cache = BlobReadCache::disabled();
        let payload = blob(1, 4096);
        cache.insert(&digest_of(&payload), &payload);
        assert!(!holds(&mut cache, &payload));
    }

    #[test]
    fn a_blob_is_returned_until_newer_blobs_take_its_place() {
        let mut cache = BlobReadCache::with_budget(64 * 1024);
        let first = blob(1, 8 * 1024);
        cache.insert(&digest_of(&first), &first);
        assert!(holds(&mut cache, &first));

        for tag in 2..=9 {
            let other = blob(tag, 8 * 1024);
            cache.insert(&digest_of(&other), &other);
        }
        assert!(!holds(&mut cache, &first), "the ring was filled once over after it");
        assert!(holds(&mut cache, &blob(9, 8 * 1024)));
    }

    #[test]
    fn a_blob_that_is_still_read_outlives_blobs_that_are_not() {
        let mut cache = BlobReadCache::with_budget(64 * 1024);
        let hot = blob(1, 8 * 1024);
        cache.insert(&digest_of(&hot), &hot);
        for tag in 2..=40 {
            let cold = blob(tag, 8 * 1024);
            cache.insert(&digest_of(&cold), &cold);
            assert!(holds(&mut cache, &hot), "lost the blob in use after {tag} writes");
        }
    }

    #[test]
    fn a_blob_is_never_split_across_the_end_of_the_ring() {
        let mut cache = BlobReadCache::with_budget(64 * 1024);
        // 12 KiB blobs do not divide the ring, so some of them meet its end.
        for tag in 1..=64 {
            let payload = blob(tag, 12 * 1024);
            cache.insert(&digest_of(&payload), &payload);
            assert!(holds(&mut cache, &payload));
            if tag > 1 {
                holds(&mut cache, &blob(tag - 1, 12 * 1024));
            }
        }
    }

    #[test]
    fn a_blob_too_large_for_its_share_is_not_kept() {
        let mut cache = BlobReadCache::with_budget(64 * 1024);
        let small = blob(1, 4 * 1024);
        cache.insert(&digest_of(&small), &small);
        let huge = blob(2, 17 * 1024);
        cache.insert(&digest_of(&huge), &huge);
        assert!(!holds(&mut cache, &huge));
        assert!(holds(&mut cache, &small), "an oversized blob must not evict anything");
    }

    #[test]
    fn many_small_blobs_stay_within_the_index() {
        let mut cache = BlobReadCache::with_budget(64 * 1024);
        for tag in 0..10_000u32 {
            let payload = blob(tag, 300);
            cache.insert(&digest_of(&payload), &payload);
        }
        assert!(cache.order.len() <= cache.max_records);
        assert!(cache.index.len() <= cache.max_records);
        assert!(holds(&mut cache, &blob(9_999, 300)));
    }

    #[test]
    fn reads_and_writes_do_not_allocate() {
        let mut cache = BlobReadCache::with_budget(256 * 1024);
        let blobs: Vec<Vec<u8>> = (0..200).map(|tag| blob(tag, 300 + (tag as usize % 7) * 1500)).collect();
        let digests: Vec<[u8; 32]> = blobs.iter().map(|b| digest_of(b)).collect();
        let mut out = vec![0u8; 16 * 1024];

        let guard = ZeroAllocScope::enter("blob_read_cache_steady_state");
        for round in 0..20 {
            for (bytes, digest) in blobs.iter().zip(&digests) {
                cache.insert(digest, bytes);
                let probe = &digests[(round * 31) % digests.len()];
                let probe_len = blobs[(round * 31) % digests.len()].len();
                cache.read_into(probe, &mut out[..probe_len]);
            }
        }
        guard.verify();
        assert!(cache.hits() > 0);
    }
}

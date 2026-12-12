//! `flux-wal`: 4 KiB O_DIRECT/FUA `WalSector4K`, `xxh3_128` hash-chain crash recovery,
//! ping-pong `SuperBlock`, double-buffered self-clocking group commit, and `Blake3CasArena`.

#![deny(unsafe_op_in_unsafe_fn)]

mod blob_cache;
pub mod cas;
pub mod sector;
pub mod superblock;
pub mod wal;

pub use cas::{Blake3CasArena, CasTicket};
pub use sector::{
    compute_segment_genesis_mac, decode_and_verify_chained_sector, decode_and_verify_sector_self,
    pack_record_into_sector_body, seal_raw_sector_in_place, RecordFrameHeader, SectorRecordIter,
    SectorVerifyError, WalSector4K, WalSectorHeader, FLUX_WAL_MAGIC, MAX_INLINE_PAYLOAD_BYTES,
    RECORD_HEADER_BYTES, SECTOR_FLAG_SEGMENT_SEAL, SECTOR_FLAG_SEGMENT_START,
    SECTOR_FLAG_SNAPSHOT_ANCHOR, WAL_BODY_BYTES,
};
pub use superblock::{SuperBlockData, SuperBlockStore, SUPERBLOCK_FILE_BYTES, SUPERBLOCK_MAGIC};
pub use wal::{
    decode_wal_write_user_data, encode_wal_write_user_data, MidLogCorruptionHole, SegmentedWal,
    WalAppendError, WalRecoveryReport, WAL_COMPLETION_TAG_MASK, WAL_LSN_LOW_MASK,
    WAL_WRITE_USER_DATA_TAG,
};

#[cfg(test)]
mod tests {
    use super::*;
    use flux_io::{
        DmaBufferPool, FileSlot, FluxCountingAllocator, HugeArena, IoCompletion, IoDriver,
        SimDriver, ZeroAllocScope, SECTOR_SIZE,
    };
    use std::path::PathBuf;
    use std::time::Instant;

    #[global_allocator]
    static GLOBAL: FluxCountingAllocator = FluxCountingAllocator;

    fn boot_sim_wal(seed: u64, num_sectors: u64) -> (HugeArena, DmaBufferPool, SimDriver, SuperBlockStore, SegmentedWal) {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 128);
        let mut sim = SimDriver::new(seed);

        let sb_file = sim
            .open_segment(&PathBuf::from("shard0.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        let wal_file = sim
            .open_segment(&PathBuf::from("shard0.wal"), num_sectors * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let genesis_mac = compute_segment_genesis_mac(0xCAFE_BABE, 0, 0, 1);
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id: 0xCAFE_BABE,
            shard_id: 0,
            voted_for: u32::MAX,
            consensus_term: 1,
            active_segment_id: 0,
            _pad: 0,
            segment_epoch: 1,
            base_lsn: 0,
            anchor_prev_mac: genesis_mac,
            last_log_term: 0,
        };
        let sb = SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        let (wal, report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            num_sectors * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();
        assert_eq!(report.valid_sectors_replayed, 0);
        arena.seal();
        (arena, pool, sim, sb, wal)
    }

    /// A sector write fails while later sectors are already in the write pipeline. The log must
    /// stop sealing, and after a restart the intact sectors behind the failed one must be read
    /// as an unacknowledged tail (clean boot), while damage to a sector that a later sector
    /// attests as durable must still be reported as a mid-log hole.
    #[test]
    fn failed_sector_write_halts_log_and_recovers_as_unacknowledged_tail() {
        let (_arena, mut pool, mut sim, sb, mut wal) = boot_sim_wal(7, 256);
        let payload = [0x5Au8; 64];
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        let reopen = |sim: &mut SimDriver, pool: &mut DmaBufferPool| {
            let wal_file = sim
                .open_segment(&PathBuf::from("shard0.wal"), 256 * (SECTOR_SIZE as u64))
                .unwrap();
            SegmentedWal::open_and_recover(
                sim,
                pool,
                &sb,
                wal_file,
                256 * (SECTOR_SIZE as u64),
                |_, _, _| {},
            )
            .unwrap()
        };

        // Sectors 0 and 1 are written and confirmed durable one at a time.
        for expect_lsn in 0..2u64 {
            wal.append_record(&mut pool, 1, 0, &payload).unwrap();
            assert_eq!(
                wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(),
                Some(expect_lsn)
            );
            assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert_eq!(
                wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(),
                Some(expect_lsn)
            );
        }

        // Sector 2 will fail; sectors 3 and 4 are sealed while it is still in flight.
        let wal_file = sim
            .open_segment(&PathBuf::from("shard0.wal"), 256 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.inject_fault(flux_io::SimFault::IoError {
            file: wal_file,
            sector_idx: 2,
        });
        for expect_lsn in 2..5u64 {
            wal.append_record(&mut pool, 1, 0, &payload).unwrap();
            assert_eq!(
                wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(),
                Some(expect_lsn)
            );
        }
        let reaped = sim.flush_and_reap(3, &mut cqes).unwrap();
        assert_eq!(reaped, 3);
        let mut saw_error = false;
        for cqe in cqes.iter().take(reaped) {
            if wal.on_completion(*cqe, &mut sim, &mut pool).is_err() {
                saw_error = true;
            }
        }
        assert!(saw_error, "the failed sector write must surface as an error");
        assert!(wal.is_write_failed());
        assert_eq!(
            wal.local_durable_lsn(),
            Some(1),
            "nothing at or after the failed sector may count as durable"
        );

        // The log is halted: no further sector may be sealed behind the hole.
        wal.append_record(&mut pool, 1, 0, &payload).unwrap();
        assert!(wal.maybe_seal_and_submit(&mut sim, &mut pool).is_err());
        let _ = wal;

        // Restart: sectors 3 and 4 are intact on disk but were never acknowledged.
        let (wal2, report) = reopen(&mut sim, &mut pool);
        assert_eq!(report.valid_sectors_replayed, 2);
        assert_eq!(
            report.mid_log_corruption_hole, None,
            "sectors left in the pipeline behind a failed write are a tail, not corruption"
        );
        assert_eq!(wal2.next_lsn(), 2, "the log resumes at the failed sector");
        let _ = wal2;

        // Contrast: sector 1 was durable before sector 3 was sealed, and sector 3 says so. Damage
        // to sector 1 is therefore damage to acknowledged data and must still be reported.
        sim.corrupt_sector_byte(wal_file, 1, 200, 0x01);
        let (_wal3, report) = reopen(&mut sim, &mut pool);
        assert_eq!(report.valid_sectors_replayed, 1);
        assert!(
            report.mid_log_corruption_hole.is_some(),
            "damage to a sector a later sector attests as durable is a mid-log hole"
        );
    }

    #[test]
    fn self_clocking_group_commit_zero_alloc_hot_path() {
        let (_arena, mut pool, mut sim, sb, mut wal) = boot_sim_wal(42, 256);

        let guard = ZeroAllocScope::enter("wal_self_clocking_hot_path");
        let payload = [0xABu8; 64];
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // Stage 10 records in Batch 0 and submit Flush 0.
        for _ in 0..10 {
            let lsn = wal.append_record(&mut pool, 1, 0, &payload).unwrap();
            assert_eq!(lsn, 0);
        }
        assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(0));
        assert!(wal.is_flush_in_flight());

        // While Flush 0 is in flight on NVMe, immediately stage 15 records into Batch 1!
        for _ in 0..15 {
            let lsn = wal.append_record(&mut pool, 2, 0, &payload).unwrap();
            assert_eq!(lsn, 1);
        }

        // Reap Flush 0 -> `on_completion` automatically self-clocks & submits Batch 1 (`lsn = 1`)!
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(0));
        assert!(wal.is_flush_in_flight(), "Batch 1 must auto-fire on CQE 0!");

        // Reap Flush 1 -> `local_durable_lsn` advances to 1.
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(1));
        assert_eq!(wal.local_durable_lsn(), Some(1));
        guard.verify();

        // Simulate reboot and verify exact replay of all 25 records across 2 sectors.
        let _ = wal;
        let wal_file = sim
            .open_segment(&PathBuf::from("shard0.wal"), 256 * (SECTOR_SIZE as u64))
            .unwrap();
        let mut replayed_count = 0usize;
        let (_wal2, report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            256 * (SECTOR_SIZE as u64),
            |_lsn, hdr, bytes| {
                assert_eq!(hdr.payload_len, 64);
                assert_eq!(bytes, &payload);
                replayed_count += 1;
            },
        )
        .unwrap();
        assert_eq!(report.valid_sectors_replayed, 2);
        assert_eq!(replayed_count, 25);
        assert_eq!(report.mid_log_corruption_hole, None);
    }

    #[test]
    fn zero_fill_free_segment_recycling_blocks_ghost_replay() {
        let (_arena, mut pool, mut sim, mut sb, mut wal) = boot_sim_wal(777, 32);
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // Fill 20 sectors in Epoch 1 (`lsn = 0..20`).
        for i in 0..20u64 {
            wal.append_record(&mut pool, 1, 0, &i.to_le_bytes()).unwrap();
            wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
            sim.flush_and_reap(1, &mut cqes).unwrap();
            wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap();
        }
        assert_eq!(wal.local_durable_lsn(), Some(19));

        // Recycle the same segment file for Epoch 2 WITHOUT zeroing sectors 0..20!
        wal.recycle_segment_zero_fill_free(&mut sim, &mut pool, &mut sb, 1)
            .unwrap();

        // Write ONLY 5 sectors in Epoch 2 (`lsn = 20..25`), leaving old Epoch 1 sectors 5..20 intact on NAND!
        for i in 20..25u64 {
            wal.append_record(&mut pool, 9, 0, &i.to_le_bytes()).unwrap();
            wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
            sim.flush_and_reap(1, &mut cqes).unwrap();
            wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap();
        }
        let _ = wal;

        // Reboot and verify recovery stops cleanly at sector 5 (`lsn = 25`), NEVER replaying Epoch 1's sectors 5..20,
        // AND does NOT falsely trigger `mid_log_corruption_hole` on older-epoch sectors!
        let wal_file = sim
            .open_segment(&PathBuf::from("shard0.wal"), 32 * (SECTOR_SIZE as u64))
            .unwrap();
        let mut seen = Vec::new();
        let (_wal2, report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            32 * (SECTOR_SIZE as u64),
            |lsn, hdr, bytes| {
                assert_eq!(hdr.record_kind, 9);
                let val = u64::from_le_bytes(bytes.try_into().unwrap());
                seen.push((lsn, val));
            },
        )
        .unwrap();

        assert_eq!(report.valid_sectors_replayed, 5);
        assert_eq!(seen.len(), 5);
        assert_eq!(seen[0], (20, 20));
        assert_eq!(seen[4], (24, 24));
        assert!(matches!(
            report.tail_stop_reason,
            Some(SectorVerifyError::ChainMismatch { .. })
        ));
        assert_eq!(report.mid_log_corruption_hole, None);
    }

    #[test]
    fn gate1_50k_torn_writes_bitflips_and_dropped_sector_chaos() {
        // Gate 1 Validation: 50,000 randomized sector corruptions (torn 512B sub-sectors,
        // header/body single-bit flips, misdirected/dropped writes) across WAL segments!
        let (_arena, mut pool, mut sim, sb, mut wal) = boot_sim_wal(0xDEAD_BEEF, 64);
        let wal_file = FileSlot(1);
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // Write 16 clean baseline sectors (`lsn = 0..16`).
        for s in 0..16u64 {
            let mut payload = [0u8; 128];
            payload[0..8].copy_from_slice(&s.to_le_bytes());
            wal.append_record(&mut pool, 3, 0, &payload).unwrap();
            wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
            sim.flush_and_reap(1, &mut cqes).unwrap();
            wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap();
        }
        let _ = wal;

        // Snapshot the 16 clean sectors in memory so we can run 50,000 fast deterministic mutations!
        let mut clean_sectors = Vec::with_capacity(16);
        for s in 0..16u64 {
            clean_sectors.push(*sim.raw_sector(wal_file, s));
        }

        let genesis_mac = sb.data().anchor_prev_mac;
        let cluster_id = sb.data().cluster_id;
        let mut rng = 0x1234_5678_9ABC_DEF0u64;
        let mut next_rand = || -> u64 {
            rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = rng;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };

        let guard = ZeroAllocScope::enter("50k_chaos_sector_verifications");
        for iter in 0..50_000u64 {
            let target_idx = (next_rand() % 16) as usize;
            let mut mutated = clean_sectors[target_idx];
            let prev_mac = if target_idx == 0 {
                genesis_mac
            } else {
                u128::from_le_bytes(clean_sectors[target_idx - 1][0..16].try_into().unwrap())
            };

            match iter % 4 {
                0 => {
                    // Single-bit or multi-bit flip anywhere in `[0..4096)`.
                    let byte_pos = (next_rand() as usize) % SECTOR_SIZE;
                    let bit_mask = 1u8 << ((next_rand() % 8) as u8);
                    mutated[byte_pos] ^= bit_mask;
                    assert!(
                        decode_and_verify_chained_sector(
                            &mutated,
                            cluster_id,
                            0,
                            target_idx as u64,
                            prev_mac
                        )
                        .is_err(),
                        "Bit flip at byte {byte_pos} escaped xxh3_128!"
                    );
                }
                1 => {
                    // Torn power-loss sector: prefix `1..4000` bytes from clean sector, tail filled with old 0x55 bytes.
                    let cut = 1 + ((next_rand() as usize) % 4000);
                    mutated[cut..].fill(0x55);
                    assert!(
                        decode_and_verify_chained_sector(
                            &mutated,
                            cluster_id,
                            0,
                            target_idx as u64,
                            prev_mac
                        )
                        .is_err(),
                        "Torn write at cut {cut} escaped verification!"
                    );
                }
                2 => {
                    // Silent dropped write / stale sector substitution: put valid sector `(target_idx + 1) % 16` at `target_idx`.
                    let wrong_idx = (target_idx + 1) % 16;
                    let wrong_sector = &clean_sectors[wrong_idx];
                    assert!(
                        decode_and_verify_chained_sector(
                            wrong_sector,
                            cluster_id,
                            0,
                            target_idx as u64,
                            prev_mac
                        )
                        .is_err(),
                        "Misdirected/dropped sector escaped prev_sector_mac chain!"
                    );
                }
                _ => {
                    // Unmutated control check: must verify 100% cleanly.
                    assert!(
                        decode_and_verify_chained_sector(
                            &mutated,
                            cluster_id,
                            0,
                            target_idx as u64,
                            prev_mac
                        )
                        .is_ok()
                    );
                }
            }
        }
        guard.verify();

        // Also test full `open_and_recover` mid-log hole detection when sector 7 is bit-rotted while 8..16 are intact!
        sim.corrupt_sector_byte(wal_file, 7, 200, 0x01);
        let (_wal_hole, hole_report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            64 * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();
        assert_eq!(hole_report.valid_sectors_replayed, 7);
        assert_eq!(
            hole_report.mid_log_corruption_hole,
            Some(MidLogCorruptionHole {
                hole_sector_idx: 7,
                hole_expected_lsn: 7,
                higher_valid_lsn_found: 8,
            })
        );
    }

    #[test]
    fn blake3_cas_deduplicates_forked_1mb_contexts_zero_alloc() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(99);
        let cas_file = sim
            .open_segment(&PathBuf::from("shard0.cas"), 4 * 1024 * 1024)
            .unwrap();
        let mut cas = Blake3CasArena::new(&mut pool, cas_file, 4 * 1024 * 1024, 1024).unwrap();
        arena.seal();

        let large_prompt = vec![0x7Au8; 1_048_576]; // 1 MiB agent context window
        let mut readback = vec![0u8; 1_048_576];

        let guard = ZeroAllocScope::enter("cas_put_32_forked_branches");
        let ticket0 = cas.put_blob(&mut sim, &mut pool, &large_prompt).unwrap();
        // Simulate 31 forked branches writing the identical 1 MiB context window:
        for _ in 0..31 {
            let t = cas.put_blob(&mut sim, &mut pool, &large_prompt).unwrap();
            assert_eq!(t, ticket0);
        }
        cas.get_blob_into(&mut sim, &mut pool, &ticket0, &mut readback)
            .unwrap();
        guard.verify();

        assert_eq!(cas.unique_blobs(), 1);
        assert_eq!(cas.dedup_hits(), 31);
        assert_eq!(cas.physical_bytes_written(), 1_048_576);
        assert_eq!(readback, large_prompt);
    }

    #[test]
    fn gate1_sector_seal_throughput_benchmark() {
        let mut raw = [0x42u8; SECTOR_SIZE];
        let hdr = WalSectorHeader {
            checksum_xxh3: 0,
            prev_sector_mac: 0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00,
            lsn: 1,
            consensus_term: 1,
            shard_id: 0,
            valid_bytes: WAL_BODY_BYTES as u16,
            record_count: 16,
            flags: 0,
            magic: FLUX_WAL_MAGIC,
        };

        let iters = 50_000u64;
        let start = Instant::now();
        let guard = ZeroAllocScope::enter("sector_seal_bench");
        let mut mac = 0u128;
        for i in 0..iters {
            let mut h = hdr;
            h.lsn = i;
            h.prev_sector_mac = mac;
            mac = seal_raw_sector_in_place(&mut raw, h, 0xCAFE_BABE);
        }
        guard.verify();
        let elapsed = start.elapsed();
        let total_bytes = (iters as f64) * (SECTOR_SIZE as f64);
        let gbps = (total_bytes / elapsed.as_secs_f64()) / 1e9;
        println!(
            "[Gate 1 Perf] Sealed {} x 4KiB sectors in {:?} ({:.2} GB/s)",
            iters, elapsed, gbps
        );
        assert!(mac != 0);
    }

    #[test]
    fn cas_full_arena_single_blob_and_zero_stall_lookup() {
        let mut arena = HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(123);
        let arena_bytes = 8 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("full.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let mut cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        let full_blob = vec![0xABu8; arena_bytes as usize];
        // Write a small blob first so cursor > 0, then reclaim in GC pass 0 and fill 100% of arena!
        let _ = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &[1, 2, 3], |_, _, _| {})
            .unwrap();
        let (ticket, wrote) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &full_blob, |_, _, _| {})
            .unwrap();
        assert!(wrote);
        assert_eq!(ticket.start_sector, 0);
        assert_eq!(cas.lookup_existing(&full_blob), Some(ticket));
        assert_eq!(cas.dedup_hits(), 1);
    }

    #[test]
    fn wal_last_log_term_independent_of_election_term_bump() {
        let (_arena, mut pool, mut sim, _sb, mut wal) = boot_sim_wal(999, 16);
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 2];
        assert_eq!(wal.last_log_term(), 0);
        wal.append_record(&mut pool, 1, 0, b"hello").unwrap();
        wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
        sim.flush_and_reap(1, &mut cqes).unwrap();
        wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap();
        assert_eq!(wal.last_log_term(), 1);

        // Bumping election term MUST NOT advance `last_log_term` before a sector is sealed in the new term!
        wal.set_consensus_term(7);
        assert_eq!(wal.consensus_term(), 7);
        assert_eq!(wal.last_log_term(), 1);
    }

    #[test]
    fn cas_replay_recovered_ticket_evicts_overwritten_sectors_on_wrap() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(505);
        let arena_bytes = 8 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("wrap_replay.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let mut cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        let b0 = vec![0x11u8; 2 * SECTOR_SIZE];
        let b1 = vec![0x22u8; 2 * SECTOR_SIZE];
        let b2 = vec![0x33u8; 3 * SECTOR_SIZE];
        let (t0, _) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &b0, |_, _, _| {})
            .unwrap();
        let (t1, _) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &b1, |_, _, _| {})
            .unwrap();
        assert_eq!(t0.start_sector, 0);
        assert_eq!(t1.start_sector, 2);

        // Wrap and overwrite sector 0..3 with `b2`!
        let t2 = CasTicket {
            blake3_256: *blake3::hash(&b2).as_bytes(),
            byte_len: b2.len() as u32,
            start_sector: 0,
        };
        cas.write_replicated_blob(&mut sim, &mut pool, t2, &b2)
            .unwrap();

        // Simulate crash + chronological WAL replay of `t0`, `t1`, then wrapped `t2`:
        let mut recovered = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        recovered.replay_recovered_ticket(t0);
        recovered.replay_recovered_ticket(t1);
        recovered.replay_recovered_ticket(t2);
        recovered.scan_occupied_tail(&mut sim, &mut pool).unwrap();

        assert!(!recovered.contains_ticket(&t0), "t0 at 0..2 was overwritten by t2 at 0..3");
        assert!(!recovered.contains_ticket(&t1), "t1 at 2..4 overlapped t2 at 0..3");
        assert!(recovered.contains_ticket(&t2), "t2 at 0..3 must remain live");
        assert!(recovered.wrap_count() >= 1);
    }

    #[test]
    fn cas_arena_u32_sector_cap_and_replicated_blob_validation() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 4);
        let mut sim = SimDriver::new(606);
        let cas_file = sim
            .open_segment(&PathBuf::from("bounds.cas"), 8 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let free_before = pool.available();
        assert_eq!(
            Blake3CasArena::new(&mut pool, cas_file, 0, 16)
                .err()
                .unwrap()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            Blake3CasArena::new(&mut pool, cas_file, 4097, 16)
                .err()
                .unwrap()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        let over_u32_bytes = ((u32::MAX as u64) + 1) * (SECTOR_SIZE as u64);
        assert_eq!(
            Blake3CasArena::new(&mut pool, cas_file, over_u32_bytes, 16)
                .err()
                .unwrap()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            pool.available(),
            free_before,
            "rejected CAS configs must not leak DMA pages"
        );

        let mut cas =
            Blake3CasArena::new(&mut pool, cas_file, 8 * (SECTOR_SIZE as u64), 16).unwrap();
        let data = vec![0x5Au8; 5000];
        let bad_hash_ticket = CasTicket {
            blake3_256: [0xFF; 32],
            byte_len: data.len() as u32,
            start_sector: 0,
        };
        assert_eq!(
            cas.write_replicated_blob(&mut sim, &mut pool, bad_hash_ticket, &data)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        let oob_ticket = CasTicket {
            blake3_256: *blake3::hash(&data).as_bytes(),
            byte_len: data.len() as u32,
            start_sector: 7,
        };
        assert_eq!(
            cas.write_replicated_blob(&mut sim, &mut pool, oob_ticket, &data)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::StorageFull
        );
    }

    #[test]
    fn wal_abort_shadow_segment_restores_exact_pre_rollover_state() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 128);
        let mut sim = SimDriver::new(707);
        let sb_file = sim
            .open_segment(&PathBuf::from("abort.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        let wal0 = sim
            .open_segment(&PathBuf::from("abort.wal.0"), 16 * (SECTOR_SIZE as u64))
            .unwrap();
        let wal1 = sim
            .open_segment(&PathBuf::from("abort.wal.1"), 16 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        let genesis = compute_segment_genesis_mac(0xCAFE, 0, 0, 1);
        let sb = SuperBlockStore::open_or_init(
            &mut sim,
            &mut pool,
            sb_file,
            SuperBlockData {
                sequence: 0,
                cluster_id: 0xCAFE,
                shard_id: 0,
                voted_for: u32::MAX,
                consensus_term: 1,
                active_segment_id: 0,
                _pad: 0,
                segment_epoch: 1,
                base_lsn: 0,
                anchor_prev_mac: genesis,
                last_log_term: 0,
            },
        )
        .unwrap();
        let (mut wal, _) = SegmentedWal::open_and_recover_dual(
            &mut sim,
            &mut pool,
            &sb,
            [wal0, wal1],
            16 * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();

        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        wal.append_record(&mut pool, 1, 0, b"sec0").unwrap();
        wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
        sim.flush_and_reap(1, &mut cqes).unwrap();
        wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap();

        let pre_mac = wal.chain_prev_mac();
        let anchor = wal.capture_active_state();

        let _ = wal.begin_shadow_segment(1);
        wal.append_record(&mut pool, 2, 0, b"shadow_partial").unwrap();
        wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
        wal.abort_shadow_segment(&mut sim, anchor);

        assert_eq!(wal.active_segment_id(), 0);
        assert_eq!(wal.segment_epoch(), 1);
        assert_eq!(wal.next_lsn(), 1);
        assert_eq!(wal.local_durable_lsn(), Some(0));
        assert_eq!(wal.chain_prev_mac(), pre_mac);

        wal.append_record(&mut pool, 1, 0, b"sec1_after_abort").unwrap();
        assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(1));
        sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(1));
    }

    struct ReadProbeDriver<'a> {
        inner: &'a mut SimDriver,
        read_sector_ops: u64,
        fail_read_cqe_errno: Option<i32>,
    }

    impl<'a> ReadProbeDriver<'a> {
        fn new(inner: &'a mut SimDriver) -> Self {
            Self {
                inner,
                read_sector_ops: 0,
                fail_read_cqe_errno: None,
            }
        }
    }

    impl IoDriver for ReadProbeDriver<'_> {
        fn open_segment(&mut self, path: &std::path::Path, size_bytes: u64) -> std::io::Result<flux_io::FileSlot> {
            self.inner.open_segment(path, size_bytes)
        }

        fn open_segment_at_least(
            &mut self,
            path: &std::path::Path,
            min_size_bytes: u64,
        ) -> std::io::Result<(flux_io::FileSlot, u64)> {
            self.inner.open_segment_at_least(path, min_size_bytes)
        }

        fn segment_len(&self, file: flux_io::FileSlot) -> std::io::Result<u64> {
            self.inner.segment_len(file)
        }

        fn grow_segment(&mut self, file: flux_io::FileSlot, new_size_bytes: u64) -> std::io::Result<()> {
            self.inner.grow_segment(file, new_size_bytes)
        }

        fn register_dma_pool(&mut self, pool: &DmaBufferPool) -> std::io::Result<()> {
            self.inner.register_dma_pool(pool)
        }

        fn submit_write_sector_fua(
            &mut self,
            file: flux_io::FileSlot,
            byte_offset: u64,
            buf_idx: u16,
            pool: &DmaBufferPool,
            user_data: u64,
        ) -> std::io::Result<()> {
            self.inner
                .submit_write_sector_fua(file, byte_offset, buf_idx, pool, user_data)
        }

        fn submit_read_sector(
            &mut self,
            file: flux_io::FileSlot,
            byte_offset: u64,
            buf_idx: u16,
            pool: &mut DmaBufferPool,
            user_data: u64,
        ) -> std::io::Result<()> {
            self.read_sector_ops += 1;
            self.inner
                .submit_read_sector(file, byte_offset, buf_idx, pool, user_data)
        }

        fn read_contiguous_blob(
            &mut self,
            file: flux_io::FileSlot,
            byte_offset: u64,
            out_buf: &mut [u8],
            scratch_buf_idx: u16,
            pool: &mut DmaBufferPool,
        ) -> std::io::Result<()> {
            self.read_sector_ops += out_buf.len().div_ceil(SECTOR_SIZE) as u64;
            self.inner
                .read_contiguous_blob(file, byte_offset, out_buf, scratch_buf_idx, pool)
        }

        fn flush_and_reap(
            &mut self,
            min_complete: usize,
            out: &mut [IoCompletion],
        ) -> std::io::Result<usize> {
            let n = self.inner.flush_and_reap(min_complete, out)?;
            if let Some(errno) = self.fail_read_cqe_errno.take() {
                if n > 0 {
                    out[0].result = -errno;
                }
            }
            Ok(n)
        }

        fn stash_completion(&mut self, cqe: IoCompletion) {
            self.inner.stash_completion(cqe);
        }
    }

    #[test]
    fn wave4_superblock_corrupt_slot_rejection_read_io_error_and_failed_write_rollback() {
        use flux_io::SimFault;

        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 32);
        let mut sim = SimDriver::new(0x5B04);
        let sb_file = sim
            .open_segment(&PathBuf::from("wave4.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let genesis = compute_segment_genesis_mac(0xABCD_1234, 0, 0, 1);
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id: 0xABCD_1234,
            shard_id: 0,
            voted_for: u32::MAX,
            consensus_term: 1,
            active_segment_id: 0,
            _pad: 0,
            segment_epoch: 1,
            base_lsn: 0,
            anchor_prev_mac: genesis,
            last_log_term: 0,
        };

        // 1. Fresh all-zero SuperBlock initializes both ping-pong slots cleanly (`sequence == 1`).
        let mut sb = SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        assert_eq!(sb.data().sequence, 1);
        assert_eq!(sb.data().consensus_term, 1);

        // 2. Failed `commit_update` (next sequence = 2 -> slot 0) MUST NOT advance `self.current`!
        sim.inject_fault(SimFault::IoError {
            file: sb_file,
            sector_idx: 0,
        });
        let mut next = *sb.data();
        next.consensus_term = 9;
        next.voted_for = 2;
        assert!(sb.commit_update(&mut sim, &mut pool, next).is_err());
        assert_eq!(
            sb.data().sequence,
            1,
            "failed SuperBlock write must not mutate in-memory sequence"
        );
        assert_eq!(
            sb.data().consensus_term,
            1,
            "failed SuperBlock write must not mutate in-memory consensus_term"
        );
        assert_eq!(sb.data().voted_for, u32::MAX);

        // Retry with healthy disk -> commits cleanly to slot 0 (`sequence == 2`).
        sb.commit_update(&mut sim, &mut pool, next).unwrap();
        assert_eq!(sb.data().sequence, 2);
        assert_eq!(sb.data().consensus_term, 9);
        assert_eq!(sb.data().voted_for, 2);
        let _ = sb;

        // 3. Read CQE failure (`cqe.result = -5` / `-EIO`) during `open_or_init` propagates error and leaks 0 DMA buffers!
        let free_before = pool.available();
        {
            let mut probe = ReadProbeDriver::new(&mut sim);
            probe.fail_read_cqe_errno = Some(5);
            assert!(SuperBlockStore::open_or_init(&mut probe, &mut pool, sb_file, init_sb).is_err());
        }
        assert_eq!(pool.available(), free_before);

        // 4. Single-slot corruption recovers from surviving ping-pong slot (`sequence == 1` in slot 1):
        sim.corrupt_sector_byte(sb_file, 0, 20, 0xFF);
        let sb_single_ok =
            SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        assert_eq!(sb_single_ok.data().sequence, 1);
        let _ = sb_single_ok;

        // 5. Dual non-zero slot corruption MUST return `InvalidData` ("both superblock slots corrupt")
        //    instead of re-initializing to `term = 1` (preventing consensus amnesia)!
        let free_before_corrupt = pool.available();
        sim.corrupt_sector_byte(sb_file, 1, 20, 0xFF);
        let err = SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb)
            .err()
            .expect("both corrupt non-zero superblock slots must fail open_or_init");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(pool.available(), free_before_corrupt);
    }

    fn cas_with_read_cache(
        seed: u64,
        arena_sectors: u64,
        cache_bytes: usize,
    ) -> (HugeArena, DmaBufferPool, SimDriver, Blake3CasArena) {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(seed);
        let arena_bytes = arena_sectors * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("read_cache.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        let mut cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 64).unwrap();
        cas.enable_read_cache(cache_bytes);
        arena.seal();
        (arena, pool, sim, cas)
    }

    /// Replaying a history reads every payload in it again. Without a copy in memory each of
    /// those reads is a device read on the shard thread, which is what made a chat session's
    /// turns slower the longer the session ran.
    #[test]
    fn a_blob_read_again_does_not_go_back_to_the_device() {
        let (_arena, mut pool, mut sim, mut cas) = cas_with_read_cache(0xCAC4E, 64, 256 * 1024);
        let payload = vec![0x5Au8; 6 * 1024];
        let mut out = vec![0u8; payload.len()];

        // Written before the cache holds anything of it: the first read is the device's.
        let ticket = cas.put_blob(&mut sim, &mut pool, &payload).unwrap();
        cas.enable_read_cache(256 * 1024);
        cas.get_blob_into(&mut sim, &mut pool, &ticket, &mut out).unwrap();
        assert_eq!(cas.read_cache_hits_and_misses(), (0, 1));
        assert_eq!(out, payload);

        for _ in 0..10 {
            out.fill(0);
            cas.get_blob_into(&mut sim, &mut pool, &ticket, &mut out).unwrap();
            assert_eq!(out, payload);
        }
        assert_eq!(cas.read_cache_hits_and_misses(), (10, 1));
    }

    #[test]
    fn a_blob_just_written_is_read_from_memory() {
        let (_arena, mut pool, mut sim, mut cas) = cas_with_read_cache(0xCAC4F, 64, 256 * 1024);
        let payload = vec![0xA7u8; 9 * 1024];
        let mut out = vec![0u8; payload.len()];
        let (ticket, _) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &payload, |_, _, _| {})
            .unwrap();
        cas.get_blob_into(&mut sim, &mut pool, &ticket, &mut out).unwrap();
        assert_eq!(out, payload);
        assert_eq!(cas.read_cache_hits_and_misses(), (1, 0));
    }

    /// A blob whose sectors were reclaimed is gone. The copy in memory must not keep it
    /// readable, or what a read returns would depend on what happened to be cached.
    #[test]
    fn a_reclaimed_blob_is_not_served_from_memory() {
        let (_arena, mut pool, mut sim, mut cas) = cas_with_read_cache(0xCAC50, 8, 256 * 1024);
        let mut sector = [0x11u8; SECTOR_SIZE];
        let (first, _) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &sector, |_, _, _| {})
            .unwrap();
        let mut out = [0u8; SECTOR_SIZE];
        cas.get_blob_into(&mut sim, &mut pool, &first, &mut out).unwrap();

        // Nothing is pinned, so filling the eight-sector arena twice over reclaims the first blob.
        for i in 1..=16u64 {
            sector[0..8].copy_from_slice(&i.to_le_bytes());
            cas.put_blob_tracked_with_gc(&mut sim, &mut pool, &sector, |_, _, _| {})
                .unwrap();
        }
        assert!(!cas.contains_ticket(&first));
        let err = cas
            .get_blob_into(&mut sim, &mut pool, &first, &mut out)
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn the_read_cache_is_off_unless_enabled() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xCAC51);
        let cas_file = sim
            .open_segment(&PathBuf::from("no_cache.cas"), 64 * 4096)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        let mut cas = Blake3CasArena::new(&mut pool, cas_file, 64 * 4096, 64).unwrap();
        arena.seal();
        assert_eq!(cas.read_cache_budget_bytes(), 0);

        let payload = vec![0x42u8; 5000];
        let mut out = vec![0u8; payload.len()];
        let ticket = cas.put_blob(&mut sim, &mut pool, &payload).unwrap();
        cas.get_blob_into(&mut sim, &mut pool, &ticket, &mut out).unwrap();
        cas.get_blob_into(&mut sim, &mut pool, &ticket, &mut out).unwrap();
        assert_eq!(cas.read_cache_hits_and_misses().0, 0);
    }

    #[test]
    fn wave4_cas_tombstone_churn_zero_alloc_scope() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xCA57);
        // `max_entries = 14` hits the exact SwissTable 16-bucket 7/8 boundary where `retain` tombstones
        // previously triggered heap reallocation without `2x` tombstone headroom!
        let arena_bytes = 32 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("tombstone.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        let mut cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 14).unwrap();
        arena.seal();

        let mut buf = [0x3Cu8; SECTOR_SIZE];
        let mut pinned_tickets = [CasTicket {
            blake3_256: [0; 32],
            byte_len: 0,
            start_sector: 0,
        }; 7];

        let guard = ZeroAllocScope::enter("cas_tombstone_rehash_in_place_zero_alloc");
        for i in 0..7u64 {
            buf[0..8].copy_from_slice(&i.to_le_bytes());
            let (t, _) = cas
                .put_blob_tracked_with_gc(&mut sim, &mut pool, &buf, |_, _, _| {})
                .unwrap();
            pinned_tickets[i as usize] = t;
        }
        for round in 1..=60u64 {
            for j in 0..7u64 {
                let id = (round << 16) | j;
                buf[0..8].copy_from_slice(&id.to_le_bytes());
                let _ = cas
                    .put_blob_tracked_with_gc(&mut sim, &mut pool, &buf, |bm, max_sec, _| {
                        for pt in &pinned_tickets {
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bm,
                                pt.start_sector as u64,
                                1,
                                max_sec,
                            );
                        }
                    })
                    .unwrap();
            }
        }
        guard.verify();

        for pt in &pinned_tickets {
            assert!(cas.contains_ticket(pt));
        }
        assert!(cas.wrap_count() >= 50);
    }

    #[test]
    fn wave4_wal_ooo_pipeline_eio_retirement_and_cross_term_snapshot_install() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 128);
        let mut sim = SimDriver::new(0xE100);
        let sb_file = sim
            .open_segment(&PathBuf::from("w4_wal.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        let wal0 = sim
            .open_segment(&PathBuf::from("w4_wal.0"), 16 * (SECTOR_SIZE as u64))
            .unwrap();
        let wal1 = sim
            .open_segment(&PathBuf::from("w4_wal.1"), 16 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let genesis = compute_segment_genesis_mac(0x7777, 0, 0, 1);
        let mut sb = SuperBlockStore::open_or_init(
            &mut sim,
            &mut pool,
            sb_file,
            SuperBlockData {
                sequence: 0,
                cluster_id: 0x7777,
                shard_id: 0,
                voted_for: u32::MAX,
                consensus_term: 1,
                active_segment_id: 0,
                _pad: 0,
                segment_epoch: 1,
                base_lsn: 0,
                anchor_prev_mac: genesis,
                last_log_term: 0,
            },
        )
        .unwrap();
        let (mut wal, _) = SegmentedWal::open_and_recover_dual(
            &mut sim,
            &mut pool,
            &sb,
            [wal0, wal1],
            16 * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();

        // 1. Submit 3 pipelined sectors (`slot 0 -> lsn 0`, `slot 1 -> lsn 1`, `slot 2 -> lsn 2`):
        for s in 0..3u64 {
            wal.append_record(&mut pool, 1, 0, &s.to_le_bytes()).unwrap();
            assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(s));
        }
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        let n = sim.flush_and_reap(3, &mut cqes).unwrap();
        assert_eq!(n, 3);
        cqes[..3].sort_by_key(|c| decode_wal_write_user_data(c.user_data).0);

        // Deliver Slot 1 OK out-of-order FIRST, then Slot 0 `-EIO`, then Slot 2 OK!
        assert_eq!(wal.on_completion(cqes[1], &mut sim, &mut pool).unwrap(), None);
        assert_eq!(wal.in_flight_count(), 3);

        let mut err_cqe0 = cqes[0];
        err_cqe0.result = -5; // -EIO on head slot 0!
        assert!(wal.on_completion(err_cqe0, &mut sim, &mut pool).is_err());
        // Both Slot 0 (head) AND already-completed Slot 1 must be retired, leaving ONLY Slot 2 in flight!
        assert_eq!(wal.in_flight_count(), 1);
        assert_eq!(wal.local_durable_lsn(), None);

        // Now deliver Slot 2 CQE -> `in_flight_count` drains cleanly to 0 without advancing `local_durable_lsn`!
        assert_eq!(wal.on_completion(cqes[2], &mut sim, &mut pool).unwrap(), None);
        assert_eq!(wal.in_flight_count(), 0);
        assert_eq!(wal.local_durable_lsn(), None);

        // Verify `truncate_uncommitted_tail` with `committed_lsn = Some(99)` (> `next_sector_idx`)
        // clamps cleanly instead of reading uninitialized sectors past `next_sector_idx`!
        wal.truncate_uncommitted_tail(&mut sim, &mut pool, &sb, None)
            .unwrap();
        assert_eq!(wal.next_lsn(), 0);
        wal.append_record(&mut pool, 1, 0, b"ok_lsn0").unwrap();
        wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap();
        sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(0));
        wal.truncate_uncommitted_tail(&mut sim, &mut pool, &sb, Some(99))
            .unwrap();
        assert_eq!(wal.next_sector_idx(), 1);
        assert_eq!(wal.local_durable_lsn(), Some(0));

        // 2. Cross-term `install_snapshot_segment`: Leader rolled over at `base_lsn = 20` with
        //    `anchor_last_log_term = 2`, sealed checkpoint sector 20 in Term 2, and later advanced to Term 5!
        let epoch2_genesis = compute_segment_genesis_mac(0x7777, 0, 1, 2);
        let mut ckpt_sector = [0u8; SECTOR_SIZE];
        let vb = pack_record_into_sector_body(
            &mut ckpt_sector,
            0,
            RecordFrameHeader {
                record_kind: 1,
                flags: 0,
                payload_len: 4,
                sequence: 0,
            },
            b"ckpt",
        )
        .unwrap();
        let _ = seal_raw_sector_in_place(
            &mut ckpt_sector,
            WalSectorHeader {
                checksum_xxh3: 0,
                prev_sector_mac: epoch2_genesis,
                lsn: 20,
                consensus_term: 2, // Sealed in Term 2 (< current Term 5)!
                shard_id: 0,
                valid_bytes: vb,
                record_count: 1,
                flags: SECTOR_FLAG_SEGMENT_START,
                magic: FLUX_WAL_MAGIC,
            },
            0x7777,
        );

        wal.install_snapshot_segment(&mut sim, &mut pool, &mut sb, 5, 1, 2, 20, epoch2_genesis, 2)
            .unwrap();
        assert_eq!(wal.base_lsn(), 20);
        assert_eq!(wal.consensus_term(), 5);
        assert_eq!(wal.last_log_term(), 2);
        assert_eq!(sb.data().last_log_term, 2);

        let appended = wal
            .append_replicated_sector(&mut sim, &mut pool, &ckpt_sector)
            .expect("Term 2 checkpoint sector must be accepted in Term 5 when anchor_last_log_term == 2");
        assert_eq!(appended, 20);
        sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(20));
    }

    #[test]
    fn minute81_cas_scan_occupied_tail_o1_skip_and_legacy_bound() {
        let mut arena = HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 32);
        let mut sim = SimDriver::new(0x81CA5);
        let max_sectors = 3_000u64; // > 2048 legacy scan cap!
        let arena_bytes = max_sectors * (SECTOR_SIZE as u64);
        let cas_file_empty = sim
            .open_segment(&PathBuf::from("m81_empty.cas"), arena_bytes)
            .unwrap();
        let cas_file = sim
            .open_segment(&PathBuf::from("m81_tail.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        // 1. Empty index (`index.is_empty()`): `scan_occupied_tail` MUST skip in O(1) with 0 disk reads
        //    and 0 allocations!
        let mut cas_empty =
            Blake3CasArena::new(&mut pool, cas_file_empty, arena_bytes, 256).unwrap();
        arena.seal();
        {
            let mut probe = ReadProbeDriver::new(&mut sim);
            let g_empty = ZeroAllocScope::enter("scan_occupied_tail_empty_o1");
            cas_empty.scan_occupied_tail(&mut probe, &mut pool).unwrap();
            g_empty.verify();
            assert_eq!(probe.read_sector_ops, 0, "empty CAS index must do 0 disk reads");
        }
        drop(cas_empty);

        // 2. Modern store (`saw_nonzero_start_sector == true`): fill 2,500 non-zero sectors, replay a
        //    modern ticket at `start_sector = 2_999` (wrapping next write back to sector 0!), and prove
        //    `scan_occupied_tail` performs 0 disk reads, 0 allocations, and does NOT falsely pin `0..2_999`!
        let mut arena2 = HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut pool2 = DmaBufferPool::from_arena(&mut arena2, 32);
        sim.register_dma_pool(&pool2).unwrap();
        let mut writer = Blake3CasArena::new(&mut pool2, cas_file, arena_bytes, 4096).unwrap();
        let mut modern_ticket_last = None;
        for sec_i in 0..max_sectors {
            let mut page = [0xA5u8; SECTOR_SIZE];
            page[0..8].copy_from_slice(&sec_i.to_le_bytes());
            let (t, _) = writer
                .put_blob_tracked_with_gc(&mut sim, &mut pool2, &page, |_, _, _| {})
                .unwrap();
            if t.start_sector == (max_sectors - 1) as u32 {
                modern_ticket_last = Some(t);
            }
        }
        drop(writer);

        let mut cas_modern = Blake3CasArena::new(&mut pool2, cas_file, arena_bytes, 256).unwrap();
        arena2.seal();
        let t_last = modern_ticket_last.expect("ticket at last sector");
        cas_modern.replay_recovered_ticket(t_last);
        {
            let mut probe = ReadProbeDriver::new(&mut sim);
            let g_mod = ZeroAllocScope::enter("scan_occupied_tail_modern_o1");
            cas_modern.scan_occupied_tail(&mut probe, &mut pool2).unwrap();
            g_mod.verify();
            assert_eq!(
                probe.read_sector_ops, 0,
                "modern CAS store (saw_nonzero_start_sector) must do 0 disk reads on boot"
            );
        }

        // Sector 0 must NOT have been pinned by `scan_occupied_tail` — since `t_last` is at `max_sectors - 1`,
        // writing with only `t_last` pinned wraps cleanly to sector 0!
        let (reclaimed_t0, _) = cas_modern
            .put_blob_tracked_with_gc(&mut sim, &mut pool2, &[0xEE; SECTOR_SIZE], |bm, max_sec, _| {
                Blake3CasArena::mark_sector_range_in_bitmap(bm, max_sectors - 1, 1, max_sec);
            })
            .unwrap();
        assert_eq!(reclaimed_t0.start_sector, 0);
        assert!(cas_modern.contains_ticket(&t_last));
        drop(cas_modern);

        // 3. Legacy migration (`start_sector == 0`, `!saw_nonzero_start_sector`): even when all 3,000
        //    sectors are non-zero, `scan_occupied_tail` MUST cap at `2048` sectors (`8 MiB`)!
        let mut arena3 = HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut pool3 = DmaBufferPool::from_arena(&mut arena3, 32);
        sim.register_dma_pool(&pool3).unwrap();
        let mut cas_legacy = Blake3CasArena::new(&mut pool3, cas_file, arena_bytes, 256).unwrap();
        let mut sec0_page = [0xA5u8; SECTOR_SIZE];
        sec0_page[0..8].copy_from_slice(&0u64.to_le_bytes());
        cas_legacy.replay_recovered_ticket(CasTicket {
            blake3_256: *blake3::hash(&sec0_page).as_bytes(),
            byte_len: SECTOR_SIZE as u32,
            start_sector: 0,
        });
        {
            let mut probe = ReadProbeDriver::new(&mut sim);
            cas_legacy
                .scan_occupied_tail(&mut probe, &mut pool3)
                .unwrap();
            assert!(
                probe.read_sector_ops <= 2048,
                "legacy scan_occupied_tail must cap disk reads at <= 2048 sectors, got {}",
                probe.read_sector_ops
            );
        }
    }

    #[test]
    fn track1_write_replicated_blob_dedup_hit_and_multipin_wrap_preservation() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 32);
        let mut sim = SimDriver::new(0x7EAC_1CA5);
        let repl_file = sim
            .open_segment(&PathBuf::from("track1_repl.cas"), 64 * (SECTOR_SIZE as u64))
            .unwrap();
        let pin_file = sim
            .open_segment(&PathBuf::from("track1_pin.cas"), 4 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        let mut repl_cas =
            Blake3CasArena::new(&mut pool, repl_file, 64 * (SECTOR_SIZE as u64), 64).unwrap();
        let mut pin_cas =
            Blake3CasArena::new(&mut pool, pin_file, 4 * (SECTOR_SIZE as u64), 64).unwrap();
        arena.seal();

        // (d) `write_replicated_blob` dedup hit on duplicate `(blake3_256, byte_len, start_sector)` ticket:
        let mut big_blob = vec![0x6Bu8; 3 * SECTOR_SIZE + 517];
        big_blob[0..8].copy_from_slice(&0x1234_5678_9ABC_DEF0u64.to_le_bytes());
        let ticket = CasTicket {
            blake3_256: *blake3::hash(&big_blob).as_bytes(),
            byte_len: big_blob.len() as u32,
            start_sector: 5,
        };
        repl_cas
            .write_replicated_blob(&mut sim, &mut pool, ticket, &big_blob)
            .unwrap();
        let phys_after_first = repl_cas.physical_bytes_written();
        let dedup_before_dup = repl_cas.dedup_hits();
        assert_eq!(phys_after_first, 4 * (SECTOR_SIZE as u64));

        // Corrupt simulated disk ONLY if a second write were NOT executed? Even better: inject an
        // `IoError` fault at sector 5 on `repl_file` so ANY physical rewrite attempt would fail `-EIO`!
        sim.inject_fault(flux_io::SimFault::IoError {
            file: repl_file,
            sector_idx: 5,
        });
        repl_cas
            .write_replicated_blob(&mut sim, &mut pool, ticket, &big_blob)
            .expect("duplicate write_replicated_blob must return Ok(()) via O(1) dedup without disk I/O");
        assert_eq!(repl_cas.dedup_hits(), dedup_before_dup + 1);
        assert_eq!(
            repl_cas.physical_bytes_written(),
            phys_after_first,
            "duplicate write_replicated_blob must never double-count physical_bytes_written"
        );
        let mut verify_buf = vec![0u8; big_blob.len()];
        repl_cas
            .get_blob_into(&mut sim, &mut pool, &ticket, &mut verify_buf)
            .unwrap();
        assert_eq!(verify_buf, big_blob);

        // (e) `put_blob_tracked_with_pins` preserving all 3+ blobs across ring wrap on a 4-sector ring:
        let b1 = vec![0x11u8; 3_200];
        let b2 = vec![0x22u8; 3_200];
        let b3 = vec![0x33u8; 3_200];
        let b_unpinned = vec![0x44u8; 3_200];
        let b5 = vec![0x55u8; 3_200];

        let (t1, w1) = pin_cas
            .put_blob_tracked_with_pins(&mut sim, &mut pool, &b1, &[])
            .unwrap();
        let (t2, w2) = pin_cas
            .put_blob_tracked_with_pins(&mut sim, &mut pool, &b2, &[t1])
            .unwrap();
        let (t3, w3) = pin_cas
            .put_blob_tracked_with_pins(&mut sim, &mut pool, &b3, &[t1, t2])
            .unwrap();
        let (t_unpinned, w4) = pin_cas
            .put_blob_tracked_with_pins(&mut sim, &mut pool, &b_unpinned, &[t1, t2, t3])
            .unwrap();
        assert!(w1 && w2 && w3 && w4);

        // All 4 sectors `[0, 1, 2, 3]` are now occupied; writing `b5` with `extra_pins = &[t1, t2, t3]`
        // MUST wrap the CAS ring, reclaim ONLY `t_unpinned` (sector 3), and preserve `t1`, `t2`, `t3`, and `t5`!
        let (t5, w5) = pin_cas
            .put_blob_tracked_with_pins(&mut sim, &mut pool, &b5, &[t1, t2, t3])
            .unwrap();
        assert!(w5);
        assert!(pin_cas.wrap_count() >= 1);
        assert!(!pin_cas.contains_ticket(&t_unpinned));
        assert_eq!(t5.start_sector, t_unpinned.start_sector);

        for (expected_bytes, tk) in [(&b1, t1), (&b2, t2), (&b3, t3), (&b5, t5)] {
            assert!(pin_cas.contains_ticket(&tk));
            let mut out = vec![0u8; expected_bytes.len()];
            pin_cas
                .get_blob_into(&mut sim, &mut pool, &tk, &mut out)
                .unwrap();
            assert_eq!(&out, expected_bytes);
        }
    }

    #[test]
    fn track1_truncate_uncommitted_tail_resets_staging_before_draining_cqes() {
        let (_arena, mut pool, mut sim, sb, mut wal) = boot_sim_wal(0x7EA1, 32);
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // Commit LSN 0 cleanly.
        wal.append_record(&mut pool, 1, 0, b"committed-0").unwrap();
        assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(0));
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(0));

        // Submit uncommitted LSN 1 in flight (`in_flight_count == 1`), AND stage uncommitted bytes
        // for LSN 2 in `staging_slot` (`has_staged_records() == true`) BEFORE rolling back to `Some(0)`!
        wal.append_record(&mut pool, 2, 0, b"uncommitted-inflight-1")
            .unwrap();
        assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(1));
        assert!(wal.is_flush_in_flight());
        wal.append_record(&mut pool, 3, 0, b"uncommitted-staged-2")
            .unwrap();
        assert!(wal.has_staged_records());

        wal.truncate_uncommitted_tail(&mut sim, &mut pool, &sb, Some(0))
            .unwrap();
        assert!(!wal.has_staged_records());
        assert!(!wal.is_flush_in_flight());
        assert_eq!(wal.next_lsn(), 1);
        assert_eq!(wal.local_durable_lsn(), Some(0));

        // Sector 2 must NEVER have been written by `on_completion` auto-sealing staged bytes!
        let wal_file = FileSlot(1);
        assert!(sim.raw_sector(wal_file, 1).iter().all(|&b| b == 0));
        assert!(sim.raw_sector(wal_file, 2).iter().all(|&b| b == 0));
    }

    #[test]
    fn r2_track_a_follower_put_blob_at_ticket_sweeps_wrapped_index_and_sb_snapshot_lsn() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0x0FA1_1CA5);
        let cas_file = sim
            .open_segment(&PathBuf::from("follower_wrap.cas"), 4 * (SECTOR_SIZE as u64))
            .unwrap();
        let sb_file = sim
            .open_segment(&PathBuf::from("follower_wrap.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let mut cas =
            Blake3CasArena::new(&mut pool, cas_file, 4 * (SECTOR_SIZE as u64), 32).unwrap();

        let make_ticket = |data: &[u8], start_sector: u32| CasTicket {
            blake3_256: *blake3::hash(data).as_bytes(),
            byte_len: data.len() as u32,
            start_sector,
        };
        let b0 = vec![0x10u8; 3_000];
        let b1 = vec![0x20u8; 3_000];
        let b2 = vec![0x30u8; 3_000];
        let b3 = vec![0x40u8; 3_000];
        let t0 = make_ticket(&b0, 0);
        let t1 = make_ticket(&b1, 1);
        let t2 = make_ticket(&b2, 2);
        let t3 = make_ticket(&b3, 3);

        for (tk, bytes) in [(t0, &b0), (t1, &b1), (t2, &b2), (t3, &b3)] {
            cas.put_blob_at_ticket(&mut sim, &mut pool, tk, bytes)
                .unwrap();
            assert!(cas.contains_ticket(&tk));
        }
        assert_eq!(cas.reclaimed_sectors(), 0);

        // Follower receives a wrapped 2-sector (`5_500B`) blob at `[1 .. 3)`, overwriting `t1` and `t2`!
        let b_wrap = vec![0x99u8; 5_500];
        let t_wrap = make_ticket(&b_wrap, 1);
        cas.put_blob_at_ticket(&mut sim, &mut pool, t_wrap, &b_wrap)
            .unwrap();

        assert!(cas.contains_ticket(&t_wrap));
        assert!(
            !cas.contains_ticket(&t1) && !cas.contains_ticket(&t2),
            "put_blob_at_ticket must evict stale CasIndexEntry items overlapped by wrapped write"
        );
        assert!(cas.contains_ticket(&t0) && cas.contains_ticket(&t3));
        assert_eq!(cas.reclaimed_sectors(), 2);
        assert!(cas.wrap_count() >= 1);

        // Also verify `SuperBlockStore` persists `pending_snapshot_end_lsn` without dropping queued WAL CQEs.
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id: 0x1234,
            shard_id: 0,
            voted_for: u32::MAX,
            consensus_term: 2,
            active_segment_id: 1,
            _pad: 0,
            segment_epoch: 3,
            base_lsn: 40,
            anchor_prev_mac: 0xABCD,
            last_log_term: 2,
        };
        let mut sb = SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        assert_eq!(sb.pending_snapshot_end_lsn(), None);

        let wal_tmp = pool.acquire().unwrap();
        let wal_ud = WAL_WRITE_USER_DATA_TAG | 99;
        sim.submit_write_sector_fua(cas_file, 0, wal_tmp, &pool, wal_ud)
            .unwrap();

        sb.set_pending_snapshot_end_lsn(Some(55));
        let mut next_sb = *sb.data();
        next_sb.consensus_term = 3;
        sb.commit_update(&mut sim, &mut pool, next_sb).unwrap();

        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 2];
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].user_data, wal_ud);
        pool.release(wal_tmp);

        let reopened_sb =
            SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        assert_eq!(reopened_sb.pending_snapshot_end_lsn(), Some(55));
    }

    #[test]
    fn codex61_cas_relocated_and_replayed_ticket_evicts_overlapping_range() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xC0DE_0061);
        let arena_bytes = 64 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("codex61.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let make_ticket = |seed: u8, sectors: usize, start_sector: u32| {
            let data = vec![seed; sectors * SECTOR_SIZE];
            CasTicket {
                blake3_256: *blake3::hash(&data).as_bytes(),
                byte_len: data.len() as u32,
                start_sector,
            }
        };

        // Case 1: C@50..52, A@5..7, then A relocated to 50..52 (`old_sec != start_sector`).
        let mut cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 32).unwrap();
        let tc = make_ticket(0xCC, 2, 50);
        let ta_old = make_ticket(0xAA, 2, 5);
        let ta_new = make_ticket(0xAA, 2, 50);
        cas.replay_recovered_ticket(tc);
        cas.replay_recovered_ticket(ta_old);
        cas.replay_recovered_ticket(ta_new);
        assert!(!cas.contains_ticket(&tc), "C@50..52 must be evicted by relocated A@50..52");
        assert!(!cas.contains_ticket(&ta_old), "old A@5..7 must be replaced by A@50..52");
        assert!(cas.contains_ticket(&ta_new), "relocated A@50..52 must remain live");

        // Case 2: L@0..2 and A@0..2 replayed while `saw_nonzero_start_sector == false`, then B@10..11
        // flips `modern_exact = true`, then A@0..2 is replayed again (`old_sec == start_sector == 0`):
        // must NOT early-return before evicting overlapping L@0..2!
        let mut cas2 = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 32).unwrap();
        let tl0 = make_ticket(0x11, 2, 0);
        let ta0 = make_ticket(0x22, 2, 0);
        let tb10 = make_ticket(0x33, 1, 10);
        cas2.replay_recovered_ticket(tl0);
        cas2.replay_recovered_ticket(ta0);
        cas2.replay_recovered_ticket(tb10);
        cas2.replay_recovered_ticket(ta0);
        assert!(
            !cas2.contains_ticket(&tl0),
            "replayed A@0..2 after modern_exact must evict overlapping L@0..2 instead of early-returning"
        );
        assert!(cas2.contains_ticket(&ta0));
        assert!(cas2.contains_ticket(&tb10));
    }

    #[test]
    fn claude51_swept_overwritten_cas_ticket_never_deduplicates_stale_bytes() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xC1A5_0051);
        let arena_bytes = 4 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("claude51.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let blob_b = vec![0xBBu8; SECTOR_SIZE];
        let blob_c = vec![0xCCu8; SECTOR_SIZE];

        // Live run: write B at sector 0, then prune B and overwrite sector 0 with C before crashing
        // (before C's WAL record is persisted).
        let mut live_cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        let (ticket_b, _) = live_cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob_b, |_, _, _| {})
            .unwrap();
        assert_eq!(ticket_b.start_sector, 0);
        let ticket_c = CasTicket {
            blake3_256: *blake3::hash(&blob_c).as_bytes(),
            byte_len: blob_c.len() as u32,
            start_sector: 0,
        };
        live_cas
            .write_replicated_blob(&mut sim, &mut pool, ticket_c, &blob_c)
            .unwrap();
        drop(live_cas);

        // Crash recovery replays historical `ticket_b` from earlier WAL sector while sector 0 holds `blob_c`!
        let mut rec_cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        rec_cas.replay_recovered_ticket(ticket_b);

        // 1. Even BEFORE `validate_recovered_index`, `lookup_existing(&blob_b)` MUST NOT blindly
        //    dedup against unverified `ticket_b`, and `put_blob_tracked_with_gc(&blob_b)` must detect
        //    the on-disk mismatch and write `blob_b` to a fresh sector!
        assert_eq!(
            rec_cas.lookup_existing(&blob_b),
            None,
            "lookup_existing must not return unverified crash-replayed ticket"
        );
        let (new_tb, wrote_b) = rec_cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob_b, |_, _, _| {})
            .unwrap();
        assert!(wrote_b, "overwritten pre-crash ticket must trigger a fresh physical write");
        let mut readback = vec![0u8; SECTOR_SIZE];
        rec_cas
            .get_blob_into(&mut sim, &mut pool, &new_tb, &mut readback)
            .unwrap();
        assert_eq!(readback, blob_b);

        // 2. Also verify `validate_recovered_index` proactively evicts overwritten tickets at boot.
        sim.overwrite_raw_sector(cas_file, new_tb.start_sector as u64, &[0xEEu8; SECTOR_SIZE]);
        let mut boot_cas = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 16).unwrap();
        boot_cas.replay_recovered_ticket(new_tb);
        let evicted = boot_cas
            .validate_recovered_index(&mut sim, &mut pool)
            .unwrap();
        assert_eq!(evicted, 1);
        assert!(!boot_cas.contains_ticket(&new_tb));
    }

    #[test]
    fn codex08_codex62_wal_submit_rollback_late_cqe_and_first_boot_torn_sb() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 128);
        let mut sim = SimDriver::new(0xC0DE_0862);
        let sb_file = sim
            .open_segment(&PathBuf::from("c0862.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        let wal_file = sim
            .open_segment(&PathBuf::from("c0862.wal"), 4 * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        // 1. Torn first-boot Slot 0 (non-zero torn bytes in Slot 0, untouched all-zeros in Slot 1)
        //    must format cleanly via `open_or_format` instead of bricking with "both superblock slots corrupt"!
        let mut torn_slot0 = [0u8; SECTOR_SIZE];
        torn_slot0[0..64].fill(0xAA);
        sim.overwrite_raw_sector(sb_file, 0, &torn_slot0);
        let genesis = compute_segment_genesis_mac(0x6208, 0, 0, 1);
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id: 0x6208,
            shard_id: 0,
            voted_for: u32::MAX,
            consensus_term: 1,
            active_segment_id: 0,
            _pad: 0,
            segment_epoch: 1,
            base_lsn: 0,
            anchor_prev_mac: genesis,
            last_log_term: 0,
        };
        let sb = SuperBlockStore::open_or_format(&mut sim, &mut pool, sb_file, init_sb)
            .expect("interrupted first-boot superblock must re-format both slots cleanly");
        assert_eq!(sb.data().sequence, 1);

        let (mut wal, _) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            4 * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();

        // 2. `codex 08`: Fill SimDriver's 256-entry SQ so `maybe_seal_and_submit` fails with `WouldBlock`;
        //    WAL cursors (`next_lsn`, `next_sector_idx`, `in_flight_count`) and staged record MUST stay intact!
        let dummy_buf = pool.acquire().unwrap();
        for i in 0..256u64 {
            sim.submit_read_sector(wal_file, 0, dummy_buf, &mut pool, 0xDEAD_0000_0000_0000 | i)
                .unwrap();
        }
        wal.append_record(&mut pool, 7, 0, b"survives-wouldblock")
            .unwrap();
        let pre_mac = wal.chain_prev_mac();
        let err = wal
            .maybe_seal_and_submit(&mut sim, &mut pool)
            .expect_err("SQ full must fail submit");
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
        assert_eq!(wal.next_lsn(), 0);
        assert_eq!(wal.next_sector_idx(), 0);
        assert_eq!(wal.in_flight_count(), 0);
        assert_eq!(wal.chain_prev_mac(), pre_mac);
        assert!(wal.has_staged_records());

        // Drain the 256 dummy reads, then retry `maybe_seal_and_submit`: must seal LSN 0 cleanly!
        let mut drain_cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 32];
        let mut drained = 0usize;
        while drained < 256 {
            drained += sim.flush_and_reap(1, &mut drain_cqes).unwrap();
        }
        pool.release(dummy_buf);
        assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(0));

        // 3. `codex 62`: Inject a late stale CQE for slot 0 carrying an old LSN (`lsn = 999`) while
        //    slot 0 currently has `lsn = 0` in flight: `on_completion` MUST ignore it without retiring LSN 0!
        let stale_cqe = IoCompletion {
            user_data: encode_wal_write_user_data(0, 999),
            result: SECTOR_SIZE as i32,
        };
        assert_eq!(wal.on_completion(stale_cqe, &mut sim, &mut pool).unwrap(), None);
        assert_eq!(
            wal.local_durable_lsn(),
            None,
            "stale CQE with mismatched LSN must never mark current write durable"
        );
        assert_eq!(wal.in_flight_count(), 1);

        // Now deliver the genuine LSN 0 CQE: retires LSN 0 cleanly!
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(0));
        assert_eq!(wal.local_durable_lsn(), Some(0));

        // 4. `claude 5.7`: Fill remaining sectors `1..4` and verify `append_replicated_sector` rejects
        //    sector 4 (`== max_sectors_per_segment`) with `StorageFull` instead of writing past segment end!
        for expected in 1..4u64 {
            wal.append_record(&mut pool, 7, 0, b"fill").unwrap();
            assert_eq!(
                wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(),
                Some(expected)
            );
            assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert_eq!(
                wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(),
                Some(expected)
            );
        }
        assert_eq!(wal.next_sector_idx(), 4);
        let overflow_sector = [0u8; SECTOR_SIZE];
        let full_err = wal
            .append_replicated_sector(&mut sim, &mut pool, &overflow_sector)
            .expect_err("follower must reject sector past max_sectors_per_segment");
        assert_eq!(full_err.kind(), std::io::ErrorKind::StorageFull);
    }

    #[test]
    fn chunked_wal_recovery_multi_batch_torn_tail_and_cross_chunk_hole() {
        let mut arena = HugeArena::new(8 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 256);
        let mut sim = SimDriver::new(0xC400_2560);

        // 200-sector WAL spanning > 3 chunks of 64 sectors (256 KiB).
        let total_sectors = 200u64;
        let sb_file = sim
            .open_segment(&PathBuf::from("chunked.sb"), SUPERBLOCK_FILE_BYTES)
            .unwrap();
        let wal_file = sim
            .open_segment(&PathBuf::from("chunked.wal"), total_sectors * (SECTOR_SIZE as u64))
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let cluster_id = 0xC400_0001u64;
        let shard_id = 7u32;
        let genesis = compute_segment_genesis_mac(cluster_id, shard_id, 0, 1);
        let init_sb = SuperBlockData {
            sequence: 0,
            cluster_id,
            shard_id,
            voted_for: u32::MAX,
            consensus_term: 1,
            active_segment_id: 0,
            _pad: 0,
            segment_epoch: 1,
            base_lsn: 0,
            anchor_prev_mac: genesis,
            last_log_term: 0,
        };
        let sb = SuperBlockStore::open_or_init(&mut sim, &mut pool, sb_file, init_sb).unwrap();
        let (mut wal, _) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            total_sectors * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();

        // Write 145 valid sectors (2+ full 64-sector chunks + 17 sectors into chunk 3).
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        for i in 0..145u64 {
            let payload = format!("chunked-record-{i:04}");
            wal.append_record(&mut pool, 1, 0, payload.as_bytes()).unwrap();
            assert_eq!(wal.maybe_seal_and_submit(&mut sim, &mut pool).unwrap(), Some(i));
            let n = sim.flush_and_reap(1, &mut cqes).unwrap();
            assert_eq!(n, 1);
            assert_eq!(wal.on_completion(cqes[0], &mut sim, &mut pool).unwrap(), Some(i));
        }

        // Write sector 145 as a torn tail (half-written power-loss sector).
        let mut torn = *sim.raw_sector(wal_file, 144);
        torn[1024..].fill(0x00);
        sim.overwrite_raw_sector(wal_file, 145, &torn);

        // 1. Clean recovery stops right at torn sector 145, replaying all 145 valid sectors.
        let _ = wal;
        let mut recovered = Vec::new();
        let (_wal_rec, report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            total_sectors * (SECTOR_SIZE as u64),
            |lsn, _hdr, payload| {
                recovered.push((lsn, payload.to_vec()));
            },
        )
        .unwrap();
        assert_eq!(report.valid_sectors_replayed, 145);
        assert_eq!(report.records_replayed, 145);
        assert_eq!(report.next_lsn, 145);
        assert!(report.tail_stop_reason.is_some());
        assert_eq!(report.mid_log_corruption_hole, None);
        assert_eq!(recovered.len(), 145);
        assert_eq!(recovered[0].1, b"chunked-record-0000");
        assert_eq!(recovered[63].1, b"chunked-record-0063");
        assert_eq!(recovered[64].1, b"chunked-record-0064");
        assert_eq!(recovered[144].1, b"chunked-record-0144");

        // 2. Corrupt sector 63 (the LAST sector of chunk 0!) while sector 64+ (in chunk 1!) are intact:
        //    proves batched lookahead spans across chunk boundaries and detects the exact hole!
        sim.corrupt_sector_byte(wal_file, 63, 128, 0xFF);
        let (_wal_hole, hole_report) = SegmentedWal::open_and_recover(
            &mut sim,
            &mut pool,
            &sb,
            wal_file,
            total_sectors * (SECTOR_SIZE as u64),
            |_, _, _| {},
        )
        .unwrap();
        assert_eq!(hole_report.valid_sectors_replayed, 63);
        let hole = hole_report
            .mid_log_corruption_hole
            .expect("must detect cross-chunk mid-log corruption hole at sector 63");
        assert_eq!(hole.hole_sector_idx, 63);
        assert_eq!(hole.hole_expected_lsn, 63);
        assert_eq!(hole.higher_valid_lsn_found, 64);

        // 3. Also test real macOS `DarwinDriver` (`F_NOCACHE`) 256 KiB chunked recovery!
        #[cfg(target_os = "macos")]
        {
            use flux_io::{DarwinDriver, DurabilityMode};
            let dir = std::env::temp_dir().join(format!(
                "flux_wal_chunked_darwin_{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();

            let mut ddrv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 64);
            let d_sb_file = ddrv
                .open_segment(&dir.join("c.sb"), SUPERBLOCK_FILE_BYTES)
                .unwrap();
            let d_wal_file = ddrv
                .open_segment(&dir.join("c.wal"), 160 * (SECTOR_SIZE as u64))
                .unwrap();
            ddrv.register_dma_pool(&pool).unwrap();
            let d_sb =
                SuperBlockStore::open_or_init(&mut ddrv, &mut pool, d_sb_file, init_sb).unwrap();
            let (mut d_wal, _) = SegmentedWal::open_and_recover(
                &mut ddrv,
                &mut pool,
                &d_sb,
                d_wal_file,
                160 * (SECTOR_SIZE as u64),
                |_, _, _| {},
            )
            .unwrap();
            for i in 0..90u64 {
                d_wal
                    .append_record(&mut pool, 2, 0, &i.to_le_bytes())
                    .unwrap();
                assert_eq!(
                    d_wal.maybe_seal_and_submit(&mut ddrv, &mut pool).unwrap(),
                    Some(i)
                );
                let n = ddrv.flush_and_reap(1, &mut cqes).unwrap();
                assert_eq!(n, 1);
                assert_eq!(
                    d_wal.on_completion(cqes[0], &mut ddrv, &mut pool).unwrap(),
                    Some(i)
                );
            }
            let _ = d_wal;
            let mut d_seen = 0u64;
            let (_d_wal2, d_rep) = SegmentedWal::open_and_recover(
                &mut ddrv,
                &mut pool,
                &d_sb,
                d_wal_file,
                160 * (SECTOR_SIZE as u64),
                |lsn, _hdr, payload| {
                    assert_eq!(payload, &lsn.to_le_bytes());
                    d_seen += 1;
                },
            )
            .unwrap();
            assert_eq!(d_rep.valid_sectors_replayed, 90);
            assert_eq!(d_seen, 90);
            assert_eq!(d_rep.mid_log_corruption_hole, None);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn cas_lazy_boot_registration_zero_reads_and_lazy_corruption_detection() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 32);
        let mut sim = SimDriver::new(0xCA50_1A29);
        let arena_bytes = 16 * (SECTOR_SIZE as u64);
        let cas_file = sim
            .open_segment(&PathBuf::from("lazy_cas.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let blob_a = vec![0xAAu8; SECTOR_SIZE];
        let blob_b = vec![0xBBu8; SECTOR_SIZE];
        let mut writer = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 32).unwrap();
        let (ticket_a, wrote_a) = writer
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob_a, |_, _, _| {})
            .unwrap();
        let (ticket_b, wrote_b) = writer
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob_b, |_, _, _| {})
            .unwrap();
        assert!(wrote_a && wrote_b);
        assert_eq!(ticket_a.start_sector, 0);
        assert_eq!(ticket_b.start_sector, 1);
        drop(writer);

        // Reboot CAS arena and lazily register `ticket_a` and `ticket_b` with ZERO disk reads!
        let mut rec = Blake3CasArena::new(&mut pool, cas_file, arena_bytes, 32).unwrap();
        assert!(rec.register_recovered_ticket_lazy(&ticket_a));
        assert!(rec.register_recovered_ticket_lazy(&ticket_b));
        // Duplicate lazy registration of the same ticket is idempotent (`true`).
        assert!(rec.register_recovered_ticket_lazy(&ticket_a));
        // Conflicting stale ticket targeting sector 0 (already owned by `ticket_a`) is rejected!
        let stale_conflict = CasTicket {
            blake3_256: [0x99u8; 32],
            byte_len: SECTOR_SIZE as u32,
            start_sector: 0,
        };
        assert!(!rec.register_recovered_ticket_lazy(&stale_conflict));
        assert!(rec.contains_ticket(&ticket_a));
        // Out-of-bounds ticket is rejected!
        let oob_ticket = CasTicket {
            blake3_256: [0x77u8; 32],
            byte_len: SECTOR_SIZE as u32,
            start_sector: 16,
        };
        assert!(!rec.register_recovered_ticket_lazy(&oob_ticket));

        // Before verification, `lookup_existing` must not return unverified entries.
        assert_eq!(rec.lookup_existing(&blob_a), None);

        // `get_blob_into` lazily verifies BLAKE3 on read and promotes `verified_on_disk = true`!
        let mut out_a = vec![0u8; SECTOR_SIZE];
        rec.get_blob_into(&mut sim, &mut pool, &ticket_a, &mut out_a)
            .unwrap();
        assert_eq!(out_a, blob_a);
        assert_eq!(rec.lookup_existing(&blob_a), Some(ticket_a));

        // Corrupt sector 1 (`ticket_b`) on disk: lazy read catches corruption, and lazy dedup
        // evicts stale entry and writes fresh bytes cleanly!
        sim.corrupt_sector_byte(cas_file, 1, 500, 0xFF);
        let mut out_b = vec![0u8; SECTOR_SIZE];
        assert!(rec
            .get_blob_into(&mut sim, &mut pool, &ticket_b, &mut out_b)
            .is_err());
        let (new_tb, rewrote_b) = rec
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob_b, |_, _, _| {})
            .unwrap();
        assert!(rewrote_b);
        rec.get_blob_into(&mut sim, &mut pool, &new_tb, &mut out_b)
            .unwrap();
        assert_eq!(out_b, blob_b);
    }

    #[test]
    fn cas_auto_grow_and_crash_recovery_preserves_all_pre_and_post_growth_blobs() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xCA50_6207);
        let path = PathBuf::from("auto_grow.cas");
        let initial_bytes: u64 = 1024 * 1024; // 1 MiB (256 sectors)
        let max_bytes: u64 = 4 * 1024 * 1024; // 4 MiB (1024 sectors)

        let (cas_file, opened_len) = sim.open_segment_at_least(&path, initial_bytes).unwrap();
        assert_eq!(opened_len, initial_bytes);
        sim.register_dma_pool(&pool).unwrap();

        let mut cas = Blake3CasArena::open(&sim, &mut pool, cas_file, initial_bytes, 256).unwrap();
        cas.set_max_arena_bytes(max_bytes).unwrap();
        assert_eq!(cas.max_sectors(), 256);
        assert_eq!(cas.hard_max_sectors(), 1024);

        // Write 40 x 64 KiB distinct blobs (2.5 MiB total > 1 MiB initial arena) with all pinned!
        let mut payloads: Vec<Vec<u8>> = Vec::new();
        let mut tickets: Vec<CasTicket> = Vec::new();
        for i in 0..40usize {
            let mut blob = vec![0u8; 64 * 1024];
            for (idx, b) in blob.iter_mut().enumerate() {
                *b = ((idx.wrapping_mul(17) ^ i.wrapping_mul(31)) & 0xFF) as u8;
            }
            let (ticket, newly_written) = cas
                .put_blob_tracked_with_gc(&mut sim, &mut pool, &blob, |bm, max_sec, _| {
                    for t in &tickets {
                        let secs = (t.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bm,
                            t.start_sector as u64,
                            secs,
                            max_sec,
                        );
                    }
                })
                .unwrap();
            assert!(newly_written);
            tickets.push(ticket);
            payloads.push(blob);
        }

        // Arena must have doubled twice: 1 MiB -> 2 MiB -> 4 MiB.
        assert_eq!(cas.grow_count(), 2);
        assert_eq!(cas.max_sectors(), 1024);
        assert_eq!(sim.segment_len(cas_file).unwrap(), max_bytes);

        // Hot-path write after growth (when free space exists) must remain strictly 0 allocs!
        let hot_blob = vec![0xE7u8; 8 * 1024];
        let mut hot_readback = vec![0u8; 8 * 1024];
        let guard = ZeroAllocScope::enter("cas_post_grow_hot_put_and_get");
        let (hot_ticket, hot_wrote) = cas
            .put_blob_tracked_with_gc(&mut sim, &mut pool, &hot_blob, |bm, max_sec, _| {
                for t in &tickets {
                    let secs = (t.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                    Blake3CasArena::mark_sector_range_in_bitmap(
                        bm,
                        t.start_sector as u64,
                        secs,
                        max_sec,
                    );
                }
            })
            .unwrap();
        assert!(hot_wrote);
        cas.get_blob_into(&mut sim, &mut pool, &hot_ticket, &mut hot_readback)
            .unwrap();
        guard.verify();
        assert_eq!(hot_readback, hot_blob);

        // Simulate sudden crash (`kill -9`) and reboot with the ORIGINAL `1 MiB` initial size!
        drop(cas);
        sim.simulate_power_loss_reset();

        let (rec_file, rec_len) = sim.open_segment_at_least(&path, initial_bytes).unwrap();
        assert_eq!(rec_len, max_bytes, "reopen must preserve grown 4 MiB file");
        let mut rec = Blake3CasArena::open(&sim, &mut pool, rec_file, initial_bytes, 256).unwrap();
        rec.set_max_arena_bytes(max_bytes).unwrap();
        assert_eq!(rec.max_sectors(), 1024);
        assert!(rec.max_entries() >= 1024);

        for t in &tickets {
            rec.replay_recovered_ticket(*t);
        }
        rec.replay_recovered_ticket(hot_ticket);

        // Verify ALL 40 pre- and post-growth blobs + hot blob read back with exact BLAKE3 match!
        let mut out = vec![0u8; 64 * 1024];
        for (i, (t, expected)) in tickets.iter().zip(payloads.iter()).enumerate() {
            rec.get_blob_into(&mut sim, &mut pool, t, &mut out)
                .unwrap_or_else(|e| panic!("failed reading recovered blob {i}: {e}"));
            assert_eq!(&out, expected, "blob {i} payload mismatch after crash recovery");
        }
        let mut out_hot = vec![0u8; 8 * 1024];
        rec.get_blob_into(&mut sim, &mut pool, &hot_ticket, &mut out_hot)
            .unwrap();
        assert_eq!(out_hot, hot_blob);
    }

    #[test]
    fn cas_reserved_completion_headroom_rejects_admission_while_allowing_completions() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xCA50_9208);
        let arena_bytes: u64 = 1024 * 1024; // 1 MiB = 256 sectors; 8% reserved = 20 sectors -> limit = 236
        let (cas_file, _) = sim
            .open_segment_at_least(&PathBuf::from("headroom.cas"), arena_bytes)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();

        let mut cas = Blake3CasArena::open(&sim, &mut pool, cas_file, arena_bytes, 256).unwrap();
        assert_eq!(Blake3CasArena::reserved_completion_sectors(256), 20);
        assert!(cas.is_at_hard_ceiling());
        assert!(cas.has_admission_headroom());

        // Pin 29 x 32 KiB blobs = 232 sectors (<= 236 admission limit).
        let mut pinned: Vec<CasTicket> = Vec::new();
        for i in 0..29usize {
            let mut blob = vec![(i as u8).wrapping_add(1); 32 * 1024];
            blob[0] = i as u8;
            let (t, _) = cas
                .put_blob_tracked_with_gc_priority(
                    &mut sim,
                    &mut pool,
                    &blob,
                    false,
                    |bm, max_sec, _| {
                        for pt in &pinned {
                            let secs = (pt.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                            Blake3CasArena::mark_sector_range_in_bitmap(
                                bm,
                                pt.start_sector as u64,
                                secs,
                                max_sec,
                            );
                        }
                    },
                )
                .unwrap();
            pinned.push(t);
        }

        // Attempting another 32 KiB admission blob (232 + 8 = 240 > 236) MUST fail with StorageFull!
        let rejected_blob = vec![0xAAu8; 32 * 1024];
        let err = cas
            .put_blob_tracked_with_gc_priority(
                &mut sim,
                &mut pool,
                &rejected_blob,
                false,
                |bm, max_sec, _| {
                    for pt in &pinned {
                        let secs = (pt.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bm,
                            pt.start_sector as u64,
                            secs,
                            max_sec,
                        );
                    }
                },
            )
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);

        // Completion-priority (`allow_headroom = true`) MUST succeed inside the reserved 8% headroom!
        let completion_blob = vec![0xBBu8; 16 * 1024]; // 4 sectors -> 236 total, then another 16 KiB -> 240!
        let (comp_t1, _) = cas
            .put_blob_tracked_with_gc_priority(
                &mut sim,
                &mut pool,
                &completion_blob,
                true,
                |bm, max_sec, _| {
                    for pt in &pinned {
                        let secs = (pt.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bm,
                            pt.start_sector as u64,
                            secs,
                            max_sec,
                        );
                    }
                },
            )
            .unwrap();
        pinned.push(comp_t1);
        assert!(!cas.has_admission_headroom());

        let completion_blob2 = vec![0xCCu8; 16 * 1024];
        let (_comp_t2, _) = cas
            .put_blob_tracked_with_gc_priority(
                &mut sim,
                &mut pool,
                &completion_blob2,
                true,
                |bm, max_sec, _| {
                    for pt in &pinned {
                        let secs = (pt.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bm,
                            pt.start_sector as u64,
                            secs,
                            max_sec,
                        );
                    }
                },
            )
            .unwrap();

        // Once completed workflows release their pins, GC reclaims space and admission succeeds!
        pinned.truncate(10);
        let (admitted_after_gc, _) = cas
            .put_blob_tracked_with_gc_priority(
                &mut sim,
                &mut pool,
                &rejected_blob,
                false,
                |bm, max_sec, _| {
                    for pt in &pinned {
                        let secs = (pt.byte_len as u64).div_ceil(SECTOR_SIZE as u64).max(1);
                        Blake3CasArena::mark_sector_range_in_bitmap(
                            bm,
                            pt.start_sector as u64,
                            secs,
                            max_sec,
                        );
                    }
                },
            )
            .unwrap();
        let mut check_buf = vec![0u8; rejected_blob.len()];
        cas.get_blob_into(&mut sim, &mut pool, &admitted_after_gc, &mut check_buf)
            .unwrap();
        assert_eq!(check_buf, rejected_blob);
    }
}

//! `flux-io`: Bare-metal memory arenas (`HugeArena`, `DmaBufferPool`, `FixedSlab`),
//! thread-per-core CPU topology pinning, post-boot zero-allocation enforcement, and
//! monomorphized `IoDriver` backends (`SimDriver`, `DarwinDriver`, `UringDriver`).

#![deny(unsafe_op_in_unsafe_fn)]

pub mod alloc_guard;
pub mod arena;
pub mod driver;
pub mod topology;

pub use alloc_guard::{
    global_alloc_count, thread_alloc_stats, FluxCountingAllocator, ThreadAllocStats, ZeroAllocScope,
};
pub use arena::{DmaBufferPool, DmaPage4K, FixedSlab, HugeArena, HUGEPAGE_2M, INVALID_SLAB_IDX, SECTOR_SIZE};
#[cfg(target_os = "macos")]
pub use driver::DarwinDriver;
#[cfg(target_os = "linux")]
pub use driver::UringDriver;
pub use driver::{DurabilityMode, FileSlot, IoCompletion, IoDriver, SimDriver, SimFault};
pub use topology::{
    detected_core_count, pin_current_thread_to_core, route_virtual_shard, shard_to_core,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[global_allocator]
    static GLOBAL: FluxCountingAllocator = FluxCountingAllocator;

    #[test]
    fn arena_slab_and_dma_pool_zero_alloc_hot_path() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).expect("arena mmap");
        let mut pool = DmaBufferPool::from_arena(&mut arena, 64);
        let mut slab = FixedSlab::<[u64; 8]>::from_arena(&mut arena, 1024);
        arena.seal();

        let guard = ZeroAllocScope::enter("slab_and_dma_hot_path");
        let b0 = pool.acquire().unwrap();
        let b1 = pool.acquire().unwrap();
        pool.page_mut(b0).bytes[0] = 0xAA;
        pool.page_mut(b1).bytes[4095] = 0x55;
        assert_eq!(pool.page(b0).bytes[0], 0xAA);
        pool.release(b1);
        pool.release(b0);

        let s0 = slab.insert([42u64; 8]).unwrap();
        let s1 = slab.insert([99u64; 8]).unwrap();
        assert_eq!(slab.get(s0).unwrap()[0], 42);
        assert_eq!(slab.remove(s0).unwrap()[0], 42);
        let s2 = slab.insert([7u64; 8]).unwrap();
        assert_eq!(s2, s0, "LIFO free-list must reuse hot cache slot");
        assert_eq!(slab.remove(s1).unwrap()[0], 99);
        assert_eq!(slab.remove(s2).unwrap()[0], 7);
        guard.verify();
    }

    #[test]
    fn shard_routing_co_locates_all_branches() {
        let root_id = 0x0192_8374_6556_7788_99AA_BBCC_DDEE_FF01u128;
        let s0 = route_virtual_shard(1, root_id, 4096);
        for _ in 0..100 {
            assert_eq!(route_virtual_shard(1, root_id, 4096), s0);
        }
        assert!(s0 < 4096);
        let _ = pin_current_thread_to_core(0);
    }

    #[test]
    fn sim_driver_torn_write_and_bitflip_mechanics() {
        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let mut sim = SimDriver::new(12345);
        let slot = sim
            .open_segment(&PathBuf::from("shard0.wal"), 64 * 4096)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        arena.seal();

        let guard = ZeroAllocScope::enter("sim_driver_io");
        let wbuf = pool.acquire().unwrap();
        pool.page_mut(wbuf).bytes.fill(0xCC);
        sim.submit_write_sector_fua(slot, 0, wbuf, &pool, 1).unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, 4096);

        // Now inject a torn write at sector 0 (only 100 bytes of 0xFF land, leaving 3996 bytes of 0xCC).
        sim.inject_fault(SimFault::TornWrite {
            file: slot,
            sector_idx: 0,
            valid_prefix_bytes: 100,
        });
        pool.page_mut(wbuf).bytes.fill(0xFF);
        sim.submit_write_sector_fua(slot, 0, wbuf, &pool, 2).unwrap();
        let n = sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].result, -libc::EIO);

        let rbuf = pool.acquire().unwrap();
        sim.submit_read_sector(slot, 0, rbuf, &mut pool, 3).unwrap();
        sim.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(pool.page(rbuf).bytes[99], 0xFF);
        assert_eq!(pool.page(rbuf).bytes[100], 0xCC);
        pool.release(rbuf);
        pool.release(wbuf);
        guard.verify();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn darwin_driver_fnocache_preallocated_sector_roundtrip() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_darwin_test_{}.wal",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);

        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let mut drv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 32);
        let slot = drv.open_segment(&tmp_path, 16 * 4096).unwrap();
        drv.register_dma_pool(&pool).unwrap();
        arena.seal();

        let guard = ZeroAllocScope::enter("darwin_driver_hot_io");
        let wbuf = pool.acquire().unwrap();
        pool.page_mut(wbuf).bytes.fill(0xA5);
        drv.submit_write_sector_fua(slot, 4096, wbuf, &pool, 77).unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        let n = drv.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].user_data, 77);
        assert_eq!(cqes[0].result, 4096);

        let rbuf = pool.acquire().unwrap();
        drv.submit_read_sector(slot, 4096, rbuf, &mut pool, 88).unwrap();
        let n = drv.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].user_data, 88);
        assert_eq!(pool.page(rbuf).bytes[0], 0xA5);
        assert_eq!(pool.page(rbuf).bytes[4095], 0xA5);
        pool.release(rbuf);
        pool.release(wbuf);
        guard.verify();

        drop(drv);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_uring_driver_single_issuer_defer_taskrun_roundtrip() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_uring_test_{}.wal",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);

        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let mut drv = UringDriver::new(128).expect("io_uring setup (SINGLE_ISSUER | DEFER_TASKRUN)");
        let slot = drv.open_segment(&tmp_path, 16 * 4096).unwrap();
        drv.register_dma_pool(&pool).expect("IORING_REGISTER_BUFFERS");
        arena.seal();

        let guard = ZeroAllocScope::enter("linux_uring_hot_io");
        let wbuf = pool.acquire().unwrap();
        pool.page_mut(wbuf).bytes.fill(0x5A);
        drv.submit_write_sector_fua(slot, 4096, wbuf, &pool, 901)
            .unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        let n = drv.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].user_data, 901);
        assert_eq!(cqes[0].result, 4096);

        let rbuf = pool.acquire().unwrap();
        drv.submit_read_sector(slot, 4096, rbuf, &mut pool, 902)
            .unwrap();
        let n = drv.flush_and_reap(1, &mut cqes).unwrap();
        assert_eq!(n, 1);
        assert_eq!(cqes[0].user_data, 902);
        assert_eq!(pool.page(rbuf).bytes[0], 0x5A);
        assert_eq!(pool.page(rbuf).bytes[4095], 0x5A);
        pool.release(rbuf);
        pool.release(wbuf);
        guard.verify();

        drop(drv);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_uring_driver_batch32_cqe_reap_no_drop() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_uring_batch32_{}.wal",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);

        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 64);
        let mut drv = UringDriver::new(128).expect("io_uring setup");
        let slot = drv.open_segment(&tmp_path, 64 * 4096).unwrap();
        drv.register_dma_pool(&pool).expect("IORING_REGISTER_BUFFERS");
        arena.seal();

        let mut bufs = Vec::with_capacity(32);
        for i in 0..32u64 {
            let b = pool.acquire().unwrap();
            pool.page_mut(b).bytes.fill((i as u8) ^ 0x3C);
            drv.submit_write_sector_fua(slot, i * 4096, b, &pool, 10_000 + i)
                .unwrap();
            bufs.push(b);
        }

        // Reap 32 completions through a narrow 8-slot slice (`out.len() == 8 < 32`) to prove
        // zero CQEs are dropped at slice-capacity boundaries!
        let mut seen = [false; 32];
        let mut total = 0usize;
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 8];
        while total < 32 {
            let n = drv.flush_and_reap(1, &mut cqes).unwrap();
            assert!(n > 0 && n <= 8);
            for cqe in &cqes[..n] {
                assert_eq!(cqe.result, 4096);
                let idx = (cqe.user_data - 10_000) as usize;
                assert!(!seen[idx], "duplicate CQE index {idx}");
                seen[idx] = true;
                total += 1;
            }
        }
        assert!(seen.iter().all(|&x| x), "missing CQE in 32-write batch");

        for b in bufs {
            pool.release(b);
        }
        drop(drv);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_uring_driver_contiguous_blob_unaligned_odirect_roundtrip() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_uring_blob_{}.cas",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);

        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut drv = UringDriver::new(128).expect("io_uring setup");
        let slot = drv.open_segment(&tmp_path, 128 * 4096).unwrap();
        drv.register_dma_pool(&pool).expect("IORING_REGISTER_BUFFERS");
        arena.seal();

        // 140,117-byte unaligned payload (> 2 x 64 KiB AlignedReadBounce windows) stored at sector 3
        let mut payload = vec![0u8; 140_117];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i.wrapping_mul(31) ^ (i >> 7)) & 0xFF) as u8;
        }
        let scratch = pool.acquire().unwrap();
        drv.write_contiguous_blob_fua(slot, 3 * 4096, &payload, scratch, &mut pool, 20_000)
            .expect("O_DIRECT write_contiguous_blob_fua");

        // Allocate an intentionally unaligned slice (`&mut raw[3..3 + 140_117]`) to prove
        // `AlignedReadBounce` handles arbitrary destination pointer & length alignment under `O_DIRECT`!
        let mut raw = vec![0u8; 140_117 + 17];
        drv.read_contiguous_blob(slot, 3 * 4096, &mut raw[3..3 + 140_117], scratch, &mut pool)
            .expect("O_DIRECT read_contiguous_blob");
        assert_eq!(&raw[3..3 + 140_117], payload.as_slice());

        pool.release(scratch);
        drop(drv);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn darwin_driver_open_segment_refuses_destructive_truncation() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_darwin_oversize_{}.wal",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);
        std::fs::write(&tmp_path, vec![0xDEu8; 24 * 4096]).unwrap();
        assert_eq!(std::fs::metadata(&tmp_path).unwrap().len(), 24 * 4096);

        let mut drv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 16);
        let err = drv
            .open_segment(&tmp_path, 16 * 4096)
            .expect_err("open_segment must refuse destructive truncation of larger segment");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(
            std::fs::metadata(&tmp_path).unwrap().len(),
            24 * 4096,
            "existing larger segment file must remain completely untouched"
        );
        drop(drv);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[test]
    fn codex73_sim_driver_power_loss_drops_unreaped_writes_and_supports_torn_prefix() {
        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let mut sim = SimDriver::new(0xC0DE_0073);
        let slot = sim
            .open_segment(&PathBuf::from("powerloss.wal"), 16 * 4096)
            .unwrap();
        // Reopening with smaller size must also fail on SimDriver (`codex 02`).
        let shrink_err = sim
            .open_segment(&PathBuf::from("powerloss.wal"), 8 * 4096)
            .expect_err("SimDriver must refuse destructive segment truncation");
        assert_eq!(shrink_err.kind(), std::io::ErrorKind::InvalidInput);
        sim.register_dma_pool(&pool).unwrap();
        arena.seal();

        let guard = ZeroAllocScope::enter("sim_driver_powerloss_volatile");
        let wbuf = pool.acquire().unwrap();
        let rbuf = pool.acquire().unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // 1. Durable baseline write at sector 0 (0x11) reaped before crash.
        pool.page_mut(wbuf).bytes.fill(0x11);
        sim.submit_write_sector_fua(slot, 0, wbuf, &pool, 1).unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert_eq!(sim.raw_sector(slot, 0)[0], 0x11);

        // 2. Submit in-flight FUA write (0x22) WITHOUT reaping, then simulate power loss:
        //    must NOT land on simulated NAND!
        pool.page_mut(wbuf).bytes.fill(0x22);
        sim.submit_write_sector_fua(slot, 0, wbuf, &pool, 2).unwrap();
        assert_eq!(
            sim.raw_sector(slot, 0)[0],
            0x11,
            "submitted write must remain volatile until reaped"
        );
        sim.simulate_power_loss_reset();
        assert_eq!(
            sim.raw_sector(slot, 0)[0],
            0x11,
            "power loss must drop un-reaped in-flight FUA write"
        );

        // 3. Submit unflushed write (0x33), reap CQE WITHOUT calling `sync_file_data`, then crash:
        //    visible to reads before crash, dropped by `simulate_power_loss_reset`!
        pool.page_mut(wbuf).bytes.fill(0x33);
        sim.submit_write_sector_unflushed(slot, 4096, wbuf, &pool, 3)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        sim.submit_read_sector(slot, 4096, rbuf, &mut pool, 4)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert_eq!(pool.page(rbuf).bytes[0], 0x33);
        sim.simulate_power_loss_reset();
        assert_eq!(
            sim.raw_sector(slot, 1)[0],
            0x00,
            "unflushed page-cache write without fdatasync must be lost on power loss"
        );

        // 4. Armed partial/torn write on power loss writes ONLY the valid prefix.
        sim.set_power_loss_torn_bytes(Some(128));
        pool.page_mut(wbuf).bytes.fill(0x99);
        sim.submit_write_sector_fua(slot, 0, wbuf, &pool, 5).unwrap();
        sim.simulate_power_loss_reset();
        assert_eq!(sim.raw_sector(slot, 0)[127], 0x99);
        assert_eq!(sim.raw_sector(slot, 0)[128], 0x11);

        pool.release(rbuf);
        pool.release(wbuf);
        guard.verify();
    }

    #[test]
    fn arena_drop_before_slab_and_pool_is_uaf_safe() {
        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 4);
        let mut slab = FixedSlab::<String>::from_arena(&mut arena, 16);
        let idx = slab.insert(String::from("survives-arena-drop")).unwrap();
        let buf = pool.acquire().unwrap();
        pool.page_mut(buf).bytes[0] = 0x7F;

        // Drop `HugeArena` BEFORE `DmaBufferPool` and `FixedSlab<String>`!
        drop(arena);

        assert_eq!(pool.page(buf).bytes[0], 0x7F);
        assert_eq!(slab.get(idx).map(String::as_str), Some("survives-arena-drop"));
        pool.release(buf);
        drop(slab);
        drop(pool);
    }

    #[test]
    fn r2_track_a_tagged_reap_stashes_interleaved_cqes_zero_alloc() {
        let mut arena = HugeArena::new(4 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 16);
        let mut sim = SimDriver::new(0xA2_C0DE);
        let wal_slot = sim
            .open_segment(&PathBuf::from("stashing.wal"), 16 * 4096)
            .unwrap();
        let cold_slot = sim
            .open_segment(&PathBuf::from("stashing.cold"), 16 * 4096)
            .unwrap();
        let cas_slot = sim
            .open_segment(&PathBuf::from("stashing.cas"), 16 * 4096)
            .unwrap();
        sim.register_dma_pool(&pool).unwrap();
        arena.seal();

        let blob = [0x7Bu8; 6_000];
        let mut read_back = [0u8; 6_000];

        let guard = ZeroAllocScope::enter("sim_driver_cqe_stashing");
        let w0 = pool.acquire().unwrap();
        let w1 = pool.acquire().unwrap();
        let c_buf = pool.acquire().unwrap();
        let scratch = pool.acquire().unwrap();
        pool.page_mut(w0).bytes.fill(0x11);
        pool.page_mut(w1).bytes.fill(0x22);
        pool.page_mut(c_buf).bytes.fill(0x33);

        // Queue two WAL writes BEFORE issuing synchronous cold-sector & CAS blob helpers.
        let wal_ud_0 = 0x5741_0000_0000_0001u64;
        let wal_ud_1 = 0x5741_0000_0000_0002u64;
        let cold_ud = 0xC01D_8000_0000_0000u64;
        sim.submit_write_sector_fua(wal_slot, 0, w0, &pool, wal_ud_0)
            .unwrap();
        sim.submit_write_sector_fua(wal_slot, 4096, w1, &pool, wal_ud_1)
            .unwrap();
        sim.submit_write_sector_fua(cold_slot, 0, c_buf, &pool, cold_ud)
            .unwrap();

        let cold_cqe = sim
            .flush_and_reap_tagged(cold_ud, "cold write failed")
            .unwrap();
        assert_eq!(cold_cqe.user_data, cold_ud);
        assert_eq!(cold_cqe.result, 4096);

        // Also run contiguous CAS write + read while `wal_ud_0` and `wal_ud_1` sit in `stashed_cqes`!
        sim.write_contiguous_blob_fua(cas_slot, 0, &blob, scratch, &mut pool, 0xCA50_0001)
            .unwrap();
        sim.read_contiguous_blob(cas_slot, 0, &mut read_back, scratch, &mut pool)
            .unwrap();
        assert_eq!(read_back, blob);

        // Both stashed WAL CQEs MUST still be returned intact on the next `flush_and_reap`!
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];
        let n = sim.flush_and_reap(2, &mut cqes).unwrap();
        assert_eq!(n, 2);
        assert_eq!(cqes[0].user_data, wal_ud_0);
        assert_eq!(cqes[1].user_data, wal_ud_1);
        assert_eq!(cqes[0].result, 4096);
        assert_eq!(cqes[1].result, 4096);

        pool.release(scratch);
        pool.release(c_buf);
        pool.release(w1);
        pool.release(w0);
        guard.verify();

        #[cfg(target_os = "macos")]
        {
            let dir = std::env::temp_dir().join(format!("flux_io_cqe_stash_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let mut ddrv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 32);
            let dw = ddrv.open_segment(&dir.join("d.wal"), 8 * 4096).unwrap();
            let dc = ddrv.open_segment(&dir.join("d.cold"), 8 * 4096).unwrap();
            ddrv.register_dma_pool(&pool).unwrap();

            let dguard = ZeroAllocScope::enter("darwin_driver_cqe_stashing");
            let b_wal = pool.acquire().unwrap();
            let b_cold = pool.acquire().unwrap();
            pool.page_mut(b_wal).bytes.fill(0x44);
            pool.page_mut(b_cold).bytes.fill(0x55);
            ddrv.submit_write_sector_fua(dw, 0, b_wal, &pool, wal_ud_0)
                .unwrap();
            ddrv.submit_write_sector_fua(dc, 0, b_cold, &pool, cold_ud)
                .unwrap();
            let c_done = ddrv
                .flush_and_reap_tagged(cold_ud, "darwin cold write failed")
                .unwrap();
            assert_eq!(c_done.user_data, cold_ud);
            let dn = ddrv.flush_and_reap(1, &mut cqes).unwrap();
            assert_eq!(dn, 1);
            assert_eq!(cqes[0].user_data, wal_ud_0);
            pool.release(b_cold);
            pool.release(b_wal);
            dguard.verify();
            drop(ddrv);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn drivers_are_strict_unless_built_otherwise() {
        assert_eq!(SimDriver::new(7).durability(), DurabilityMode::StrictFua);
        #[cfg(target_os = "macos")]
        for mode in [DurabilityMode::StrictFua, DurabilityMode::DirectNoCacheOnly] {
            assert_eq!(DarwinDriver::new(mode, 8).durability(), mode);
        }
    }

    #[test]
    fn a_companion_file_is_synced_in_either_mode() {
        use std::io::Write;

        for mode in [DurabilityMode::StrictFua, DurabilityMode::DirectNoCacheOnly] {
            let path = std::env::temp_dir().join(format!(
                "flux_io_sync_file_{}_{mode:?}.bin",
                std::process::id()
            ));
            let mut file = std::fs::File::create(&path).unwrap();
            file.write_all(b"journal frame").unwrap();
            mode.sync_file(&file).unwrap();
            drop(file);
            assert_eq!(std::fs::read(&path).unwrap(), b"journal frame");
            let _ = std::fs::remove_file(&path);
        }
    }

    #[test]
    fn sim_driver_grow_segment_and_open_segment_at_least_preserves_data_and_faults() {
        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let mut sim = SimDriver::new(0x6207_0001);
        let path = PathBuf::from("growable.cas");
        let (slot, initial_len) = sim.open_segment_at_least(&path, 16 * 4096).unwrap();
        assert_eq!(initial_len, 16 * 4096);
        assert_eq!(sim.segment_len(slot).unwrap(), 16 * 4096);
        sim.register_dma_pool(&pool).unwrap();

        let wbuf = pool.acquire().unwrap();
        let rbuf = pool.acquire().unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        // Write sector 15 (last sector before grow).
        pool.page_mut(wbuf).bytes.fill(0x3A);
        sim.submit_write_sector_fua(slot, 15 * 4096, wbuf, &pool, 1)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert_eq!(cqes[0].result, 4096);

        // Shrink and misaligned grows must be rejected.
        assert_eq!(
            sim.grow_segment(slot, 8 * 4096).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            sim.grow_segment(slot, 16 * 4096 + 1).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );

        // Grow in-place to 64 sectors and write sector 63.
        sim.grow_segment(slot, 64 * 4096).unwrap();
        assert_eq!(sim.segment_len(slot).unwrap(), 64 * 4096);

        pool.page_mut(wbuf).bytes.fill(0xC5);
        sim.submit_write_sector_fua(slot, 63 * 4096, wbuf, &pool, 2)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert_eq!(cqes[0].result, 4096);

        // Re-open with smaller `min_size_bytes` via `open_segment_at_least`: must NOT truncate!
        let (slot2, reopened_len) = sim.open_segment_at_least(&path, 16 * 4096).unwrap();
        assert_eq!(slot2, slot);
        assert_eq!(reopened_len, 64 * 4096);

        // Verify pre-growth sector 15 and post-growth sector 63 both read back intact.
        sim.submit_read_sector(slot2, 15 * 4096, rbuf, &mut pool, 3)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert!(pool.page(rbuf).bytes.iter().all(|&b| b == 0x3A));

        sim.submit_read_sector(slot2, 63 * 4096, rbuf, &mut pool, 4)
            .unwrap();
        assert_eq!(sim.flush_and_reap(1, &mut cqes).unwrap(), 1);
        assert!(pool.page(rbuf).bytes.iter().all(|&b| b == 0xC5));

        pool.release(rbuf);
        pool.release(wbuf);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn darwin_driver_grow_segment_and_open_segment_at_least_roundtrip() {
        let tmp_path = std::env::temp_dir().join(format!(
            "flux_io_darwin_grow_{}.cas",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_path);

        let mut arena = HugeArena::new(2 * 1024 * 1024).unwrap();
        let mut pool = DmaBufferPool::from_arena(&mut arena, 8);
        let wbuf = pool.acquire().unwrap();
        let rbuf = pool.acquire().unwrap();
        let mut cqes = [IoCompletion {
            user_data: 0,
            result: 0,
        }; 4];

        {
            let mut drv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 32);
            let (slot, len0) = drv.open_segment_at_least(&tmp_path, 16 * 4096).unwrap();
            assert_eq!(len0, 16 * 4096);
            drv.register_dma_pool(&pool).unwrap();

            pool.page_mut(wbuf).bytes.fill(0x4E);
            drv.submit_write_sector_fua(slot, 15 * 4096, wbuf, &pool, 10)
                .unwrap();
            assert_eq!(drv.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert_eq!(cqes[0].result, 4096);

            // Grow to 64 sectors in-place, preserving `FileSlot`.
            drv.grow_segment(slot, 64 * 4096).unwrap();
            assert_eq!(drv.segment_len(slot).unwrap(), 64 * 4096);
            assert_eq!(std::fs::metadata(&tmp_path).unwrap().len(), 64 * 4096);

            pool.page_mut(wbuf).bytes.fill(0x91);
            drv.submit_write_sector_fua(slot, 63 * 4096, wbuf, &pool, 11)
                .unwrap();
            assert_eq!(drv.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert_eq!(cqes[0].result, 4096);
        }

        // Reopen with smaller requested `min_size_bytes`: must adopt full 64-sector length!
        {
            let mut drv = DarwinDriver::new(DurabilityMode::DirectNoCacheOnly, 32);
            let (slot, len1) = drv.open_segment_at_least(&tmp_path, 16 * 4096).unwrap();
            assert_eq!(len1, 64 * 4096);
            drv.register_dma_pool(&pool).unwrap();

            drv.submit_read_sector(slot, 15 * 4096, rbuf, &mut pool, 12)
                .unwrap();
            assert_eq!(drv.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert!(pool.page(rbuf).bytes.iter().all(|&b| b == 0x4E));

            drv.submit_read_sector(slot, 63 * 4096, rbuf, &mut pool, 13)
                .unwrap();
            assert_eq!(drv.flush_and_reap(1, &mut cqes).unwrap(), 1);
            assert!(pool.page(rbuf).bytes.iter().all(|&b| b == 0x91));
        }

        pool.release(rbuf);
        pool.release(wbuf);
        let _ = std::fs::remove_file(&tmp_path);
    }
}

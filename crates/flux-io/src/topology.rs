//! Deterministic shard-to-core routing (`xxh3_64`) and OS thread-per-core CPU affinity pinning.

use std::io;
use xxhash_rust::xxh3::xxh3_64;

/// Deterministically map `(namespace_id, root_exec_id)` to a virtual shard in `0..num_shards`.
///
/// Crucially, `branch_id` is intentionally excluded so a root workflow and all `N` branches
/// forked via `workflow.fork(N)` live permanently on the exact same shard and physical CPU core.
#[inline]
pub fn route_virtual_shard(namespace_id: u32, root_exec_id: u128, num_shards: u32) -> u32 {
    debug_assert!(num_shards > 0 && num_shards.is_power_of_two());
    let mut key = [0u8; 20];
    key[0..4].copy_from_slice(&namespace_id.to_le_bytes());
    key[4..20].copy_from_slice(&root_exec_id.to_le_bytes());
    let hash = xxh3_64(&key);
    if num_shards.is_power_of_two() {
        (hash as u32) & (num_shards - 1)
    } else {
        (hash % (num_shards as u64)) as u32
    }
}

/// Deterministically map a virtual shard ID onto an owning physical core ID (`0..num_cores`).
#[inline]
pub const fn shard_to_core(shard_id: u32, num_cores: u32) -> u32 {
    shard_id % num_cores
}

/// Query available logical/physical CPU parallelism on the host.
pub fn detected_core_count() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// Pin or affinity-hint the calling OS thread to `core_id`.
///
/// - **Linux:** Hard CPU affinity mask via `libc::sched_setaffinity`.
/// - **macOS:** Interactive QoS elevation (`QOS_CLASS_USER_INTERACTIVE`) + Mach thread affinity tag
///   so XNU keeps the shard thread hot on an M-series performance core cluster.
pub fn pin_current_thread_to_core(core_id: usize) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: Zeroed `cpu_set_t` manipulated with standard libc macros for current thread (`pid = 0`).
        unsafe {
            let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut cpuset);
            libc::CPU_SET(core_id % libc::CPU_SETSIZE as usize, &mut cpuset);
            let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &cpuset);
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    {
        // Elevate shard worker thread to P-core `QOS_CLASS_USER_INTERACTIVE` and set Mach affinity tag.
        const THREAD_AFFINITY_POLICY: libc::c_uint = 4;
        #[repr(C)]
        struct ThreadAffinityPolicyData {
            affinity_tag: libc::integer_t,
        }

        unsafe extern "C" {
            fn thread_policy_set(
                thread: libc::mach_port_t,
                flavor: libc::c_uint,
                policy_info: *const libc::integer_t,
                count: libc::mach_msg_type_number_t,
            ) -> libc::kern_return_t;
        }

        // SAFETY: Valid pthread QoS call and Mach thread port for calling thread.
        unsafe {
            let _ = libc::pthread_set_qos_class_self_np(
                libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE,
                0,
            );
            let mach_thread = libc::pthread_mach_thread_np(libc::pthread_self());
            let policy = ThreadAffinityPolicyData {
                affinity_tag: (core_id as libc::integer_t) + 1,
            };
            let _ = thread_policy_set(
                mach_thread,
                THREAD_AFFINITY_POLICY,
                (&policy as *const ThreadAffinityPolicyData).cast::<libc::integer_t>(),
                1,
            );
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = core_id;
        Ok(())
    }
}

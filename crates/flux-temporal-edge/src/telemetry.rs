//! Production Crash Forensics (`MAP_SHARED` NVMe Flight Recorder + Panic Hook + Unclean Exit Detector)
//! and Real-Time gRPC Per-Method / Per-Tenant Error & Latency Telemetry.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const FLIGHT_SLOTS: usize = 64;
const FLIGHT_MAGIC: &[u8; 8] = b"FLUXFLT1";
const MAX_IN_MEMORY_ERRORS: usize = 500;
const MAX_IN_MEMORY_TRACES: usize = 500;
const MAX_ERROR_LOG_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB rotation cap
const MAX_TRACE_LOG_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB rotation cap
const MAX_CRASH_RECORDS_RETURNED: usize = 50;
const MAX_BILLABLE_STEP_NAMESPACES: usize = 4096;

#[inline]
pub fn telemetry_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[repr(C)]
struct FlightHeaderRaw {
    magic: [u8; 8],
    version: u32,
    slot_count: u32,
    reserved: [u8; 48],
}

const _: () = assert!(std::mem::size_of::<FlightHeaderRaw>() == 64);

#[repr(C)]
struct FlightSlotRaw {
    /// Odd while an RPC is actively executing; even when idle.
    seq: AtomicU64,
    started_ms: AtomicU64,
    payload_bytes: AtomicU64,
    replica_id: AtomicU32,
    _pad: u32,
    rpc_method: [u8; 96],
    tenant_id: [u8; 64],
    namespace: [u8; 96],
    key_prefix: [u8; 48],
    user_agent: [u8; 128],
    extra: [u8; 48],
}

const _: () = assert!(std::mem::size_of::<FlightSlotRaw>() == 512);

const FLIGHT_FILE_BYTES: usize =
    std::mem::size_of::<FlightHeaderRaw>() + FLIGHT_SLOTS * std::mem::size_of::<FlightSlotRaw>();

#[inline]
fn write_fixed_utf8(dst: &mut [u8], src: &str) {
    dst.fill(0);
    let bytes = src.as_bytes();
    let n = bytes.len().min(dst.len().saturating_sub(1));
    dst[..n].copy_from_slice(&bytes[..n]);
}

#[inline]
fn read_fixed_utf8(src: &[u8]) -> String {
    let end = src.iter().position(|&b| b == 0).unwrap_or(src.len());
    String::from_utf8_lossy(&src[..end]).into_owned()
}

enum FlightBacking {
    Mmap {
        ptr: *mut u8,
        len: usize,
        _file: File,
    },
    Heap(Box<[u8; FLIGHT_FILE_BYTES]>),
}

// SAFETY: `FlightBacking` owns either a `MAP_SHARED` region for the lifetime of the struct or a heap buffer,
// and slot synchronization uses `AtomicU64` seqlock protocol + per-slot `Mutex<()>` writer serialization.
unsafe impl Send for FlightBacking {}
unsafe impl Sync for FlightBacking {}

impl Drop for FlightBacking {
    fn drop(&mut self) {
        if let FlightBacking::Mmap { ptr, len, .. } = self {
            if !ptr.is_null() && *len > 0 {
                // SAFETY: `ptr` and `len` were returned by a successful `libc::mmap`.
                unsafe {
                    let _ = libc::munmap(*ptr as *mut libc::c_void, *len);
                }
            }
        }
    }
}

impl FlightBacking {
    #[inline]
    fn base_ptr(&self) -> *mut u8 {
        match self {
            FlightBacking::Mmap { ptr, .. } => *ptr,
            FlightBacking::Heap(buf) => buf.as_ptr() as *mut u8,
        }
    }

    #[inline]
    fn slot(&self, idx: usize) -> &FlightSlotRaw {
        assert!(idx < FLIGHT_SLOTS);
        let offset =
            std::mem::size_of::<FlightHeaderRaw>() + idx * std::mem::size_of::<FlightSlotRaw>();
        // SAFETY: `FLIGHT_FILE_BYTES` covers header + `FLIGHT_SLOTS` 512-byte aligned `FlightSlotRaw` items.
        unsafe { &*(self.base_ptr().add(offset) as *const FlightSlotRaw) }
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn slot_mut(&self, idx: usize) -> &mut FlightSlotRaw {
        assert!(idx < FLIGHT_SLOTS);
        let offset =
            std::mem::size_of::<FlightHeaderRaw>() + idx * std::mem::size_of::<FlightSlotRaw>();
        // SAFETY: Caller holds the per-slot writer mutex before mutating non-atomic byte arrays.
        unsafe { &mut *(self.base_ptr().add(offset) as *mut FlightSlotRaw) }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InFlightRpcSnapshot {
    pub slot: usize,
    pub replica_id: u8,
    pub started_ms: u64,
    pub age_ms: u64,
    pub rpc_method: String,
    pub tenant_id: String,
    pub namespace: String,
    pub key_prefix: String,
    pub user_agent: String,
    pub payload_bytes: u64,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub extra: String,
}

pub struct FlightRecorder {
    backing: FlightBacking,
    slot_locks: [Mutex<()>; FLIGHT_SLOTS],
    cursor: AtomicU64,
    replica_id: u8,
}

impl FlightRecorder {
    pub fn open(
        data_dir: Option<&Path>,
        replica_id: u8,
    ) -> (Arc<Self>, Vec<InFlightRpcSnapshot>) {
        let backing = data_dir
            .and_then(|dir| Self::open_mmap_in_dir(dir).ok())
            .unwrap_or_else(|| FlightBacking::Heap(Box::new([0u8; FLIGHT_FILE_BYTES])));

        let slot_locks = std::array::from_fn(|_| Mutex::new(()));
        let rec = Arc::new(Self {
            backing,
            slot_locks,
            cursor: AtomicU64::new(0),
            replica_id,
        });

        let recovered = rec.recover_and_reset_header();
        (rec, recovered)
    }

    fn open_mmap_in_dir(dir: &Path) -> std::io::Result<FlightBacking> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("flight_recorder.bin");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.set_len(FLIGHT_FILE_BYTES as u64)?;

        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: Mapping a valid regular file sized to `FLIGHT_FILE_BYTES` with `MAP_SHARED`.
            let raw = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    FLIGHT_FILE_BYTES,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                )
            };
            if raw == libc::MAP_FAILED || raw.is_null() {
                return Err(std::io::Error::last_os_error());
            }
            Ok(FlightBacking::Mmap {
                ptr: raw as *mut u8,
                len: FLIGHT_FILE_BYTES,
                _file: file,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = file;
            Ok(FlightBacking::Heap(Box::new([0u8; FLIGHT_FILE_BYTES])))
        }
    }

    fn recover_and_reset_header(&self) -> Vec<InFlightRpcSnapshot> {
        let now = telemetry_now_ms();
        let mut recovered = Vec::new();

        // Check if previous run initialized valid magic header before reading slots
        // SAFETY: Base pointer has at least `size_of::<FlightHeaderRaw>()` bytes.
        let magic_matches = unsafe {
            let hdr = &*(self.backing.base_ptr() as *const FlightHeaderRaw);
            &hdr.magic == FLIGHT_MAGIC && hdr.slot_count as usize == FLIGHT_SLOTS
        };

        if magic_matches {
            recovered = self.snapshot_active_at(now);
        }

        // Reset all slots cleanly for the new process epoch
        for idx in 0..FLIGHT_SLOTS {
            let _g = self
                .slot_locks[idx]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // SAFETY: Per-slot mutex held.
            let slot = unsafe { self.backing.slot_mut(idx) };
            slot.seq.store(0, Ordering::Release);
            slot.started_ms.store(0, Ordering::Relaxed);
            slot.payload_bytes.store(0, Ordering::Relaxed);
            slot.replica_id.store(self.replica_id as u32, Ordering::Relaxed);
            slot.rpc_method.fill(0);
            slot.tenant_id.fill(0);
            slot.namespace.fill(0);
            slot.key_prefix.fill(0);
            slot.user_agent.fill(0);
            slot.extra.fill(0);
        }

        // Write fresh header
        // SAFETY: Initializing header at base_ptr during single-owner startup.
        unsafe {
            let hdr = &mut *(self.backing.base_ptr() as *mut FlightHeaderRaw);
            hdr.magic = *FLIGHT_MAGIC;
            hdr.version = 1;
            hdr.slot_count = FLIGHT_SLOTS as u32;
            hdr.reserved.fill(0);
        }

        recovered
    }

    pub fn enter_rpc(
        self: &Arc<Self>,
        rpc_method: &str,
        tenant_id: &str,
        namespace: &str,
        key_prefix: &str,
        user_agent: &str,
        payload_bytes: usize,
    ) -> FlightSlotGuard {
        let start_idx = (self.cursor.fetch_add(1, Ordering::Relaxed) as usize) % FLIGHT_SLOTS;
        // Prefer an idle slot so long-polling RPCs don't overwrite another in-flight RPC
        let mut chosen = start_idx;
        for probe in 0..FLIGHT_SLOTS {
            let candidate = (start_idx + probe) % FLIGHT_SLOTS;
            if self.backing.slot(candidate).seq.load(Ordering::Relaxed) & 1 == 0 {
                chosen = candidate;
                break;
            }
        }

        let _g = self
            .slot_locks[chosen]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // SAFETY: Holding `slot_locks[chosen]`.
        let slot = unsafe { self.backing.slot_mut(chosen) };
        let prev = slot.seq.load(Ordering::Relaxed);
        let even_base = prev & !1u64;
        write_fixed_utf8(&mut slot.rpc_method, rpc_method);
        write_fixed_utf8(&mut slot.tenant_id, tenant_id);
        write_fixed_utf8(&mut slot.namespace, namespace);
        write_fixed_utf8(&mut slot.key_prefix, key_prefix);
        write_fixed_utf8(&mut slot.user_agent, user_agent);
        slot.extra.fill(0);
        slot.started_ms
            .store(telemetry_now_ms(), Ordering::Relaxed);
        slot.payload_bytes
            .store(payload_bytes as u64, Ordering::Relaxed);
        slot.replica_id
            .store(self.replica_id as u32, Ordering::Relaxed);
        let active_seq = even_base.wrapping_add(1);
        slot.seq.store(active_seq, Ordering::Release);

        FlightSlotGuard {
            recorder: Arc::clone(self),
            slot_idx: chosen,
            expected_seq: active_seq,
        }
    }

    pub fn snapshot_active(&self) -> Vec<InFlightRpcSnapshot> {
        self.snapshot_active_at(telemetry_now_ms())
    }

    fn snapshot_active_at(&self, now_ms: u64) -> Vec<InFlightRpcSnapshot> {
        let mut out = Vec::new();
        for idx in 0..FLIGHT_SLOTS {
            let slot = self.backing.slot(idx);
            let s1 = slot.seq.load(Ordering::Acquire);
            if s1 & 1 == 0 {
                continue;
            }
            let started_ms = slot.started_ms.load(Ordering::Relaxed);
            let payload_bytes = slot.payload_bytes.load(Ordering::Relaxed);
            let rep = slot.replica_id.load(Ordering::Relaxed) as u8;
            let rpc_method = read_fixed_utf8(&slot.rpc_method);
            let tenant_id = read_fixed_utf8(&slot.tenant_id);
            let namespace = read_fixed_utf8(&slot.namespace);
            let key_prefix = read_fixed_utf8(&slot.key_prefix);
            let user_agent = read_fixed_utf8(&slot.user_agent);
            let extra = read_fixed_utf8(&slot.extra);
            let s2 = slot.seq.load(Ordering::Acquire);
            if s1 == s2 && !rpc_method.is_empty() {
                out.push(InFlightRpcSnapshot {
                    slot: idx,
                    replica_id: rep,
                    started_ms,
                    age_ms: now_ms.saturating_sub(started_ms),
                    rpc_method,
                    tenant_id,
                    namespace,
                    key_prefix,
                    user_agent,
                    payload_bytes,
                    extra,
                });
            }
        }
        out.sort_by(|a, b| b.started_ms.cmp(&a.started_ms));
        out
    }
}

pub struct FlightSlotGuard {
    recorder: Arc<FlightRecorder>,
    slot_idx: usize,
    expected_seq: u64,
}

impl Drop for FlightSlotGuard {
    fn drop(&mut self) {
        // Leave the slot marked active if dropping during a panic so panic/crash forensics see it!
        if std::thread::panicking() {
            return;
        }
        let slot = self.recorder.backing.slot(self.slot_idx);
        let _ = slot.seq.compare_exchange(
            self.expected_seq,
            self.expected_seq.wrapping_add(1),
            Ordering::Release,
            Ordering::Relaxed,
        );
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunStateMarker {
    pub running: bool,
    pub clean_shutdown: bool,
    pub panic_recorded: bool,
    pub pid: u32,
    pub replica_id: u8,
    pub started_at_ms: u64,
    #[serde(default)]
    pub stopped_at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CrashForensicsRecord {
    pub crash_id: String,
    pub kind: String, // "panic" | "unclean_exit"
    pub replica_id: u8,
    pub pid: u32,
    pub started_at_ms: u64,
    pub detected_at_ms: u64,
    pub uptime_ms: u64,
    pub rss_bytes: u64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_name: Option<String>,
    pub in_flight_rpcs: Vec<InFlightRpcSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GrpcErrorRecord {
    pub id: u64,
    pub ts_ms: u64,
    pub replica_id: u8,
    pub rpc_method: String,
    pub grpc_code: String,
    pub grpc_status_num: i32,
    pub message: String,
    pub tenant_id: String,
    pub namespace: String,
    pub key_prefix: String,
    pub user_agent: String,
    pub payload_bytes: usize,
    pub duration_us: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GrpcTraceSpan {
    pub trace_id: String,
    pub ts_ms: u64,
    pub replica_id: u8,
    pub rpc_method: String,
    pub grpc_code: String,
    pub duration_us: u64,
    pub payload_bytes: usize,
    pub tenant_id: String,
    pub namespace: String,
    pub key_prefix: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub workflow_id: String,
    pub user_agent: String,
    #[serde(skip_serializing_if = "String::is_empty", default)]
    pub detail: String,
}

struct RpcMethodAtomics {
    calls: AtomicU64,
    errors: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    last_called_ms: AtomicU64,
    last_error_ms: AtomicU64,
    last_error_code: Mutex<String>,
}

impl Default for RpcMethodAtomics {
    fn default() -> Self {
        Self {
            calls: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            last_called_ms: AtomicU64::new(0),
            last_error_ms: AtomicU64::new(0),
            last_error_code: Mutex::new(String::new()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RpcMethodStatSnapshot {
    pub rpc_method: String,
    pub calls: u64,
    pub errors: u64,
    pub avg_us: u64,
    pub max_us: u64,
    pub last_called_ms: u64,
    pub last_error_ms: u64,
    pub last_error_code: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessResourceSnapshot {
    pub pid: u32,
    pub replica_id: u8,
    pub started_at_ms: u64,
    pub uptime_ms: u64,
    pub rss_bytes: u64,
    pub vm_swap_bytes: u64,
    pub disk_total_bytes: u64,
    pub disk_free_bytes: u64,
}

#[derive(Clone)]
pub struct EdgeTelemetry {
    inner: Arc<EdgeTelemetryInner>,
}

struct EdgeTelemetryInner {
    data_dir: Option<PathBuf>,
    replica_id: u8,
    pid: u32,
    started_at_ms: u64,
    flight: Arc<FlightRecorder>,
    errors_ring: Mutex<VecDeque<GrpcErrorRecord>>,
    traces_ring: Mutex<VecDeque<GrpcTraceSpan>>,
    error_seq: AtomicU64,
    trace_seq: AtomicU64,
    crash_count_cached: AtomicU64,
    stderr_log_window: Mutex<(u64, u32)>,
    rpc_stats: RwLock<HashMap<String, Arc<RpcMethodAtomics>>>,
    billable_steps_total: AtomicU64,
    billable_steps_by_ns: Mutex<HashMap<String, u64>>,
    file_write_lock: Mutex<()>,
}

static GLOBAL_PANIC_TELEMETRY: OnceLock<EdgeTelemetry> = OnceLock::new();

impl Default for EdgeTelemetry {
    fn default() -> Self {
        Self::open(None, 0)
    }
}

impl EdgeTelemetry {
    pub fn open(data_dir: Option<PathBuf>, replica_id: u8) -> Self {
        let now = telemetry_now_ms();
        let pid = std::process::id();
        let (flight, recovered_in_flight) =
            FlightRecorder::open(data_dir.as_deref(), replica_id);

        let mut initial_errors = VecDeque::with_capacity(MAX_IN_MEMORY_ERRORS);
        let mut initial_traces = VecDeque::with_capacity(MAX_IN_MEMORY_TRACES);
        let mut max_err_id = 0u64;
        let mut crash_lines_count = 0u64;

        if let Some(ref dir) = data_dir {
            let _ = std::fs::create_dir_all(dir);
            // 1. Check previous `run_state.json` for unclean exit (SIGKILL / OOM / external kill)
            let state_path = dir.join("run_state.json");
            if let Ok(raw) = std::fs::read_to_string(&state_path) {
                if let Ok(prev) = serde_json::from_str::<RunStateMarker>(&raw) {
                    if prev.running && !prev.clean_shutdown && !prev.panic_recorded {
                        let crash = CrashForensicsRecord {
                            crash_id: format!("crash_{}_{}", prev.replica_id, now),
                            kind: "unclean_exit".to_string(),
                            replica_id: prev.replica_id,
                            pid: prev.pid,
                            started_at_ms: prev.started_at_ms,
                            detected_at_ms: now,
                            uptime_ms: now.saturating_sub(prev.started_at_ms),
                            rss_bytes: 0,
                            message: format!(
                                "Unclean process exit detected on boot (previous pid={} exited without graceful shutdown; check OOM/signal)",
                                prev.pid
                            ),
                            location: None,
                            thread_name: None,
                            in_flight_rpcs: recovered_in_flight.clone(),
                        };
                        let _ = append_jsonl_synced(&dir.join("crashes.jsonl"), &crash);
                        eprintln!(
                            "[fluxd-crash-forensics] {}",
                            serde_json::to_string(&crash).unwrap_or_default()
                        );
                    }
                }
            }

            // Write fresh active `run_state.json`
            let fresh_marker = RunStateMarker {
                running: true,
                clean_shutdown: false,
                panic_recorded: false,
                pid,
                replica_id,
                started_at_ms: now,
                stopped_at_ms: 0,
            };
            let _ = write_json_atomic(&state_path, &fresh_marker);

            // 2. Warm recent gRPC errors from `grpc_errors.jsonl`
            let err_path = dir.join("grpc_errors.jsonl");
            if let Ok(f) = File::open(&err_path) {
                let reader = BufReader::new(f);
                for line in reader.lines().map_while(Result::ok) {
                    if let Ok(rec) = serde_json::from_str::<GrpcErrorRecord>(&line) {
                        max_err_id = max_err_id.max(rec.id);
                        if initial_errors.len() >= MAX_IN_MEMORY_ERRORS {
                            initial_errors.pop_front();
                        }
                        initial_errors.push_back(rec);
                    }
                }
            }

            // 3. Warm recent RPC traces from `grpc_traces.jsonl`
            let trace_path = dir.join("grpc_traces.jsonl");
            if let Ok(f) = File::open(&trace_path) {
                let reader = BufReader::new(f);
                for line in reader.lines().map_while(Result::ok) {
                    if let Ok(span) = serde_json::from_str::<GrpcTraceSpan>(&line) {
                        if initial_traces.len() >= MAX_IN_MEMORY_TRACES {
                            initial_traces.pop_front();
                        }
                        initial_traces.push_back(span);
                    }
                }
            }

            // 4. Count historical crashes in `crashes.jsonl`
            if let Ok(f) = File::open(dir.join("crashes.jsonl")) {
                crash_lines_count = BufReader::new(f).lines().map_while(Result::ok).count() as u64;
            }
        }

        Self {
            inner: Arc::new(EdgeTelemetryInner {
                data_dir,
                replica_id,
                pid,
                started_at_ms: now,
                flight,
                errors_ring: Mutex::new(initial_errors),
                traces_ring: Mutex::new(initial_traces),
                error_seq: AtomicU64::new(max_err_id),
                trace_seq: AtomicU64::new(0),
                crash_count_cached: AtomicU64::new(crash_lines_count),
                stderr_log_window: Mutex::new((now / 1000, 0)),
                rpc_stats: RwLock::new(HashMap::new()),
                billable_steps_total: AtomicU64::new(0),
                billable_steps_by_ns: Mutex::new(HashMap::new()),
                file_write_lock: Mutex::new(()),
            }),
        }
    }

    /// Installs a process-wide Rust panic hook that persists the exact file:line, message,
    /// thread name, RSS memory, and active `MAP_SHARED` in-flight RPCs to `crashes.jsonl` before aborting.
    pub fn install_global_panic_hook(&self) {
        if GLOBAL_PANIC_TELEMETRY.set(self.clone()).is_err() {
            return;
        }
        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic_info| {
            if let Some(tel) = GLOBAL_PANIC_TELEMETRY.get() {
                tel.record_panic_forensics(panic_info);
            }
            prev_hook(panic_info);
        }));
    }

    pub fn record_panic_forensics(&self, panic_info: &std::panic::PanicHookInfo<'_>) {
        let now = telemetry_now_ms();
        let msg = if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = panic_info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "non-string panic payload".to_string()
        };
        let location = panic_info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()));
        let thread_name = std::thread::current().name().map(|s| s.to_string());
        let (rss_bytes, _) = read_process_memory_bytes();
        let in_flight_rpcs = self.inner.flight.snapshot_active();
        self.inner.crash_count_cached.fetch_add(1, Ordering::Relaxed);

        let crash = CrashForensicsRecord {
            crash_id: format!("panic_{}_{}", self.inner.replica_id, now),
            kind: "panic".to_string(),
            replica_id: self.inner.replica_id,
            pid: self.inner.pid,
            started_at_ms: self.inner.started_at_ms,
            detected_at_ms: now,
            uptime_ms: now.saturating_sub(self.inner.started_at_ms),
            rss_bytes,
            message: msg,
            location,
            thread_name,
            in_flight_rpcs,
        };

        self.inner
            .crash_count_cached
            .fetch_add(1, Ordering::Relaxed);
        if let Ok(line) = serde_json::to_string(&crash) {
            eprintln!("[fluxd-crash-forensics] {line}");
        }

        if let Some(ref dir) = self.inner.data_dir {
            let _g = self
                .inner
                .file_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = append_jsonl_synced(&dir.join("crashes.jsonl"), &crash);
            let marker = RunStateMarker {
                running: false,
                clean_shutdown: false,
                panic_recorded: true,
                pid: self.inner.pid,
                replica_id: self.inner.replica_id,
                started_at_ms: self.inner.started_at_ms,
                stopped_at_ms: now,
            };
            let _ = write_json_atomic(&dir.join("run_state.json"), &marker);
        }
    }

    pub fn mark_clean_shutdown(&self) {
        if let Some(ref dir) = self.inner.data_dir {
            let _g = self
                .inner
                .file_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let marker = RunStateMarker {
                running: false,
                clean_shutdown: true,
                panic_recorded: false,
                pid: self.inner.pid,
                replica_id: self.inner.replica_id,
                started_at_ms: self.inner.started_at_ms,
                stopped_at_ms: telemetry_now_ms(),
            };
            let _ = write_json_atomic(&dir.join("run_state.json"), &marker);
        }
    }

    #[inline]
    pub fn enter_rpc(
        &self,
        rpc_method: &str,
        tenant_id: &str,
        namespace: &str,
        key_prefix: &str,
        user_agent: &str,
        payload_bytes: usize,
    ) -> FlightSlotGuard {
        self.inner.flight.enter_rpc(
            rpc_method,
            tenant_id,
            namespace,
            key_prefix,
            user_agent,
            payload_bytes,
        )
    }

    pub fn record_rpc_completion(
        &self,
        rpc_method: &str,
        duration_us: u64,
        err_status: Option<&tonic::Status>,
        tenant_id: &str,
        namespace: &str,
        key_prefix: &str,
        user_agent: &str,
        payload_bytes: usize,
    ) {
        let now = telemetry_now_ms();
        let entry = {
            let r = self
                .inner
                .rpc_stats
                .read()
                .unwrap_or_else(|e| e.into_inner());
            r.get(rpc_method).cloned()
        }
        .unwrap_or_else(|| {
            let mut w = self
                .inner
                .rpc_stats
                .write()
                .unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                w.entry(rpc_method.to_string())
                    .or_insert_with(|| Arc::new(RpcMethodAtomics::default())),
            )
        });

        let call_num = entry.calls.fetch_add(1, Ordering::Relaxed) + 1;
        entry.total_us.fetch_add(duration_us, Ordering::Relaxed);
        entry.max_us.fetch_max(duration_us, Ordering::Relaxed);
        entry.last_called_ms.store(now, Ordering::Relaxed);

        let is_poll = matches!(
            rpc_method,
            "PollWorkflowTaskQueue" | "PollActivityTaskQueue"
        );
        let is_lifecycle = matches!(
            rpc_method,
            "StartWorkflowExecution"
                | "SignalWithStartWorkflowExecution"
                | "SignalWorkflowExecution"
                | "ForkWorkflowExecution"
                | "PruneWorkflowBranches"
                | "TerminateWorkflowExecution"
                | "RequestCancelWorkflowExecution"
                | "PauseWorkflowExecution"
                | "UnpauseWorkflowExecution"
                | "RespondWorkflowTaskFailed"
                | "RespondActivityTaskFailed"
                | "DeleteWorkflowExecution"
                | "RegisterNamespace"
                | "ResetStickyTaskQueue"
        );

        if let Some(st) = err_status {
            let code_str = grpc_code_name(st.code());
            entry.errors.fetch_add(1, Ordering::Relaxed);
            entry.last_error_ms.store(now, Ordering::Relaxed);
            if let Ok(mut lc) = entry.last_error_code.lock() {
                *lc = code_str.to_string();
            }
            self.record_grpc_error(
                rpc_method,
                st,
                tenant_id,
                namespace,
                key_prefix,
                user_agent,
                payload_bytes,
                duration_us,
            );
            self.record_trace_span(
                now,
                rpc_method,
                code_str,
                duration_us,
                payload_bytes,
                tenant_id,
                namespace,
                key_prefix,
                user_agent,
                st.message(),
            );
        } else if is_lifecycle
            || (!is_poll && duration_us >= 25_000)
            || (!is_poll && (call_num & 63) == 1)
        {
            let detail = if !is_poll && duration_us >= 25_000 {
                "slow_rpc"
            } else if is_lifecycle {
                "lifecycle"
            } else {
                "sampled_1_in_64"
            };
            self.record_trace_span(
                now,
                rpc_method,
                "OK",
                duration_us,
                payload_bytes,
                tenant_id,
                namespace,
                key_prefix,
                user_agent,
                detail,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_grpc_error(
        &self,
        rpc_method: &str,
        status: &tonic::Status,
        tenant_id: &str,
        namespace: &str,
        key_prefix: &str,
        user_agent: &str,
        payload_bytes: usize,
        duration_us: u64,
    ) {
        let now = telemetry_now_ms();
        let id = self.inner.error_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let rec = GrpcErrorRecord {
            id,
            ts_ms: now,
            replica_id: self.inner.replica_id,
            rpc_method: truncate_str(rpc_method, 96),
            grpc_code: grpc_code_name(status.code()).to_string(),
            grpc_status_num: status.code() as i32,
            message: truncate_str(status.message(), 512),
            tenant_id: truncate_str(tenant_id, 64),
            namespace: truncate_str(namespace, 96),
            key_prefix: truncate_str(key_prefix, 32),
            user_agent: truncate_str(user_agent, 160),
            payload_bytes,
            duration_us,
        };

        {
            let mut ring = self
                .inner
                .errors_ring
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if ring.len() >= MAX_IN_MEMORY_ERRORS {
                ring.pop_front();
            }
            ring.push_back(rec.clone());
        }

        // Rate-limit stderr emission to max 25 lines/sec so auth floods can't bloat journald
        let should_print = {
            let mut win = self
                .inner
                .stderr_log_window
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let sec = now / 1000;
            if win.0 != sec {
                *win = (sec, 1);
                true
            } else if win.1 < 25 {
                win.1 += 1;
                true
            } else {
                false
            }
        };
        if should_print {
            if let Ok(line) = serde_json::to_string(&rec) {
                eprintln!("[fluxd-grpc-error] {line}");
            }
        }

        if let Some(ref dir) = self.inner.data_dir {
            let _g = self
                .inner
                .file_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let err_path = dir.join("grpc_errors.jsonl");
            if let Ok(meta) = std::fs::metadata(&err_path) {
                if meta.len() >= MAX_ERROR_LOG_BYTES {
                    let rotated = dir.join("grpc_errors.jsonl.1");
                    let _ = std::fs::rename(&err_path, rotated);
                }
            }
            let _ = append_jsonl_unsynced(&err_path, &rec);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_trace_span(
        &self,
        now_ms: u64,
        rpc_method: &str,
        grpc_code: &str,
        duration_us: u64,
        payload_bytes: usize,
        tenant_id: &str,
        namespace: &str,
        key_prefix: &str,
        user_agent: &str,
        detail: &str,
    ) {
        let seq = self.inner.trace_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let span = GrpcTraceSpan {
            trace_id: format!("tr_r{}_{}_{}", self.inner.replica_id, now_ms, seq),
            ts_ms: now_ms,
            replica_id: self.inner.replica_id,
            rpc_method: truncate_str(rpc_method, 96),
            grpc_code: truncate_str(grpc_code, 32),
            duration_us,
            payload_bytes,
            tenant_id: truncate_str(tenant_id, 64),
            namespace: truncate_str(namespace, 96),
            key_prefix: truncate_str(key_prefix, 32),
            workflow_id: String::new(),
            user_agent: truncate_str(user_agent, 140),
            detail: truncate_str(detail, 240),
        };
        {
            let mut ring = self
                .inner
                .traces_ring
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if ring.len() >= MAX_IN_MEMORY_TRACES {
                ring.pop_front();
            }
            ring.push_back(span.clone());
        }
        if let Some(ref dir) = self.inner.data_dir {
            let _g = self
                .inner
                .file_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let tpath = dir.join("grpc_traces.jsonl");
            if let Ok(meta) = std::fs::metadata(&tpath) {
                if meta.len() >= MAX_TRACE_LOG_BYTES {
                    let _ = std::fs::rename(&tpath, dir.join("grpc_traces.jsonl.1"));
                }
            }
            let _ = append_jsonl_unsynced(&tpath, &span);
        }
    }

    pub fn recent_traces(
        &self,
        limit: usize,
        namespace_filter: Option<&str>,
        tenant_filter: Option<&str>,
        slow_only: bool,
    ) -> Vec<GrpcTraceSpan> {
        let lim = limit.clamp(1, MAX_IN_MEMORY_TRACES);
        let ring = self
            .inner
            .traces_ring
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        ring.iter()
            .rev()
            .filter(|s| {
                if slow_only && s.duration_us < 25_000 {
                    return false;
                }
                if let Some(ns) = namespace_filter.filter(|v| !v.is_empty()) {
                    if s.namespace != ns {
                        return false;
                    }
                }
                if let Some(tid) = tenant_filter.filter(|v| !v.is_empty()) {
                    if s.tenant_id != tid {
                        return false;
                    }
                }
                true
            })
            .take(lim)
            .cloned()
            .collect()
    }

    pub fn record_billable_steps(&self, namespace: &str, count: u64) {
        if count == 0 {
            return;
        }
        self.inner
            .billable_steps_total
            .fetch_add(count, Ordering::Relaxed);
        let ns = if namespace.is_empty() {
            "default"
        } else {
            namespace
        };
        let ns_key = if ns.len() <= 96 {
            std::borrow::Cow::Borrowed(ns)
        } else {
            std::borrow::Cow::Owned(truncate_str(ns, 96))
        };
        let mut by_ns = self
            .inner
            .billable_steps_by_ns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = by_ns.get_mut(ns_key.as_ref()) {
            *entry = entry.saturating_add(count);
        } else if by_ns.len() < MAX_BILLABLE_STEP_NAMESPACES {
            by_ns.insert(ns_key.into_owned(), count);
        }
    }

    pub fn billable_steps_total(&self) -> u64 {
        self.inner.billable_steps_total.load(Ordering::Relaxed)
    }

    pub fn format_prometheus_metrics(&self, active_pollers: usize) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(2048);
        let res = self.process_resources();
        let rep = res.replica_id;
        let in_flight = self.in_flight_rpcs().len();
        let crashes = self.inner.crash_count_cached.load(Ordering::Relaxed);

        let _ = writeln!(out, "# HELP flux_process_uptime_seconds Process uptime in seconds.");
        let _ = writeln!(out, "# TYPE flux_process_uptime_seconds gauge");
        let _ = writeln!(out, "flux_process_uptime_seconds{{replica=\"{rep}\"}} {:.3}", res.uptime_ms as f64 / 1000.0);

        let _ = writeln!(out, "# HELP flux_process_resident_memory_bytes Process VmRSS in bytes.");
        let _ = writeln!(out, "# TYPE flux_process_resident_memory_bytes gauge");
        let _ = writeln!(out, "flux_process_resident_memory_bytes{{replica=\"{rep}\"}} {}", res.rss_bytes);

        let _ = writeln!(out, "# HELP flux_process_swap_bytes Process VmSwap in bytes.");
        let _ = writeln!(out, "# TYPE flux_process_swap_bytes gauge");
        let _ = writeln!(out, "flux_process_swap_bytes{{replica=\"{rep}\"}} {}", res.vm_swap_bytes);

        let _ = writeln!(out, "# HELP flux_disk_free_bytes Free bytes on data_dir filesystem.");
        let _ = writeln!(out, "# TYPE flux_disk_free_bytes gauge");
        let _ = writeln!(out, "flux_disk_free_bytes{{replica=\"{rep}\"}} {}", res.disk_free_bytes);

        let _ = writeln!(out, "# HELP flux_disk_total_bytes Total bytes on data_dir filesystem.");
        let _ = writeln!(out, "# TYPE flux_disk_total_bytes gauge");
        let _ = writeln!(out, "flux_disk_total_bytes{{replica=\"{rep}\"}} {}", res.disk_total_bytes);

        let _ = writeln!(out, "# HELP flux_in_flight_rpcs Active in-flight gRPC calls.");
        let _ = writeln!(out, "# TYPE flux_in_flight_rpcs gauge");
        let _ = writeln!(out, "flux_in_flight_rpcs{{replica=\"{rep}\"}} {in_flight}");

        let _ = writeln!(out, "# HELP flux_active_worker_pollers Connected SDK worker pollers seen in last 90s.");
        let _ = writeln!(out, "# TYPE flux_active_worker_pollers gauge");
        let _ = writeln!(out, "flux_active_worker_pollers{{replica=\"{rep}\"}} {active_pollers}");

        let _ = writeln!(out, "# HELP flux_crashes_recorded_total Total panic or unclean_exit records in crashes.jsonl.");
        let _ = writeln!(out, "# TYPE flux_crashes_recorded_total counter");
        let _ = writeln!(out, "flux_crashes_recorded_total{{replica=\"{rep}\"}} {crashes}");

        let billable_total = self.inner.billable_steps_total.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# HELP flux_billable_steps_total Total billable workflow state transitions (excludes non-billable internal DAG transitions)."
        );
        let _ = writeln!(out, "# TYPE flux_billable_steps_total counter");
        let _ = writeln!(
            out,
            "flux_billable_steps_total{{replica=\"{rep}\"}} {billable_total}"
        );

        let mut billable_ns: Vec<(String, u64)> = {
            let map = self
                .inner
                .billable_steps_by_ns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.iter().map(|(k, &v)| (k.clone(), v)).collect()
        };
        billable_ns.sort_by(|a, b| a.0.cmp(&b.0));
        let _ = writeln!(
            out,
            "# HELP flux_billable_steps_by_namespace_total Total billable workflow state transitions per namespace (excludes non-billable internal DAG transitions)."
        );
        let _ = writeln!(out, "# TYPE flux_billable_steps_by_namespace_total counter");
        for (ns, count) in &billable_ns {
            let escaped_ns = escape_prom_label(ns);
            let _ = writeln!(
                out,
                "flux_billable_steps_by_namespace_total{{replica=\"{rep}\",namespace=\"{escaped_ns}\"}} {count}"
            );
        }

        let stats = self.rpc_method_stats();
        let _ = writeln!(out, "# HELP flux_grpc_requests_total Total gRPC calls per WorkflowService method.");
        let _ = writeln!(out, "# TYPE flux_grpc_requests_total counter");
        for s in &stats {
            let _ = writeln!(
                out,
                "flux_grpc_requests_total{{replica=\"{rep}\",method=\"{}\"}} {}",
                s.rpc_method, s.calls
            );
        }

        let _ = writeln!(out, "# HELP flux_grpc_errors_total Total gRPC error responses per WorkflowService method.");
        let _ = writeln!(out, "# TYPE flux_grpc_errors_total counter");
        for s in &stats {
            let _ = writeln!(
                out,
                "flux_grpc_errors_total{{replica=\"{rep}\",method=\"{}\"}} {}",
                s.rpc_method, s.errors
            );
        }

        let _ = writeln!(out, "# HELP flux_grpc_duration_microseconds_avg Average latency in microseconds per method.");
        let _ = writeln!(out, "# TYPE flux_grpc_duration_microseconds_avg gauge");
        for s in &stats {
            let _ = writeln!(
                out,
                "flux_grpc_duration_microseconds_avg{{replica=\"{rep}\",method=\"{}\"}} {}",
                s.rpc_method, s.avg_us
            );
        }

        let _ = writeln!(out, "# HELP flux_grpc_duration_microseconds_max Max latency in microseconds per method.");
        let _ = writeln!(out, "# TYPE flux_grpc_duration_microseconds_max gauge");
        for s in &stats {
            let _ = writeln!(
                out,
                "flux_grpc_duration_microseconds_max{{replica=\"{rep}\",method=\"{}\"}} {}",
                s.rpc_method, s.max_us
            );
        }

        out
    }

    pub fn recent_errors(
        &self,
        limit: usize,
        namespace_filter: Option<&str>,
        tenant_filter: Option<&str>,
    ) -> Vec<GrpcErrorRecord> {
        let lim = limit.clamp(1, MAX_IN_MEMORY_ERRORS);
        let ring = self
            .inner
            .errors_ring
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        ring.iter()
            .rev()
            .filter(|r| {
                if let Some(ns) = namespace_filter.filter(|s| !s.is_empty()) {
                    if r.namespace != ns {
                        return false;
                    }
                }
                if let Some(tid) = tenant_filter.filter(|s| !s.is_empty()) {
                    if r.tenant_id != tid {
                        return false;
                    }
                }
                true
            })
            .take(lim)
            .cloned()
            .collect()
    }

    pub fn recent_crashes(&self, limit: usize) -> Vec<CrashForensicsRecord> {
        let Some(ref dir) = self.inner.data_dir else {
            return Vec::new();
        };
        let path = dir.join("crashes.jsonl");
        let Ok(f) = File::open(path) else {
            return Vec::new();
        };
        let mut all = Vec::new();
        for line in BufReader::new(f).lines().map_while(Result::ok) {
            if let Ok(rec) = serde_json::from_str::<CrashForensicsRecord>(&line) {
                all.push(rec);
            }
        }
        all.reverse();
        all.truncate(limit.clamp(1, MAX_CRASH_RECORDS_RETURNED));
        all
    }

    pub fn rpc_method_stats(&self) -> Vec<RpcMethodStatSnapshot> {
        let map = self
            .inner
            .rpc_stats
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::with_capacity(map.len());
        for (method, c) in map.iter() {
            let calls = c.calls.load(Ordering::Relaxed);
            let errors = c.errors.load(Ordering::Relaxed);
            let total_us = c.total_us.load(Ordering::Relaxed);
            let max_us = c.max_us.load(Ordering::Relaxed);
            let last_called_ms = c.last_called_ms.load(Ordering::Relaxed);
            let last_error_ms = c.last_error_ms.load(Ordering::Relaxed);
            let last_error_code = c
                .last_error_code
                .lock()
                .map(|g| g.clone())
                .unwrap_or_default();
            out.push(RpcMethodStatSnapshot {
                rpc_method: method.clone(),
                calls,
                errors,
                avg_us: if calls > 0 { total_us / calls } else { 0 },
                max_us,
                last_called_ms,
                last_error_ms,
                last_error_code,
            });
        }
        out.sort_by(|a, b| b.calls.cmp(&a.calls).then_with(|| a.rpc_method.cmp(&b.rpc_method)));
        out
    }

    pub fn in_flight_rpcs(&self) -> Vec<InFlightRpcSnapshot> {
        self.inner.flight.snapshot_active()
    }

    pub fn process_resources(&self) -> ProcessResourceSnapshot {
        let now = telemetry_now_ms();
        let (rss_bytes, vm_swap_bytes) = read_process_memory_bytes();
        let (disk_total_bytes, disk_free_bytes) = self
            .inner
            .data_dir
            .as_deref()
            .map(read_disk_space_bytes)
            .unwrap_or((0, 0));
        ProcessResourceSnapshot {
            pid: self.inner.pid,
            replica_id: self.inner.replica_id,
            started_at_ms: self.inner.started_at_ms,
            uptime_ms: now.saturating_sub(self.inner.started_at_ms),
            rss_bytes,
            vm_swap_bytes,
            disk_total_bytes,
            disk_free_bytes,
        }
    }
}

#[inline]
fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.len() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn grpc_code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "CANCELLED",
        tonic::Code::Unknown => "UNKNOWN",
        tonic::Code::InvalidArgument => "INVALID_ARGUMENT",
        tonic::Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        tonic::Code::NotFound => "NOT_FOUND",
        tonic::Code::AlreadyExists => "ALREADY_EXISTS",
        tonic::Code::PermissionDenied => "PERMISSION_DENIED",
        tonic::Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        tonic::Code::FailedPrecondition => "FAILED_PRECONDITION",
        tonic::Code::Aborted => "ABORTED",
        tonic::Code::OutOfRange => "OUT_OF_RANGE",
        tonic::Code::Unimplemented => "UNIMPLEMENTED",
        tonic::Code::Internal => "INTERNAL",
        tonic::Code::Unavailable => "UNAVAILABLE",
        tonic::Code::DataLoss => "DATA_LOSS",
        tonic::Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

pub fn extract_safe_bearer_prefix(headers: &http::HeaderMap) -> String {
    let Some(raw) = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return String::new();
    };
    let trimmed = raw.trim();
    let tok = if trimmed.len() >= 7 && trimmed.as_bytes()[..7].eq_ignore_ascii_case(b"bearer ") {
        trimmed[7..].trim()
    } else {
        trimmed
    };
    if tok.is_empty() {
        return String::new();
    }
    let prefix: String = tok.chars().take(15).collect();
    format!("{prefix}...")
}

pub fn extract_client_user_agent(headers: &http::HeaderMap) -> String {
    let sdk_name = headers
        .get("client-name")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let sdk_ver = headers
        .get("client-version")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let ua = headers
        .get(http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !sdk_name.is_empty() {
        if !sdk_ver.is_empty() {
            truncate_str(&format!("{sdk_name}/{sdk_ver} ({ua})"), 140)
        } else {
            truncate_str(&format!("{sdk_name} ({ua})"), 140)
        }
    } else {
        truncate_str(ua, 140)
    }
}

fn append_jsonl_synced<T: Serialize>(path: &Path, val: &T) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    line.push(b'\n');
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    f.write_all(&line)?;
    f.sync_all()
}

fn append_jsonl_unsynced<T: Serialize>(path: &Path, val: &T) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    line.push(b'\n');
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    f.write_all(&line)
}

fn write_json_atomic<T: Serialize>(path: &Path, val: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(tmp, path)
}

fn read_process_memory_bytes() -> (u64, u64) {
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            let mut rss_kb = 0u64;
            let mut swap_kb = 0u64;
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    rss_kb = rest
                        .split_whitespace()
                        .next()
                        .and_then(|n| n.parse::<u64>().ok())
                        .unwrap_or(0);
                } else if let Some(rest) = line.strip_prefix("VmSwap:") {
                    swap_kb = rest
                        .split_whitespace()
                        .next()
                        .and_then(|n| n.parse::<u64>().ok())
                        .unwrap_or(0);
                }
            }
            return (rss_kb * 1024, swap_kb * 1024);
        }
    }
    (0, 0)
}

fn read_disk_space_bytes(dir: &Path) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        if let Ok(cpath) = CString::new(dir.as_os_str().as_bytes()) {
            // SAFETY: Zeroed `statvfs` populated by POSIX `libc::statvfs` on a valid NUL-terminated path.
            unsafe {
                let mut vfs: libc::statvfs = std::mem::zeroed();
                if libc::statvfs(cpath.as_ptr(), &mut vfs) == 0 {
                    let frsize = if vfs.f_frsize > 0 {
                        vfs.f_frsize as u64
                    } else {
                        vfs.f_bsize as u64
                    };
                    let total = (vfs.f_blocks as u64).saturating_mul(frsize);
                    let avail = (vfs.f_bavail as u64).saturating_mul(frsize);
                    return (total, avail);
                }
            }
        }
    }
    (0, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mmap_flight_recorder_recovers_crashed_rpc_and_records_unclean_exit() {
        let dir = std::env::temp_dir().join(format!(
            "flux_telemetry_test_{}_{}",
            std::process::id(),
            telemetry_now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        // Simulate process #1 starting an RPC and dying abruptly without dropping its guard or marking clean shutdown
        {
            let tel1 = EdgeTelemetry::open(Some(dir.clone()), 2);
            let guard = tel1.enter_rpc(
                "StartWorkflowExecution",
                "org_acme123",
                "acme-prod",
                "flx_key_99aabb...",
                "temporal-python/1.9.0",
                4096,
            );
            assert_eq!(tel1.in_flight_rpcs().len(), 1);
            // Forget the guard to simulate instant SIGKILL / OOM / abort!
            std::mem::forget(guard);
        }

        // Process #2 boots on the same `data_dir` and must automatically detect the unclean exit + recover the exact in-flight RPC!
        let tel2 = EdgeTelemetry::open(Some(dir.clone()), 2);
        assert_eq!(tel2.in_flight_rpcs().len(), 0);
        let crashes = tel2.recent_crashes(10);
        assert_eq!(crashes.len(), 1);
        assert_eq!(crashes[0].kind, "unclean_exit");
        assert_eq!(crashes[0].replica_id, 2);
        assert_eq!(crashes[0].in_flight_rpcs.len(), 1);
        assert_eq!(
            crashes[0].in_flight_rpcs[0].rpc_method,
            "StartWorkflowExecution"
        );
        assert_eq!(crashes[0].in_flight_rpcs[0].tenant_id, "org_acme123");
        assert_eq!(crashes[0].in_flight_rpcs[0].namespace, "acme-prod");
        assert_eq!(crashes[0].in_flight_rpcs[0].payload_bytes, 4096);

        // Record a gRPC error and mark clean shutdown
        tel2.record_rpc_completion(
            "RespondWorkflowTaskCompleted",
            840,
            Some(&tonic::Status::invalid_argument(
                "workflow_id must not be empty",
            )),
            "org_acme123",
            "acme-prod",
            "flx_key_99aabb...",
            "temporal-python/1.9.0",
            512,
        );
        tel2.mark_clean_shutdown();

        // Process #3 boots cleanly: no new crash record, and recent gRPC error is preserved!
        let tel3 = EdgeTelemetry::open(Some(dir.clone()), 2);
        assert_eq!(tel3.recent_crashes(10).len(), 1);
        let errs = tel3.recent_errors(10, Some("acme-prod"), None);
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].grpc_code, "INVALID_ARGUMENT");
        assert_eq!(errs[0].message, "workflow_id must not be empty");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn billable_steps_counters_and_prometheus_output() {
        let tel = EdgeTelemetry::open(None, 1);
        assert_eq!(tel.billable_steps_total(), 0);

        // Zero count must be a no-op (must not create namespace cardinality entry).
        tel.record_billable_steps("empty-ns", 0);
        assert_eq!(tel.billable_steps_total(), 0);

        tel.record_billable_steps("prod", 3);
        tel.record_billable_steps("staging", 2);
        tel.record_billable_steps("prod", 5);
        assert_eq!(tel.billable_steps_total(), 10);

        let prom = tel.format_prometheus_metrics(4);
        assert!(prom.contains("# TYPE flux_billable_steps_total counter"));
        assert!(prom.contains("flux_billable_steps_total{replica=\"1\"} 10"));
        assert!(prom.contains("# TYPE flux_billable_steps_by_namespace_total counter"));
        assert!(prom.contains("flux_billable_steps_by_namespace_total{replica=\"1\",namespace=\"prod\"} 8"));
        assert!(prom.contains("flux_billable_steps_by_namespace_total{replica=\"1\",namespace=\"staging\"} 2"));
        assert!(!prom.contains("namespace=\"empty-ns\""));

        // Verify 4096 namespace cardinality cap still increments global total.
        for i in 0..(MAX_BILLABLE_STEP_NAMESPACES + 10) {
            tel.record_billable_steps(&format!("ns-{i}"), 1);
        }
        assert_eq!(
            tel.billable_steps_total(),
            10 + (MAX_BILLABLE_STEP_NAMESPACES as u64) + 10
        );
        let ns_len = tel
            .inner
            .billable_steps_by_ns
            .lock()
            .unwrap()
            .len();
        assert_eq!(ns_len, MAX_BILLABLE_STEP_NAMESPACES);
    }
}

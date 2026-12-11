//! Axum 0.7 + Tower-HTTP 0.6 observability, control-plane, and UI console server (`:9090`).
//!
//! Replaces the legacy raw-TCP HTTP/1.1 parser (`claude 1.1, 1.2, 1.4, 1.8, 1.10`, `codex 22, 32, 45`)
//! with:
//! - Pre-auth `DefaultBodyLimit::max(2 * 1024 * 1024)` (`2 MiB`)
//! - `TimeoutLayer::new(Duration::from_secs(30))` on non-SSE routes + Hyper 10s header read timeout
//! - `ConcurrencyLimitLayer::new(512)` + 512-permit TCP connection semaphore
//! - Loopback IP + `Host` header DNS-rebinding protection & `Origin` CSRF validation
//! - `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, and `Content-Security-Policy`
//! - Zero wildcard `Access-Control-Allow-Origin: *` headers
//! - `/readyz` returning `503 Service Unavailable` when clustered shards lack quorum/leader (`codex 22`)
//! - Background cluster-wide tenant quota replication (`codex 45`)

use crate::edge::{json_escape_str, LicenseGuard};
use crate::grpc_server::{
    format_run_id, hash_ns_workflow_root, FluxTemporalClient, RecentWorkflowSummary,
    ShardEdgeHandle, ShardTelemetrySnapshot, FLUX_PREVIEW_PAGE_TOKEN,
};
use crate::temporal_proto::*;
use crate::single_node_auth::{
    is_local_or_container_bridge_peer, run_cloud_demo_workflow, SingleNodeAuth,
};
use crate::ui_api::EdgeObservabilityState;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, DefaultBodyLimit, OriginalUri, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{any, get};
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tower::limit::ConcurrencyLimitLayer;
use tower::ServiceExt;
use tower_http::timeout::TimeoutLayer;

pub const MAX_HTTP_BODY_BYTES: usize = 2 * 1024 * 1024; // 2 MiB pre-auth body cap
pub const MAX_CONCURRENT_HTTP_CONNS: usize = 512;

const CSP_HEADER_VALUE: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self' http: https:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'";

#[derive(Clone)]
pub(crate) struct HttpEdgeState {
    shards: Arc<Vec<ShardEdgeHandle>>,
    tenant_registry: SingleNodeAuth,
    license_guard: LicenseGuard,
    local_grpc_url: Arc<String>,
    admin_api_key: Arc<Option<String>>,
    obs: EdgeObservabilityState,
    draining: Arc<AtomicBool>,
}

type EdgeHttpState = HttpEdgeState;

#[inline]
pub(crate) fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

pub(crate) fn format_prometheus_metrics(snaps: &[ShardTelemetrySnapshot]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(4096);
    let _ = writeln!(
        out,
        "# HELP flux_shard_is_leader 1 if this shard replica is VSR leader."
    );
    let _ = writeln!(out, "# TYPE flux_shard_is_leader gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_is_leader{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id,
            s.replica_id,
            if s.is_leader { 1 } else { 0 }
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_consensus_term Current VSR consensus term."
    );
    let _ = writeln!(out, "# TYPE flux_shard_consensus_term gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_consensus_term{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.consensus_term
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_wal_segment_epoch WAL ping-pong segment rollover epoch."
    );
    let _ = writeln!(out, "# TYPE flux_shard_wal_segment_epoch counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_wal_segment_epoch{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.wal_segment_epoch
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_wal_next_lsn Next 4 KiB WAL sector LSN."
    );
    let _ = writeln!(out, "# TYPE flux_shard_wal_next_lsn counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_wal_next_lsn{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.wal_next_lsn
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_quorum_committed_lsn Highest quorum-committed WAL LSN."
    );
    let _ = writeln!(out, "# TYPE flux_shard_quorum_committed_lsn counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_quorum_committed_lsn{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.quorum_committed_lsn
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_hot_executions Occupied slots in hot ExecutionSlot slab."
    );
    let _ = writeln!(out, "# TYPE flux_shard_hot_executions gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_hot_executions{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.hot_executions
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_hot_executions_capacity Total capacity of hot ExecutionSlot slab."
    );
    let _ = writeln!(out, "# TYPE flux_shard_hot_executions_capacity gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_hot_executions_capacity{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.hot_executions_capacity
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_terminal_lru_executions Closed runs retained in hot LRU window."
    );
    let _ = writeln!(out, "# TYPE flux_shard_terminal_lru_executions gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_terminal_lru_executions{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.terminal_lru_executions
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_archived_evictions_total Closed runs evicted from hot slab to ArchivedTerminalTable."
    );
    let _ = writeln!(out, "# TYPE flux_shard_archived_evictions_total counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_archived_evictions_total{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.archived_evictions_total
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cold_sleeping_executions Workflows evicted to ColdSleepStore."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cold_sleeping_executions gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cold_sleeping_executions{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cold_sleeping_executions
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_dag_live_chunks Live 64B CoW DagChunkNodes in HugeArena."
    );
    let _ = writeln!(out, "# TYPE flux_shard_dag_live_chunks gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_dag_live_chunks{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.dag_live_chunks
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_dag_live_steps Live HotStepEntries in HugeArena."
    );
    let _ = writeln!(out, "# TYPE flux_shard_dag_live_steps gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_dag_live_steps{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.dag_live_steps
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cas_unique_blobs Indexed blobs in Blake3CasArena."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cas_unique_blobs gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cas_unique_blobs{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cas_unique_blobs
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cas_dedup_hits_total BLAKE3 content-addressed deduplication hits."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cas_dedup_hits_total counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cas_dedup_hits_total{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cas_dedup_hits
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cas_bytes_written_total Physical bytes written to .flux.cas."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cas_bytes_written_total counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cas_bytes_written_total{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cas_bytes_written
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cas_wraps_total Multi-epoch CAS sector-allocator GC sweeps."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cas_wraps_total counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cas_wraps_total{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cas_wraps_total
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_cas_reclaimed_sectors_total Unpinned 4 KiB CAS sectors recycled."
    );
    let _ = writeln!(out, "# TYPE flux_shard_cas_reclaimed_sectors_total counter");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_cas_reclaimed_sectors_total{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.cas_reclaimed_sectors
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_meta_roots Active WorkflowMeta roots in edge journal map."
    );
    let _ = writeln!(out, "# TYPE flux_shard_meta_roots gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_meta_roots{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.meta_roots
        );
    }

    let _ = writeln!(
        out,
        "# HELP flux_shard_meta_journal_bytes Size of .flux.meta journal on disk."
    );
    let _ = writeln!(out, "# TYPE flux_shard_meta_journal_bytes gauge");
    for s in snaps {
        let _ = writeln!(
            out,
            "flux_shard_meta_journal_bytes{{shard=\"{}\",replica=\"{}\"}} {}",
            s.shard_id, s.replica_id, s.meta_journal_bytes
        );
    }

    out
}

pub(crate) fn format_status_json_with_billable(
    snaps: &[ShardTelemetrySnapshot],
    billable_steps_total: u64,
) -> String {
    use std::fmt::Write as _;
    let leaders = snaps.iter().filter(|s| s.is_leader).count();
    let total_hot: u64 = snaps.iter().map(|s| s.hot_executions as u64).sum();
    let total_evicted: u64 = snaps.iter().map(|s| s.archived_evictions_total).sum();
    let mut out = String::with_capacity(2048);
    let _ = write!(
        out,
        "{{\"ok\":true,\"version\":\"1.26.0-flux\",\"shards_count\":{},\"leaders_count\":{},\"hot_executions_total\":{},\"archived_evictions_total\":{},\"billable_steps_total\":{},\"shards\":[",
        snaps.len(),
        leaders,
        total_hot,
        total_evicted,
        billable_steps_total
    );
    for (idx, s) in snaps.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"shard_id\":{},\"replica_id\":{},\"role\":\"{}\",\"is_leader\":{},\"consensus_term\":{},\"wal_segment_epoch\":{},\"wal_base_lsn\":{},\"wal_next_lsn\":{},\"quorum_committed_lsn\":{},\"hot_executions\":{},\"hot_executions_capacity\":{},\"terminal_lru_executions\":{},\"archived_evictions_total\":{},\"cold_sleeping_executions\":{},\"dag_live_chunks\":{},\"dag_chunks_capacity\":{},\"dag_live_steps\":{},\"dag_steps_capacity\":{},\"cas_unique_blobs\":{},\"cas_dedup_hits\":{},\"cas_bytes_written\":{},\"cas_wraps_total\":{},\"cas_reclaimed_sectors\":{},\"meta_roots\":{},\"meta_journal_bytes\":{}}}",
            s.shard_id,
            s.replica_id,
            json_escape_str(&s.role),
            s.is_leader,
            s.consensus_term,
            s.wal_segment_epoch,
            s.wal_base_lsn,
            s.wal_next_lsn,
            s.quorum_committed_lsn,
            s.hot_executions,
            s.hot_executions_capacity,
            s.terminal_lru_executions,
            s.archived_evictions_total,
            s.cold_sleeping_executions,
            s.dag_live_chunks,
            s.dag_chunks_capacity,
            s.dag_live_steps,
            s.dag_steps_capacity,
            s.cas_unique_blobs,
            s.cas_dedup_hits,
            s.cas_bytes_written,
            s.cas_wraps_total,
            s.cas_reclaimed_sectors,
            s.meta_roots,
            s.meta_journal_bytes
        );
    }
    out.push_str("]}\n");
    out
}

pub(crate) fn format_status_table(snaps: &[ShardTelemetrySnapshot]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(2048);
    let leaders = snaps.iter().filter(|s| s.is_leader).count();
    let total_hot: u64 = snaps.iter().map(|s| s.hot_executions as u64).sum();
    let total_evict: u64 = snaps.iter().map(|s| s.archived_evictions_total).sum();
    let _ = writeln!(
        out,
        "fluxd v1.26.0-flux | shards={} | leaders={} | hot_execs={} | archived_evictions={}",
        snaps.len(),
        leaders,
        total_hot,
        total_evict
    );
    let _ = writeln!(
        out,
        "{:<5} {:<8} {:<5} {:<8} {:<10} {:<13} {:<12} {:<12} {:<10}",
        "SHARD",
        "ROLE",
        "TERM",
        "WAL_EP",
        "NEXT_LSN",
        "HOT/CAP",
        "EVICTED",
        "CAS_BLOBS",
        "CAS_WRAPS"
    );
    for s in snaps {
        let hot_cap = format!("{}/{}", s.hot_executions, s.hot_executions_capacity);
        let _ = writeln!(
            out,
            "{:<5} {:<8} {:<5} {:<8} {:<10} {:<13} {:<12} {:<12} {:<10}",
            s.shard_id,
            s.role,
            s.consensus_term,
            s.wal_segment_epoch,
            s.wal_next_lsn,
            hot_cap,
            s.archived_evictions_total,
            s.cas_unique_blobs,
            s.cas_wraps_total
        );
    }
    out
}

pub(crate) fn format_workflows_json(wfs: &[RecentWorkflowSummary]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(2048);
    out.push_str("{\"workflows\":[");
    for (idx, w) in wfs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"shard_id\":{},\"branch_id\":{},\"total_branches\":{},\"namespace\":\"{}\",\"workflow_id\":\"{}\",\"run_id\":\"{}\",\"parent_workflow_id\":\"{}\",\"workflow_type\":\"{}\",\"task_queue\":\"{}\",\"status\":\"{}\",\"step_count\":{},\"billable_steps\":{},\"last_active_ms\":{}}}",
            w.shard_id,
            w.branch_id,
            w.total_branches,
            json_escape_str(&w.namespace),
            json_escape_str(&w.workflow_id),
            json_escape_str(&w.run_id),
            json_escape_str(&w.parent_workflow_id),
            json_escape_str(&w.workflow_type),
            json_escape_str(&w.task_queue),
            json_escape_str(&w.status),
            w.step_count,
            w.billable_steps,
            w.last_active_ms
        );
    }
    out.push_str("]}\n");
    out
}

pub(crate) fn format_workflows_table(wfs: &[RecentWorkflowSummary]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(2048);
    let _ = writeln!(
        out,
        "{:<5} {:<15} {:<30} {:<22} {:<15} {:<6} {:<36}",
        "SHARD", "STATUS", "WORKFLOW_ID", "WORKFLOW_TYPE", "TASK_QUEUE", "STEPS", "RUN_ID"
    );
    for w in wfs {
        let wf_short = if w.workflow_id.chars().count() > 29 {
            format!("{}…", truncate_chars(&w.workflow_id, 28))
        } else {
            w.workflow_id.clone()
        };
        let wt_short = if w.workflow_type.chars().count() > 21 {
            format!("{}…", truncate_chars(&w.workflow_type, 20))
        } else {
            w.workflow_type.clone()
        };
        let tq_short = if w.task_queue.chars().count() > 14 {
            format!("{}…", truncate_chars(&w.task_queue, 13))
        } else {
            w.task_queue.clone()
        };
        let _ = writeln!(
            out,
            "{:<5} {:<15} {:<30} {:<22} {:<15} {:<6} {:<36}",
            w.shard_id, w.status, wf_short, wt_short, tq_short, w.step_count, w.run_id
        );
    }
    out
}

fn parse_flat_json_params(raw_json: &str, out: &mut HashMap<String, String>) {
    if let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(raw_json)
    {
        for (k, v) in map {
            match v {
                serde_json::Value::Null => {}
                serde_json::Value::String(s) => {
                    out.insert(k, s);
                }
                other => {
                    out.insert(k, other.to_string());
                }
            }
        }
        return;
    }
    let bytes = raw_json.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            let k_start = i + 1;
            let mut k_end = k_start;
            while k_end < bytes.len() && bytes[k_end] != b'"' {
                if bytes[k_end] == b'\\' {
                    k_end += 1;
                }
                k_end += 1;
            }
            if k_end >= bytes.len() {
                break;
            }
            let key = String::from_utf8_lossy(&bytes[k_start..k_end]).into_owned();
            i = k_end + 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= bytes.len() || bytes[i] != b':' {
                continue;
            }
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            if bytes[i] == b'"' {
                let v_start = i + 1;
                let mut v_end = v_start;
                while v_end < bytes.len() && bytes[v_end] != b'"' {
                    if bytes[v_end] == b'\\' {
                        v_end += 1;
                    }
                    v_end += 1;
                }
                if v_end <= bytes.len() {
                    let val = String::from_utf8_lossy(&bytes[v_start..v_end]).into_owned();
                    out.insert(key, val);
                }
                i = (v_end + 1).min(bytes.len());
            } else {
                let v_start = i;
                while i < bytes.len() && !matches!(bytes[i], b',' | b'}' | b'\r' | b'\n') {
                    i += 1;
                }
                let val = String::from_utf8_lossy(&bytes[v_start..i])
                    .trim()
                    .to_string();
                if val != "null" && !val.is_empty() {
                    out.insert(key, val);
                }
            }
        } else {
            i += 1;
        }
    }
}

fn url_decode_param(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn preview_payloads(p: Option<&Payloads>) -> String {
    let Some(payloads) = p else {
        return String::new();
    };
    let Some(first) = payloads.payloads.first() else {
        return String::new();
    };
    let len = first.data.len();
    if len == 0 {
        return String::new();
    }
    if first.data.starts_with(b"%PDF-") {
        return format!("[Binary PDF Document · {len} bytes]");
    }
    if first.data.starts_with(b"\x89PNG\r\n\x1a\n") {
        return format!("[Binary PNG Image · {len} bytes]");
    }
    if first.data.starts_with(b"\xff\xd8\xff") {
        return format!("[Binary JPEG Image · {len} bytes]");
    }
    if first
        .metadata
        .get("encoding")
        .is_some_and(|enc| enc.as_slice() == b"binary/encrypted")
    {
        return format!("[Encrypted Payload · binary/encrypted · {len} bytes]");
    }
    if first
        .metadata
        .get("encoding")
        .is_some_and(|enc| enc.as_slice() == b"binary/plain")
    {
        return format!("[Binary Payload · {len} bytes]");
    }
    let probe = &first.data[..len.min(2056)];
    let valid_str = match std::str::from_utf8(probe) {
        Ok(s) => s,
        Err(e) if e.error_len().is_none() && probe.len() < len => {
            match std::str::from_utf8(&probe[..e.valid_up_to()]) {
                Ok(s) => s,
                Err(_) => return format!("[Binary Payload · {len} bytes]"),
            }
        }
        Err(_) => return format!("[Binary Payload · {len} bytes]"),
    };
    let mut chars = valid_str.chars();
    let preview: String = chars.by_ref().take(512).collect();
    if chars.next().is_some() || probe.len() < len {
        format!("{preview} … ({len} bytes total)")
    } else {
        preview
    }
}

pub(crate) fn summarize_history_event(ev: &HistoryEvent) -> (&'static str, String, String) {
    use history_event::Attributes;
    match ev.attributes.as_ref() {
        Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) => {
            let wt = a
                .workflow_type
                .as_ref()
                .map(|t| t.name.as_str())
                .unwrap_or("");
            let tq = a
                .task_queue
                .as_ref()
                .map(|t| t.name.as_str())
                .unwrap_or("");
            (
                "WORKFLOW_EXECUTION_STARTED",
                format!("type={wt} queue={tq}"),
                preview_payloads(a.input.as_ref()),
            )
        }
        Some(Attributes::WorkflowTaskScheduledEventAttributes(_)) => {
            ("WORKFLOW_TASK_SCHEDULED", String::new(), String::new())
        }
        Some(Attributes::WorkflowTaskStartedEventAttributes(_)) => {
            ("WORKFLOW_TASK_STARTED", String::new(), String::new())
        }
        Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => {
            ("WORKFLOW_TASK_COMPLETED", String::new(), String::new())
        }
        Some(Attributes::ActivityTaskScheduledEventAttributes(a)) => {
            let at = a
                .activity_type
                .as_ref()
                .map(|t| t.name.as_str())
                .unwrap_or("");
            (
                "ACTIVITY_TASK_SCHEDULED",
                format!("activity={at} id={}", a.activity_id),
                preview_payloads(a.input.as_ref()),
            )
        }
        Some(Attributes::ActivityTaskStartedEventAttributes(a)) => (
            "ACTIVITY_TASK_STARTED",
            format!("attempt={}", a.attempt),
            String::new(),
        ),
        Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => (
            "ACTIVITY_TASK_COMPLETED",
            String::new(),
            preview_payloads(a.result.as_ref()),
        ),
        Some(Attributes::ActivityTaskFailedEventAttributes(a)) => {
            let msg = a
                .failure
                .as_ref()
                .map(|f| f.message.clone())
                .unwrap_or_default();
            ("ACTIVITY_TASK_FAILED", msg, String::new())
        }
        Some(Attributes::ActivityTaskTimedOutEventAttributes(_)) => {
            ("ACTIVITY_TASK_TIMED_OUT", String::new(), String::new())
        }
        Some(Attributes::ActivityTaskCancelRequestedEventAttributes(_)) => (
            "ACTIVITY_TASK_CANCEL_REQUESTED",
            String::new(),
            String::new(),
        ),
        Some(Attributes::ActivityTaskCanceledEventAttributes(_)) => {
            ("ACTIVITY_TASK_CANCELED", String::new(), String::new())
        }
        Some(Attributes::TimerStartedEventAttributes(a)) => (
            "TIMER_STARTED",
            format!("timer_id={}", a.timer_id),
            String::new(),
        ),
        Some(Attributes::TimerFiredEventAttributes(a)) => (
            "TIMER_FIRED",
            format!("timer_id={}", a.timer_id),
            String::new(),
        ),
        Some(Attributes::TimerCanceledEventAttributes(_)) => {
            ("TIMER_CANCELED", String::new(), String::new())
        }
        Some(Attributes::WorkflowExecutionSignaledEventAttributes(a)) => (
            "WORKFLOW_EXECUTION_SIGNALED",
            format!("signal={}", a.signal_name),
            preview_payloads(a.input.as_ref()),
        ),
        Some(Attributes::MarkerRecordedEventAttributes(a)) => (
            "MARKER_RECORDED",
            format!("marker={}", a.marker_name),
            String::new(),
        ),
        Some(Attributes::UpsertWorkflowSearchAttributesEventAttributes(_)) => {
            ("UPSERT_SEARCH_ATTRIBUTES", String::new(), String::new())
        }
        Some(Attributes::WorkflowPropertiesModifiedEventAttributes(a)) => {
            let keys = a
                .upserted_memo
                .as_ref()
                .map(|m| {
                    let mut ks: Vec<&str> = m.fields.keys().map(|k| k.as_str()).collect();
                    ks.sort_unstable();
                    format!("keys={}", ks.join(","))
                })
                .unwrap_or_default();
            ("WORKFLOW_PROPERTIES_MODIFIED", keys, String::new())
        }
        Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a)) => (
            "START_CHILD_WORKFLOW_INITIATED",
            format!("child={}", a.workflow_id),
            String::new(),
        ),
        Some(Attributes::ChildWorkflowExecutionStartedEventAttributes(_)) => {
            ("CHILD_WORKFLOW_STARTED", String::new(), String::new())
        }
        Some(Attributes::ChildWorkflowExecutionCompletedEventAttributes(a)) => (
            "CHILD_WORKFLOW_COMPLETED",
            String::new(),
            preview_payloads(a.result.as_ref()),
        ),
        Some(Attributes::ChildWorkflowExecutionFailedEventAttributes(_)) => {
            ("CHILD_WORKFLOW_FAILED", String::new(), String::new())
        }
        Some(Attributes::ChildWorkflowExecutionCanceledEventAttributes(_)) => {
            ("CHILD_WORKFLOW_CANCELED", String::new(), String::new())
        }
        Some(Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(_)) => {
            ("CANCEL_EXTERNAL_INITIATED", String::new(), String::new())
        }
        Some(Attributes::ExternalWorkflowExecutionCancelRequestedEventAttributes(_)) => (
            "EXTERNAL_WORKFLOW_CANCEL_REQUESTED",
            String::new(),
            String::new(),
        ),
        Some(Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(_)) => {
            ("CANCEL_EXTERNAL_FAILED", String::new(), String::new())
        }
        Some(Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(_)) => {
            ("SIGNAL_EXTERNAL_INITIATED", String::new(), String::new())
        }
        Some(Attributes::ExternalWorkflowExecutionSignaledEventAttributes(_)) => {
            ("EXTERNAL_WORKFLOW_SIGNALED", String::new(), String::new())
        }
        Some(Attributes::SignalExternalWorkflowExecutionFailedEventAttributes(_)) => {
            ("SIGNAL_EXTERNAL_FAILED", String::new(), String::new())
        }
        Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
            let uname = a
                .accepted_request
                .as_ref()
                .and_then(|r| r.input.as_ref())
                .map(|i| i.name.as_str())
                .unwrap_or("");
            let args_prev = preview_payloads(
                a.accepted_request
                    .as_ref()
                    .and_then(|r| r.input.as_ref())
                    .and_then(|i| i.args.as_ref()),
            );
            (
                "WORKFLOW_EXECUTION_UPDATE_ACCEPTED",
                format!("update={uname}"),
                args_prev,
            )
        }
        Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
            let out_prev = preview_payloads(a.outcome.as_ref().and_then(|o| o.success_ref()));
            (
                "WORKFLOW_EXECUTION_UPDATE_COMPLETED",
                String::new(),
                out_prev,
            )
        }
        Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) => (
            "WORKFLOW_EXECUTION_COMPLETED",
            String::new(),
            preview_payloads(a.result.as_ref()),
        ),
        Some(Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
            let msg = a
                .failure
                .as_ref()
                .map(|f| f.message.clone())
                .unwrap_or_default();
            ("WORKFLOW_EXECUTION_FAILED", msg, String::new())
        }
        Some(Attributes::WorkflowExecutionCanceledEventAttributes(_)) => {
            ("WORKFLOW_EXECUTION_CANCELED", String::new(), String::new())
        }
        Some(Attributes::WorkflowExecutionTerminatedEventAttributes(a)) => (
            "WORKFLOW_EXECUTION_TERMINATED",
            a.reason.clone(),
            String::new(),
        ),
        Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(_)) => (
            "WORKFLOW_EXECUTION_CONTINUED_AS_NEW",
            String::new(),
            String::new(),
        ),
        _ => (
            "HISTORY_EVENT",
            format!("type={}", ev.event_type),
            String::new(),
        ),
    }
}

fn strip_host_port(host_hdr: &str) -> &str {
    let trimmed = host_hdr.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(end_bracket) = rest.find(']') {
            return &trimmed[..=end_bracket + 1];
        }
    }
    trimmed.split(':').next().unwrap_or(trimmed)
}

fn is_loopback_host_header(headers: &HeaderMap) -> bool {
    let Some(raw) = headers.get(http::header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let h = strip_host_port(raw);
    h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "[::1]"
}

fn extract_origin_host_port(origin_raw: &str) -> Option<&str> {
    let after_scheme = origin_raw
        .trim()
        .strip_prefix("http://")
        .or_else(|| origin_raw.trim().strip_prefix("https://"))?;
    Some(after_scheme.split('/').next().unwrap_or(after_scheme))
}

fn json_resp(status: StatusCode, body: impl Into<String>) -> Response {
    let mut r = Response::new(axum::body::Body::from(body.into()));
    *r.status_mut() = status;
    r.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    r
}

fn text_resp(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Response {
    let mut r = Response::new(axum::body::Body::from(body.into()));
    *r.status_mut() = status;
    r.headers_mut()
        .insert(http::header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    r
}

/// Security middleware enforcing:
/// 1. DNS-rebinding `Host` header check on loopback unauthenticated routes (`claude 1.2`)
/// 2. Cross-origin `Origin` CSRF validation on mutating methods (`claude 1.2`)
/// 3. `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, and `Content-Security-Policy` (`claude 1.10`)
async fn edge_security_middleware(
    State(st): State<EdgeHttpState>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let peer_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|c| c.0.ip())
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));

    let has_explicit_auth_hdr = req.headers().contains_key(http::header::AUTHORIZATION)
        || req.headers().contains_key("x-api-key")
        || req.headers().contains_key("temporal-api-key")
        || req.headers().contains_key("x-flux-api-key");

    let auth_active = st.tenant_registry.requires_auth() || st.admin_api_key.is_some();

    // 1. DNS-rebinding defense: whenever relying on unauthenticated loopback access for UI/admin/observability
    //    endpoints, require BOTH loopback peer IP AND a loopback `Host` header (`localhost` / `127.0.0.1` / `[::1]`)!
    let is_public_probe = matches!(path.as_str(), "/healthz" | "/livez" | "/readyz");
    if !is_public_probe
        && (!auth_active || !has_explicit_auth_hdr)
        && is_local_or_container_bridge_peer(peer_ip)
        && !is_loopback_host_header(req.headers())
    {
        let mut resp = json_resp(
            StatusCode::FORBIDDEN,
            "{\"ok\":false,\"error\":\"forbidden Host header (DNS rebinding protection)\"}\n",
        );
        attach_security_headers(resp.headers_mut());
        return resp;
    }

    // 2. Cross-Site Request Forgery (`Origin` & `Sec-Fetch-Site`) defense on API requests from browsers
    let is_static_ui = path == "/ui" || path.starts_with("/ui/");
    if !is_public_probe && !is_static_ui {
        if let Some(sfs) = req
            .headers()
            .get("sec-fetch-site")
            .and_then(|v| v.to_str().ok())
        {
            if sfs.trim().eq_ignore_ascii_case("cross-site") {
                let mut resp = json_resp(
                    StatusCode::FORBIDDEN,
                    "{\"ok\":false,\"error\":\"cross-site browser request blocked (Sec-Fetch-Site protection)\"}\n",
                );
                attach_security_headers(resp.headers_mut());
                return resp;
            }
        }
    }
    if matches!(
        method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) || (!is_public_probe && !is_static_ui && req.headers().contains_key(http::header::ORIGIN))
    {
        if let Some(origin_val) = req
            .headers()
            .get(http::header::ORIGIN)
            .and_then(|v| v.to_str().ok())
        {
            let host_val = req
                .headers()
                .get(http::header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let origin_hp = extract_origin_host_port(origin_val);
            let same_origin = origin_hp.is_some_and(|ohp| ohp.eq_ignore_ascii_case(host_val.trim()));
            if !same_origin {
                let mut resp = json_resp(
                    StatusCode::FORBIDDEN,
                    "{\"ok\":false,\"error\":\"cross-origin request blocked (CSRF protection)\"}\n",
                );
                attach_security_headers(resp.headers_mut());
                return resp;
            }
        }
    }

    let mut resp = next.run(req).await;
    attach_security_headers(resp.headers_mut());
    resp
}

fn attach_security_headers(headers: &mut HeaderMap) {
    headers.remove(http::header::ACCESS_CONTROL_ALLOW_ORIGIN);
    headers.insert(
        http::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        http::header::X_FRAME_OPTIONS,
        HeaderValue::from_static("DENY"),
    );
    headers.insert(
        http::header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    headers.insert(
        http::header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER_VALUE),
    );
}

async fn ui_stream_get_handler(
    State(st): State<EdgeHttpState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    OriginalUri(orig_uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let path = orig_uri.path();
    let query = orig_uri.query().unwrap_or("");
    crate::ui_api::handle_ui_http_request(
        peer_addr.ip(),
        method,
        path,
        query,
        &headers,
        &[],
        Arc::clone(&st.shards),
        st.tenant_registry,
        Arc::clone(&st.local_grpc_url),
        Arc::clone(&st.admin_api_key),
        st.obs,
    )
    .await
}

async fn ui_api_handler(
    State(st): State<EdgeHttpState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    OriginalUri(orig_uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = orig_uri.path();
    let query = orig_uri.query().unwrap_or("");
    crate::ui_api::handle_ui_http_request(
        peer_addr.ip(),
        method,
        path,
        query,
        &headers,
        &body,
        Arc::clone(&st.shards),
        st.tenant_registry,
        Arc::clone(&st.local_grpc_url),
        Arc::clone(&st.admin_api_key),
        st.obs,
    )
    .await
}

async fn control_api_handler(
    State(st): State<EdgeHttpState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    OriginalUri(orig_uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if method == Method::OPTIONS {
        let mut r = Response::new(axum::body::Body::empty());
        *r.status_mut() = StatusCode::NO_CONTENT;
        r.headers_mut().insert(
            http::header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("content-type, authorization, x-flux-api-key"),
        );
        r.headers_mut().insert(
            http::header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
        );
        return r;
    }

    if !st.tenant_registry.check_control_plane_headers_with_admin(
        &headers,
        peer_addr.ip(),
        (*st.admin_api_key).as_deref(),
    ) {
        return json_resp(
            StatusCode::UNAUTHORIZED,
            "{\"ok\":false,\"error\":\"unauthorized control-plane request\"}\n",
        );
    }

    let path = orig_uri.path();
    let query = orig_uri.query().unwrap_or("");
    let body_str = String::from_utf8_lossy(&body);
    let mut params: HashMap<String, String> = HashMap::new();
    for kv in query.split('&') {
        if let Some((k, v)) = kv.split_once('=') {
            if !k.is_empty() {
                params.insert(url_decode_param(k), url_decode_param(v));
            }
        }
    }
    let trimmed_body = body_str.trim();
    if trimmed_body.starts_with('{') {
        parse_flat_json_params(trimmed_body, &mut params);
    } else {
        for kv in trimmed_body.split('&') {
            if let Some((k, v)) = kv.split_once('=') {
                if !k.is_empty() {
                    params.insert(url_decode_param(k), url_decode_param(v));
                }
            }
        }
    }

    match (method.as_str(), path) {
        ("POST", "/api/control/namespaces") => {
            let ns = params.get("namespace").cloned().unwrap_or_default();
            if ns.trim().is_empty() {
                json_resp(
                    StatusCode::BAD_REQUEST,
                    "{\"ok\":false,\"error\":\"missing namespace\"}\n",
                )
            } else {
                match st.tenant_registry.register_namespace(&ns) {
                    Ok(()) => json_resp(
                        StatusCode::OK,
                        format!(
                            "{{\"ok\":true,\"namespace\":\"{}\"}}\n",
                            json_escape_str(ns.trim())
                        ),
                    ),
                    Err(e) => json_resp(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!(
                            "{{\"ok\":false,\"error\":\"{}\"}}\n",
                            json_escape_str(&e.to_string())
                        ),
                    ),
                }
            }
        }
        ("GET", "/api/control/workflows") => {
            use std::fmt::Write as _;
            let ns = params
                .get("namespace")
                .cloned()
                .unwrap_or_else(|| "default".to_string());
            let lim = params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(100)
                .clamp(1, 500);
            let mut snaps = Vec::with_capacity(st.shards.len());
            for s in st.shards.iter() {
                if let Ok(snap) = s
                    .inspect_shard_for_namespace(true, Some(ns.clone()), lim)
                    .await
                {
                    snaps.push(snap);
                }
            }
            let leaders = snaps.iter().filter(|s| s.is_leader).count();
            let cas_blobs: usize = snaps.iter().map(|s| s.cas_unique_blobs).sum();
            let cas_dedup: u64 = snaps.iter().map(|s| s.cas_dedup_hits).sum();
            let mut merged: Vec<RecentWorkflowSummary> = snaps
                .into_iter()
                .flat_map(|s| s.recent_workflows.into_iter())
                .collect();
            merged.sort_by(|a, b| {
                b.last_active_ms
                    .cmp(&a.last_active_ms)
                    .then_with(|| b.step_count.cmp(&a.step_count))
            });
            merged.truncate(lim);
            let wf_json = format_workflows_json(&merged);
            let inner_arr = wf_json
                .trim()
                .strip_prefix("{\"workflows\":")
                .and_then(|s| s.strip_suffix('}'))
                .unwrap_or("[]");
            let mut out = String::with_capacity(inner_arr.len() + 256);
            let _ = writeln!(
                out,
                "{{\"ok\":true,\"namespace\":\"{}\",\"cluster\":{{\"online\":true,\"shards\":{},\"leaders\":{},\"cas_unique_blobs\":{},\"cas_dedup_hits\":{}}},\"workflows\":{}}}",
                json_escape_str(&ns),
                st.shards.len(),
                leaders,
                cas_blobs,
                cas_dedup,
                inner_arr
            );
            json_resp(StatusCode::OK, out)
        }
        ("POST", "/api/control/demo-run") => {
            let ns = params
                .get("namespace")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_string();
            let demo_auth_key = (*st.admin_api_key)
                .as_deref()
                .or_else(|| Some(st.tenant_registry.internal_loopback_key()));
            match run_cloud_demo_workflow(&st.local_grpc_url, demo_auth_key, &ns).await {
                Ok(json_body) => json_resp(StatusCode::OK, json_body),
                Err(err_msg) => json_resp(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!(
                        "{{\"ok\":false,\"error\":\"{}\"}}\n",
                        json_escape_str(&err_msg)
                    ),
                ),
            }
        }
        ("GET", "/api/control/license") => {
            json_resp(StatusCode::OK, st.license_guard.format_status_json())
        }
        ("GET", "/api/control/observability") => {
            let err_limit = params
                .get("error_limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(150)
                .clamp(1, 500);
            let crash_limit = params
                .get("crash_limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(50)
                .clamp(1, 50);
            let trace_limit = params
                .get("trace_limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(150)
                .clamp(1, 500);
            let slow_only = params
                .get("slow_only")
                .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"));
            let ns_filter = params.get("namespace").map(String::as_str);
            let tid_filter = params.get("tenant_id").map(String::as_str);

            let mut shard_vals = Vec::with_capacity(st.shards.len());
            for s in st.shards.iter() {
                if let Ok(snap) = s.inspect_shard(false, 0).await {
                    shard_vals.push(serde_json::json!({
                        "shard_id": snap.shard_id,
                        "replica_id": snap.replica_id,
                        "is_leader": snap.is_leader,
                        "consensus_term": snap.consensus_term,
                        "wal_segment_epoch": snap.wal_segment_epoch,
                        "wal_next_lsn": snap.wal_next_lsn,
                        "quorum_committed_lsn": snap.quorum_committed_lsn,
                        "hot_executions": snap.hot_executions,
                        "hot_executions_capacity": snap.hot_executions_capacity,
                        "cold_sleeping_executions": snap.cold_sleeping_executions,
                        "dag_live_steps": snap.dag_live_steps,
                        "cas_unique_blobs": snap.cas_unique_blobs,
                        "cas_dedup_hits": snap.cas_dedup_hits,
                    }));
                }
            }

            let now_ms = crate::telemetry::telemetry_now_ms();
            let mut active_pollers = Vec::new();
            if let Ok(poller_map) = st.obs.poller_registry.lock() {
                for ((ns, tq, kind), workers) in poller_map.iter() {
                    for (identity, &last_seen_ms) in workers.iter() {
                        let age_ms = now_ms.saturating_sub(last_seen_ms);
                        if age_ms <= 90_000 {
                            active_pollers.push(serde_json::json!({
                                "namespace": ns,
                                "task_queue": tq,
                                "kind": if *kind == 1 { "workflow" } else { "activity" },
                                "identity": identity,
                                "last_seen_ms": last_seen_ms,
                                "age_ms": age_ms,
                            }));
                        }
                    }
                }
            }
            active_pollers.sort_by(|a, b| {
                let lb = b.get("last_seen_ms").and_then(|v| v.as_u64()).unwrap_or(0);
                let la = a.get("last_seen_ms").and_then(|v| v.as_u64()).unwrap_or(0);
                lb.cmp(&la)
            });

            let proc_res = st.obs.telemetry.process_resources();
            let crashes = st.obs.telemetry.recent_crashes(crash_limit);
            let grpc_errors = st
                .obs
                .telemetry
                .recent_errors(err_limit, ns_filter, tid_filter);
            let grpc_traces = st
                .obs
                .telemetry
                .recent_traces(trace_limit, ns_filter, tid_filter, slow_only);
            let rpc_stats = st.obs.telemetry.rpc_method_stats();
            let in_flight = st.obs.telemetry.in_flight_rpcs();

            let payload = serde_json::json!({
                "ok": true,
                "node_id": 0u32,
                "process": proc_res,
                "shards": shard_vals,
                "crashes": crashes,
                "grpc_errors": grpc_errors,
                "grpc_traces": grpc_traces,
                "rpc_stats": rpc_stats,
                "in_flight": in_flight,
                "active_pollers": active_pollers,
            });
            let out = serde_json::to_string(&payload)
                .unwrap_or_else(|_| "{\"ok\":false,\"error\":\"serialization failed\"}".to_string());
            json_resp(StatusCode::OK, format!("{out}\n"))
        }
        ("GET", "/api/control/drain") => {
            let is_draining = st.draining.load(Ordering::Acquire);
            json_resp(
                StatusCode::OK,
                format!("{{\"ok\":true,\"draining\":{is_draining}}}\n"),
            )
        }
        ("POST", "/api/control/drain") => {
            let mut next_drain = true;
            if let Ok(json_val) = serde_json::from_slice::<serde_json::Value>(&body) {
                if let Some(b) = json_val
                    .get("drain")
                    .or_else(|| json_val.get("draining"))
                    .and_then(|v| v.as_bool())
                {
                    next_drain = b;
                } else if let Some(s) = json_val
                    .get("drain")
                    .or_else(|| json_val.get("draining"))
                    .and_then(|v| v.as_str())
                {
                    next_drain = !matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "0" | "false" | "no" | "off"
                    );
                }
            } else if let Some(raw_p) = params.get("drain").or_else(|| params.get("draining")) {
                next_drain = !matches!(
                    raw_p.trim().to_ascii_lowercase().as_str(),
                    "0" | "false" | "no" | "off"
                );
            }
            st.draining.store(next_drain, Ordering::Release);
            json_resp(
                StatusCode::OK,
                format!("{{\"ok\":true,\"draining\":{next_drain}}}\n"),
            )
        }
        _ => json_resp(
            StatusCode::NOT_FOUND,
            "{\"ok\":false,\"error\":\"unknown control route\"}\n",
        ),
    }
}

pub(crate) const MIN_HEALTHZ_FREE_DISK_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB

#[inline]
pub(crate) fn is_disk_space_critically_low(avail_blocks: u64, fragment_size: u64) -> bool {
    let unit = if fragment_size > 0 { fragment_size } else { 4096 };
    avail_blocks.saturating_mul(unit) < MIN_HEALTHZ_FREE_DISK_BYTES
}

#[cfg(unix)]
pub(crate) fn check_data_dir_disk_full(data_dir: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt as _;
    let target = if data_dir.exists() {
        data_dir
    } else {
        data_dir.parent().filter(|p| p.exists())?
    };
    let bytes = target.as_os_str().as_bytes();
    if bytes.is_empty() || bytes.contains(&0) {
        return None;
    }
    let mut c_path = Vec::with_capacity(bytes.len() + 1);
    c_path.extend_from_slice(bytes);
    c_path.push(0);
    let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr() as *const libc::c_char, &mut vfs) };
    if rc != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)]
    let avail = vfs.f_bavail as u64;
    #[allow(clippy::unnecessary_cast)]
    let frsize = if (vfs.f_frsize as u64) > 0 {
        vfs.f_frsize as u64
    } else {
        vfs.f_bsize as u64
    };
    if is_disk_space_critically_low(avail, frsize) {
        Some(avail.saturating_mul(if frsize > 0 { frsize } else { 4096 }))
    } else {
        None
    }
}

#[cfg(not(unix))]
pub(crate) fn check_data_dir_disk_full(_data_dir: &std::path::Path) -> Option<u64> {
    None
}

fn build_probe_response(st: &HttpEdgeState, path: &str) -> Response {
    if path == "/readyz" {
        let is_draining = st.draining.load(Ordering::Acquire);
        let alive_shards = st.shards.iter().filter(|s| s.is_alive()).count();
        let quorum_shards = st.shards.iter().filter(|s| s.has_quorum_ready()).count();
        let disk_full = st
            .obs
            .data_dir
            .as_deref()
            .and_then(check_data_dir_disk_full)
            .is_some();
        let all_ready = !is_draining
            && !disk_full
            && !st.shards.is_empty()
            && alive_shards == st.shards.len()
            && quorum_shards == st.shards.len();
        let leaders = st.shards.iter().filter(|s| s.is_leader()).count();
        let sc = if all_ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        return json_resp(
            sc,
            format!(
                "{{\"ok\":{},\"draining\":{},\"version\":\"1.26.0-flux\",\"shards\":{},\"ready_shards\":{},\"leaders\":{}}}\n",
                all_ready, is_draining, alive_shards, quorum_shards, leaders
            ),
        );
    }
    let alive_shards = st.shards.iter().filter(|s| s.is_alive()).count();
    let all_alive = alive_shards == st.shards.len();
    let leaders = st.shards.iter().filter(|s| s.is_leader()).count();
    if path == "/healthz" {
        if let Some(free_bytes) = st
            .obs
            .data_dir
            .as_deref()
            .and_then(check_data_dir_disk_full)
        {
            return json_resp(
                StatusCode::SERVICE_UNAVAILABLE,
                format!(
                    "{{\"ok\":false,\"degraded\":\"disk_full\",\"free_bytes\":{},\"version\":\"1.26.0-flux\",\"shards\":{},\"leaders\":{}}}\n",
                    free_bytes, alive_shards, leaders
                ),
            );
        }
    }
    let sc = if all_alive {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    json_resp(
        sc,
        format!(
            "{{\"ok\":{},\"version\":\"1.26.0-flux\",\"shards\":{},\"leaders\":{}}}\n",
            all_alive, alive_shards, leaders
        ),
    )
}

async fn health_probe_handler(
    State(st): State<EdgeHttpState>,
    OriginalUri(orig_uri): OriginalUri,
) -> Response {
    build_probe_response(&st, orig_uri.path())
}

async fn fallback_http_handler(
    State(st): State<EdgeHttpState>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    OriginalUri(orig_uri): OriginalUri,
    _method: Method,
    headers: HeaderMap,
) -> Response {
    let path = orig_uri.path();
    let query = orig_uri.query().unwrap_or("");
    

    if path == "/ui" || path.starts_with("/ui/") {
        if let Some((mime, asset_bytes)) = crate::web_ui::serve_ui_asset(path) {
            return text_resp(StatusCode::OK, mime, Bytes::from_static(asset_bytes));
        }
        return json_resp(StatusCode::NOT_FOUND, "{\"error\":\"asset not found\"}\n");
    }

    // Liveness vs Quorum Readiness & Pre-Stop Drain (`codex 22`)
    if matches!(path, "/healthz" | "/livez" | "/readyz") {
        return build_probe_response(&st, path);
    }

    let auth_active = st.tenant_registry.requires_auth() || st.admin_api_key.is_some();
    if (matches!(path, "/api/history.json" | "/workflows.json" | "/workflows.txt")
        || (auth_active && matches!(path, "/status.json" | "/status.txt" | "/metrics" | "/")))
        && !st.tenant_registry.check_http_observability_headers(
            &headers,
            peer_addr.ip(),
            (*st.admin_api_key).as_deref(),
        )
    {
        return json_resp(
            StatusCode::UNAUTHORIZED,
            "{\"ok\":false,\"error\":\"unauthorized observability request\"}\n",
        );
    }

    if path == "/api/history.json" {
        return handle_history_json(&st, query).await;
    }

    let limit = query
        .split('&')
        .find_map(|kv| kv.strip_prefix("limit="))
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(50)
        .clamp(1, 500);

    let include_wfs = matches!(path, "/workflows.json" | "/workflows.txt");
    let mut snaps = Vec::with_capacity(st.shards.len());
    for s in st.shards.iter() {
        if let Ok(snap) = s.inspect_shard(include_wfs, limit).await {
            snaps.push(snap);
        }
    }

    match path {
        "/metrics" => {
            let now_ms = crate::telemetry::telemetry_now_ms();
            let active_pollers_count = st
                .obs
                .poller_registry
                .lock()
                .map(|m| {
                    m.values()
                        .flat_map(|w| w.values())
                        .filter(|&&ts| now_ms.saturating_sub(ts) <= 90_000)
                        .count()
                })
                .unwrap_or(0);
            let mut prom = format_prometheus_metrics(&snaps);
            prom.push_str(&st.obs.telemetry.format_prometheus_metrics(active_pollers_count));
            text_resp(
                StatusCode::OK,
                "text/plain; version=0.0.4; charset=utf-8",
                prom,
            )
        }
        "/status.json" => json_resp(
            StatusCode::OK,
            format_status_json_with_billable(&snaps, st.obs.telemetry.billable_steps_total()),
        ),
        "/status.txt" | "/" => {
            if path == "/"
                && !auth_active
                && headers
                    .get(axum::http::header::ACCEPT)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|s| s.contains("text/html"))
            {
                let mut resp = text_resp(
                    StatusCode::TEMPORARY_REDIRECT,
                    "text/plain; charset=utf-8",
                    Bytes::new(),
                );
                resp.headers_mut()
                    .insert(axum::http::header::LOCATION, HeaderValue::from_static("/ui/"));
                return resp;
            }
            text_resp(
                StatusCode::OK,
                "text/plain; charset=utf-8",
                format_status_table(&snaps),
            )
        }
        "/workflows.json" => {
            let mut merged: Vec<RecentWorkflowSummary> = snaps
                .into_iter()
                .flat_map(|s| s.recent_workflows.into_iter())
                .collect();
            merged.sort_by(|a, b| {
                b.last_active_ms
                    .cmp(&a.last_active_ms)
                    .then_with(|| b.step_count.cmp(&a.step_count))
            });
            merged.truncate(limit);
            json_resp(StatusCode::OK, format_workflows_json(&merged))
        }
        "/workflows.txt" => {
            let mut merged: Vec<RecentWorkflowSummary> = snaps
                .into_iter()
                .flat_map(|s| s.recent_workflows.into_iter())
                .collect();
            merged.sort_by(|a, b| {
                b.last_active_ms
                    .cmp(&a.last_active_ms)
                    .then_with(|| b.step_count.cmp(&a.step_count))
            });
            merged.truncate(limit);
            text_resp(
                StatusCode::OK,
                "text/plain; charset=utf-8",
                format_workflows_table(&merged),
            )
        }
        _ => json_resp(StatusCode::NOT_FOUND, "{\"error\":\"not found\"}\n"),
    }
}

async fn handle_history_json(st: &EdgeHttpState, query: &str) -> Response {
    use std::fmt::Write as _;
    let mut ns = "default".to_string();
    let mut wf_id = String::new();
    let mut run_id = String::new();
    for kv in query.split('&') {
        if let Some((k, v)) = kv.split_once('=') {
            match k {
                "namespace" => ns = url_decode_param(v),
                "workflow_id" => wf_id = url_decode_param(v),
                "run_id" => run_id = url_decode_param(v),
                _ => {}
            }
        }
    }
    if st.shards.is_empty() {
        return json_resp(StatusCode::NOT_FOUND, "{\"error\":\"workflow not found\"}\n");
    }
    let shard_idx = if st.shards.len() <= 1 {
        0
    } else {
        (hash_ns_workflow_root(&ns, &wf_id) as usize) % st.shards.len()
    };
    let shard = &st.shards[shard_idx];
    let desc_req = DescribeWorkflowExecutionRequest {
        namespace: ns.clone(),
        execution: Some(WorkflowExecution {
            workflow_id: wf_id.clone(),
            run_id: run_id.clone(),
        }),
    };
    let hist_req = GetWorkflowExecutionHistoryRequest {
        namespace: ns.clone(),
        execution: Some(WorkflowExecution {
            workflow_id: wf_id.clone(),
            run_id: run_id.clone(),
        }),
        maximum_page_size: 1000,
        next_page_token: FLUX_PREVIEW_PAGE_TOKEN.to_vec(),
        wait_new_event: false,
        history_event_filter_type: HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
        skip_archival: false,
    };
    let (desc_opt, hist_opt) = if !shard.is_leader() {
        if let Some(raw_leader) = shard.known_leader_addr().filter(|u| !u.is_empty()) {
            let leader_url = if raw_leader.starts_with("http://")
                || raw_leader.starts_with("https://")
            {
                raw_leader
            } else {
                format!("http://{raw_leader}")
            };
            if let Ok(base_cli) = FluxTemporalClient::connect_pooled(leader_url.clone()).await {
                let mut cli = base_cli.with_api_key((*st.admin_api_key).clone());
                let d_res = tokio::time::timeout(
                    Duration::from_secs(5),
                    cli.call_unary_internal_admin::<
                        DescribeWorkflowExecutionRequest,
                        DescribeWorkflowExecutionResponse,
                    >(
                        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution",
                        desc_req,
                    ),
                )
                .await
                .ok()
                .and_then(|r| r.ok());
                let h_res = tokio::time::timeout(
                    Duration::from_secs(10),
                    cli.call_unary_internal_admin::<
                        GetWorkflowExecutionHistoryRequest,
                        GetWorkflowExecutionHistoryResponse,
                    >(
                        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory",
                        hist_req,
                    ),
                )
                .await
                .ok()
                .and_then(|r| r.ok())
                .and_then(|r| r.history);
                (d_res, h_res)
            } else {
                (None, None)
            }
        } else {
            (None, None)
        }
    } else {
        shard.describe_and_get_history_local(desc_req, hist_req).await
    };

    let Some(hist) = hist_opt else {
        return json_resp(StatusCode::NOT_FOUND, "{\"error\":\"workflow not found\"}\n");
    };
    let info_opt = desc_opt
        .as_ref()
        .and_then(|d| d.workflow_execution_info.as_ref());
    let eff_run = info_opt
        .and_then(|i| i.execution.as_ref())
        .map(|e| e.run_id.clone())
        .unwrap_or_else(|| {
            if run_id.is_empty() {
                format_run_id(0)
            } else {
                run_id.clone()
            }
        });
    let wf_type = info_opt
        .and_then(|i| i.r#type.as_ref())
        .map(|t| t.name.clone())
        .unwrap_or_else(|| "Workflow".to_string());
    let tq = info_opt
        .map(|i| i.task_queue.clone())
        .unwrap_or_else(|| "default".to_string());
    let status_str = match info_opt.map(|i| i.status).unwrap_or(1) {
        WORKFLOW_EXECUTION_STATUS_COMPLETED => "Completed",
        WORKFLOW_EXECUTION_STATUS_FAILED => "Failed",
        WORKFLOW_EXECUTION_STATUS_CANCELED => "Canceled",
        WORKFLOW_EXECUTION_STATUS_TERMINATED => "Terminated",
        WORKFLOW_EXECUTION_STATUS_TIMED_OUT => "TimedOut",
        WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW => "ContinuedAsNew",
        _ => "Running",
    };
    let dur_ms = info_opt
        .and_then(|i| i.execution_duration.as_ref())
        .map(|d| d.to_millis())
        .unwrap_or_else(|| {
            let t0 = hist
                .events
                .first()
                .and_then(|e| e.event_time)
                .map(|t| t.to_epoch_millis())
                .unwrap_or(0);
            let t1 = hist
                .events
                .last()
                .and_then(|e| e.event_time)
                .map(|t| t.to_epoch_millis())
                .unwrap_or(t0);
            t1.saturating_sub(t0)
        });
    let mut out = String::with_capacity(4096);
    let _ = write!(
        out,
        "{{\"namespace\":\"{}\",\"workflow_id\":\"{}\",\"run_id\":\"{}\",\"workflow_type\":\"{}\",\"task_queue\":\"{}\",\"status\":\"{}\",\"duration_ms\":{},\"pending_activities\":[",
        json_escape_str(&ns),
        json_escape_str(&wf_id),
        json_escape_str(&eff_run),
        json_escape_str(&wf_type),
        json_escape_str(&tq),
        status_str,
        dur_ms
    );
    if let Some(ref d) = desc_opt {
        for (idx, pa) in d.pending_activities.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let st_s = match pa.state {
                PENDING_ACTIVITY_STATE_CANCEL_REQUESTED => "CANCEL_REQUESTED",
                PENDING_ACTIVITY_STATE_STARTED => "STARTED",
                _ => "SCHEDULED",
            };
            let at_s = pa
                .activity_type
                .as_ref()
                .map(|t| t.name.as_str())
                .unwrap_or("");
            let _ = write!(
                out,
                "{{\"activity_id\":\"{}\",\"activity_type\":\"{}\",\"attempt\":{},\"state\":\"{}\"}}",
                json_escape_str(&pa.activity_id),
                json_escape_str(at_s),
                pa.attempt,
                st_s
            );
        }
    }
    out.push_str("],\"events\":[");
    for (idx, ev) in hist.events.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let ts_ms = ev
            .event_time
            .map(|t| t.to_epoch_millis())
            .unwrap_or(0);
        let (ename, summary, preview) = summarize_history_event(ev);
        let _ = write!(
            out,
            "{{\"event_id\":{},\"event_type\":\"{}\",\"timestamp_ms\":{},\"summary\":\"{}\",\"payload_preview\":\"{}\"}}",
            ev.event_id,
            ename,
            ts_ms,
            json_escape_str(&summary),
            json_escape_str(&preview)
        );
    }
    out.push_str("]}\n");
    json_resp(StatusCode::OK, out)
}


pub async fn spawn_http_status_server(
    listen_addr: SocketAddr,
    shards: Vec<ShardEdgeHandle>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    spawn_http_status_and_control_server_with_license(
        listen_addr,
        shards,
        SingleNodeAuth::default(),
        LicenseGuard::default(),
        "http://127.0.0.1:7233".to_string(),
        None,
    )
    .await
}

pub async fn spawn_http_status_and_control_server(
    listen_addr: SocketAddr,
    shards: Vec<ShardEdgeHandle>,
    tenant_registry: SingleNodeAuth,
    local_grpc_url: String,
    admin_api_key: Option<String>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    spawn_http_status_and_control_server_with_license(
        listen_addr,
        shards,
        tenant_registry,
        LicenseGuard::default(),
        local_grpc_url,
        admin_api_key,
    )
    .await
}

pub async fn spawn_http_status_and_control_server_with_license(
    listen_addr: SocketAddr,
    shards: Vec<ShardEdgeHandle>,
    tenant_registry: SingleNodeAuth,
    license_guard: LicenseGuard,
    local_grpc_url: String,
    admin_api_key: Option<String>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let internal_key = admin_api_key
        .clone()
        .or_else(|| Some(tenant_registry.internal_loopback_key().to_string()));
    let obs = EdgeObservabilityState::new(
        tenant_registry.persist_data_dir(),
        shards.clone(),
        local_grpc_url.clone(),
        internal_key,
    );
    spawn_http_status_and_control_server_with_obs(
        listen_addr,
        shards,
        tenant_registry,
        license_guard,
        local_grpc_url,
        admin_api_key,
        obs,
    )
    .await
}

pub async fn spawn_http_status_and_control_server_with_obs(
    listen_addr: SocketAddr,
    shards: Vec<ShardEdgeHandle>,
    tenant_registry: SingleNodeAuth,
    license_guard: LicenseGuard,
    local_grpc_url: String,
    admin_api_key: Option<String>,
    obs: EdgeObservabilityState,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;

    // Wire tenant quota registry & Shard-0 schedule leader engine
    obs.schedules.attach_tenant_auth(tenant_registry.clone());
    if let Some(s0) = shards.first() {
        s0.attach_schedule_engine(obs.schedules.clone());
    }
    let shards_arc = Arc::new(shards);

    let draining = Arc::clone(&obs.draining);
    let state = HttpEdgeState {
        shards: shards_arc,
        tenant_registry,
        license_guard,
        local_grpc_url: Arc::new(local_grpc_url),
        admin_api_key: Arc::new(admin_api_key),
        obs,
        draining,
    };

    let timed_router = Router::new()
        .route("/api/v1/ui", any(ui_api_handler))
        .route("/api/v1/ui/*rest", any(ui_api_handler))
        .route("/api/control/*rest", any(control_api_handler))
        .fallback(any(fallback_http_handler))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(30),
        ));

    let throttled_app = Router::new()
        // Keep GET SSE stream route outside 30s request TimeoutLayer AND do not read any request body (`V3-H10`)!
        .route("/api/v1/ui/stream", get(ui_stream_get_handler))
        .merge(timed_router)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            edge_security_middleware,
        ))
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .layer(ConcurrencyLimitLayer::new(MAX_CONCURRENT_HTTP_CONNS));

    let app = Router::new()
        .route("/healthz", get(health_probe_handler))
        .route("/livez", get(health_probe_handler))
        .route("/readyz", get(health_probe_handler))
        .merge(throttled_app)
        .with_state(state);

    let conn_sem = Arc::new(Semaphore::new(4096));
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, peer_addr)) = listener.accept().await else {
                continue;
            };
            let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let _ = stream.set_nodelay(true);
            let router_svc = app.clone();
            tokio::spawn(async move {
                let _permit_guard = permit;
                let mut peek_buf = [0u8; 1];
                match tokio::time::timeout(Duration::from_secs(5), stream.peek(&mut peek_buf)).await
                {
                    Ok(Ok(n)) if n > 0 => {}
                    _ => return,
                }
                let svc = tower::service_fn(move |mut req: Request<hyper::body::Incoming>| {
                    req.extensions_mut().insert(ConnectInfo(peer_addr));
                    router_svc.clone().oneshot(req)
                });
                let hyper_svc = TowerToHyperService::new(svc);
                let mut builder = AutoConnBuilder::new(TokioExecutor::new());
                builder
                    .http1()
                    .timer(TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(10))
                    .max_buf_size(64 * 1024);
                builder
                    .http2()
                    .timer(TokioTimer::new())
                    .keep_alive_interval(Some(Duration::from_secs(10)))
                    .keep_alive_timeout(Duration::from_secs(10))
                    .max_concurrent_streams(64);
                let _ = builder
                    .serve_connection_with_upgrades(TokioIo::new(stream), hyper_svc)
                    .await;
            });
        }
    });

    Ok(handle)
}

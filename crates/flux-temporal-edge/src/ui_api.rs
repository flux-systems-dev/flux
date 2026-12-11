//! Complete `/api/v1/ui/*` REST + SSE Router, Waterfall & `WhyWaiting` Analyzer,
//! and Canonical Temporal ProtoJSON `History` Serializer (`replay.json`).
#![allow(deprecated, clippy::result_large_err, clippy::type_complexity)]

use crate::grpc_server::{
    current_cluster_forward_secret, format_run_id, FluxTemporalClient, PollerRegistryMap,
    ShardEdgeHandle, FLUX_PREVIEW_PAGE_TOKEN,
};
use crate::schedules::{CreateScheduleInput, ScheduleEngine, ScheduleItem};
use crate::temporal_proto::*;
use crate::single_node_auth::{
    extract_cookie_value, is_local_or_container_bridge_peer, ActiveUiCredential, AuthScope,
    SingleNodeAuth, UI_SESSION_COOKIE_NAME,
};
use crate::visibility::{
    decode_memo_to_map, decode_payload_to_json_value, decode_search_attributes_to_map,
    strip_branch_tag, vis_now_ms, ExecutionListItem, VisibilityEngine, VisibilityQuery,
};
use axum::body::Body;
use axum::http::{header, HeaderMap as AxumHeaderMap, HeaderValue, Method, StatusCode};
use axum::response::sse::{Event as SseEvent, Sse};
use axum::response::{IntoResponse, Response};
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine as _;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::convert::Infallible;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

pub const UI_CAS_MARKER_STR_PREFIX: &str = "__FLUX_CAS_TICKET__:";

// ============================================================================
// Shared Edge Observability State (`gRPC <-> HTTP UI/Console`)
// ============================================================================

#[derive(Clone)]
pub struct EdgeObservabilityState {
    pub data_dir: Option<PathBuf>,
    pub poller_registry: Arc<std::sync::Mutex<PollerRegistryMap>>,
    pub worker_heartbeats: crate::worker_registry::WorkerHeartbeatRegistry,
    pub sticky_tq_map: Arc<std::sync::Mutex<HashMap<(String, String), String>>>,
    pub registered_namespaces: Arc<std::sync::Mutex<HashSet<String>>>,
    pub namespaces_persist_path: Option<PathBuf>,
    pub visibility: VisibilityEngine,
    pub schedules: ScheduleEngine,
    pub telemetry: crate::telemetry::EdgeTelemetry,
    pub draining: Arc<std::sync::atomic::AtomicBool>,
}

pub(crate) fn persist_namespaces_to_path(path: &std::path::Path, set: &HashSet<String>) {
    let mut sorted: Vec<&str> = set.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    if let Ok(json_bytes) = serde_json::to_vec_pretty(&sorted) {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, &json_bytes).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }
}

impl EdgeObservabilityState {
    pub fn register_and_persist_namespace(&self, namespace: &str) {
        let norm = if namespace.trim().is_empty() {
            "default".to_string()
        } else {
            namespace.trim().to_string()
        };
        if let Ok(mut g) = self.registered_namespaces.lock() {
            let inserted = g.insert(norm);
            if inserted {
                if let Some(ref p) = self.namespaces_persist_path {
                    persist_namespaces_to_path(p, &g);
                }
            }
        }
    }

    pub fn new(
        data_dir: Option<PathBuf>,
        shards: Vec<ShardEdgeHandle>,
        local_grpc_url: String,
        internal_auth_key: Option<String>,
    ) -> Self {
        Self::new_with_replica(data_dir, shards, local_grpc_url, internal_auth_key, 0)
    }

    pub fn new_with_replica(
        data_dir: Option<PathBuf>,
        shards: Vec<ShardEdgeHandle>,
        local_grpc_url: String,
        internal_auth_key: Option<String>,
        replica_id: u8,
    ) -> Self {
        let namespaces_persist_path = data_dir.as_ref().map(|d| d.join("namespaces.json"));
        let telemetry = crate::telemetry::EdgeTelemetry::open(data_dir.clone(), replica_id);
        let visibility = VisibilityEngine::open(data_dir.clone());
        for s in &shards {
            s.attach_visibility(visibility.clone());
        }
        let schedules = ScheduleEngine::open(
            data_dir.clone(),
            shards.clone(),
            local_grpc_url,
            internal_auth_key,
            visibility.clone(),
        );
        let mut init_ns = HashSet::new();
        init_ns.insert("default".to_string());
        if let Some(ref ns_path) = namespaces_persist_path {
            if let Ok(raw) = std::fs::read_to_string(ns_path) {
                if let Ok(saved) = serde_json::from_str::<Vec<String>>(&raw) {
                    for ns in saved {
                        let t = ns.trim();
                        if !t.is_empty() {
                            init_ns.insert(t.to_string());
                        }
                    }
                }
            }
        }
        let registered_namespaces = Arc::new(std::sync::Mutex::new(init_ns));

        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let bg_shards = shards;
            let bg_vis = visibility.clone();
            let bg_ns = Arc::clone(&registered_namespaces);
            let bg_ns_path = namespaces_persist_path.clone();
            rt.spawn(async move {
                // Run full `ReconcileShard` once on startup (and on leader/failover transitions),
                // and run a watermark-gated 300s (5-minute) background safety sweep since
                // `flush_dirty_visibility_keys` already pushes real-time incremental upserts.
                let mut last_watermarks: HashMap<u32, (u64, u64, u64, u64, usize)> = HashMap::new();
                let mut last_leader_state: HashMap<u32, bool> = HashMap::new();
                let mut last_reconcile_at: HashMap<u32, std::time::Instant> = HashMap::new();
                const SAFETY_RECONCILE_INTERVAL: Duration = Duration::from_secs(300);
                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    let now_inst = std::time::Instant::now();
                    for (idx, s) in bg_shards.iter().enumerate() {
                        let sid_hint = idx as u32;
                        let is_initial = !last_reconcile_at.contains_key(&sid_hint);
                        let now_leader = s.is_leader();
                        let role_changed = last_leader_state
                            .get(&sid_hint)
                            .is_some_and(|&prev| prev != now_leader);
                        let safety_due = last_reconcile_at
                            .get(&sid_hint)
                            .is_some_and(|t| now_inst.duration_since(*t) >= SAFETY_RECONCILE_INTERVAL);
                        if !is_initial && !role_changed && !safety_due {
                            continue;
                        }
                        let Ok((sid, wm)) = s.visibility_watermark().await else {
                            continue;
                        };
                        last_leader_state.insert(sid_hint, now_leader);
                        if !is_initial && !role_changed && last_watermarks.get(&sid) == Some(&wm) {
                            last_reconcile_at.insert(sid_hint, now_inst);
                            continue;
                        }
                        if let Ok((sid, items)) = s.snapshot_shard_visibility().await {
                            if is_initial && !items.is_empty() {
                                if let Ok(mut g) = bg_ns.lock() {
                                    let mut added = false;
                                    for it in &items {
                                        if !it.namespace.is_empty()
                                            && g.insert(it.namespace.clone())
                                        {
                                            added = true;
                                        }
                                    }
                                    if added {
                                        if let Some(ref p) = bg_ns_path {
                                            persist_namespaces_to_path(p, &g);
                                        }
                                    }
                                }
                            }
                            bg_vis.record_reconcile_shard(sid, items);
                            last_watermarks.insert(sid, wm);
                            last_reconcile_at.insert(sid_hint, now_inst);
                        }
                    }
                }
            });
        }

        Self {
            data_dir,
            poller_registry: Arc::new(std::sync::Mutex::new(HashMap::new())),
            worker_heartbeats: crate::worker_registry::WorkerHeartbeatRegistry::new(),
            sticky_tq_map: Arc::new(std::sync::Mutex::new(HashMap::new())),
            registered_namespaces,
            namespaces_persist_path,
            visibility,
            schedules,
            telemetry,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub fn in_memory_for_shards(
        shards: Vec<ShardEdgeHandle>,
        local_grpc_url: String,
        internal_auth_key: Option<String>,
    ) -> Self {
        Self::new(None, shards, local_grpc_url, internal_auth_key)
    }
}

// ============================================================================
// Exact Verbatim DTOs Matching `ui/src/types/api.ts` & `ui/src/types/ui.ts`
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EncodedPayloadItem {
    pub metadata: BTreeMap<String, String>,
    pub data_base64: String,
    pub byte_len: usize,
    pub preview: String,
    pub is_cas_ticket: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cas_blake3: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FailureInfo {
    pub message: String,
    pub failure_type: String,
    pub stack_trace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause_message: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WhyWaitingBanner {
    pub kind: String,
    pub severity: String,
    pub headline: String,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_task_queue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connected_pollers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_wake_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingActivityItem {
    pub activity_id: String,
    pub activity_type: String,
    pub task_queue: String,
    pub state: String,
    pub attempt: u32,
    pub max_attempts: u32,
    pub scheduled_time_ms: u64,
    pub last_started_time_ms: Option<u64>,
    pub next_retry_time_ms: Option<u64>,
    pub heartbeat_preview: String,
    pub last_failure: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActiveTimerItem {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub workflow_type: String,
    pub timer_id: String,
    pub residency: String,
    pub shard_id: u32,
    pub fire_at_ms: u64,
    pub remaining_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActiveChildItem {
    pub child_workflow_id: String,
    pub child_run_id: String,
    pub workflow_type: String,
    pub namespace: String,
    pub initiated_event_id: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WaterfallSpan {
    pub span_id: String,
    pub kind: String,
    pub label: String,
    pub sublabel: String,
    pub status: String,
    pub start_time_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_time_ms: Option<u64>,
    pub end_time_ms: Option<u64>,
    pub duration_ms: u64,
    pub attempt: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    pub first_event_id: i64,
    pub last_event_id: i64,
    pub input_preview: String,
    pub output_preview: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack_trace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub heartbeat_preview: Option<String>,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cas_blake3: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_workflow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_run_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RawHistoryEventItem {
    pub event_id: i64,
    pub event_type: String,
    pub event_type_code: i32,
    pub timestamp_ms: u64,
    pub summary: String,
    pub payload_preview: String,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cas_blake3: Option<String>,
    pub payloads: Vec<EncodedPayloadItem>,
    pub attributes: Map<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionDetailInfo {
    #[serde(flatten)]
    pub summary: ExecutionListItem,
    pub first_execution_run_id: String,
    pub continued_execution_run_id: String,
    pub next_execution_run_id: Option<String>,
    pub workflow_execution_timeout_ms: Option<u64>,
    pub workflow_run_timeout_ms: Option<u64>,
    pub workflow_task_timeout_ms: Option<u64>,
    pub input_preview: String,
    pub input_payloads: Vec<EncodedPayloadItem>,
    pub result_preview: String,
    pub result_payloads: Vec<EncodedPayloadItem>,
    pub failure: Option<FailureInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CasStatsInfo {
    pub unique_cas_blobs: usize,
    pub total_cas_bytes: u64,
    pub inline_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionDetailResponse {
    pub ok: bool,
    pub execution: ExecutionDetailInfo,
    pub why_waiting: WhyWaitingBanner,
    pub pending_activities: Vec<PendingActivityItem>,
    pub active_timers: Vec<ActiveTimerItem>,
    pub active_children: Vec<ActiveChildItem>,
    pub timeline: Vec<WaterfallSpan>,
    pub events: Vec<RawHistoryEventItem>,
    pub cas_stats: CasStatsInfo,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DagStepItem {
    pub step_seq: u32,
    pub kind: String,
    pub label: String,
    pub status: String,
    pub timestamp_ms: u64,
    pub duration_ms: u64,
    pub payload_preview: String,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cas_blake3: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DagBranchNode {
    pub branch_id: u32,
    #[serde(default)]
    pub parent_branch_id: u32,
    pub workflow_id: String,
    pub run_id: String,
    pub label: String,
    pub status: String,
    pub residency: String,
    pub is_winner: bool,
    pub is_pruned: bool,
    pub fork_step: u32,
    pub step_count: u32,
    #[serde(default)]
    pub billable_steps: u32,
    pub diverged_steps_count: usize,
    pub start_time_ms: u64,
    pub close_time_ms: Option<u64>,
    pub duration_ms: u64,
    pub output_preview: String,
    pub error_preview: String,
    pub steps: Vec<DagStepItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CasDedupStats {
    pub unique_blobs: usize,
    pub physical_bytes: u64,
    pub logical_referenced_bytes: u64,
    pub zero_copy_saved_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ForkDagResponse {
    pub ok: bool,
    pub namespace: String,
    pub root_workflow_id: String,
    pub root_run_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub has_forks: bool,
    pub fork_point_step: u32,
    pub total_branches: u32,
    pub winner_branch_id: Option<u32>,
    pub pruned_count: usize,
    pub running_count: usize,
    pub cas_dedup: CasDedupStats,
    pub trunk_steps: Vec<DagStepItem>,
    pub branches: Vec<DagBranchNode>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ShardQueueStats {
    pub namespace: String,
    pub task_queue: String,
    pub running_workflows: usize,
    pub queued_workflow_tasks: usize,
    pub queued_activity_tasks: usize,
    pub in_flight_activities: usize,
    #[serde(default)]
    pub oldest_queued_wf_age_ms: u64,
    #[serde(default)]
    pub oldest_queued_act_age_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskQueuePollerItem {
    pub identity: String,
    pub last_access_ms: u64,
    pub age_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskQueueSummaryItem {
    pub namespace: String,
    pub task_queue: String,
    pub is_sticky: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub normal_queue_name: Option<String>,
    pub workflow_pollers: Vec<TaskQueuePollerItem>,
    pub activity_pollers: Vec<TaskQueuePollerItem>,
    pub running_workflows: usize,
    pub queued_workflow_tasks: usize,
    pub queued_activity_tasks: usize,
    pub in_flight_activities: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct TaskQueuesResponse {
    pub ok: bool,
    pub queues: Vec<TaskQueueSummaryItem>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SchedulesResponse {
    pub ok: bool,
    pub schedules: Vec<ScheduleItem>,
    pub active_timers: Vec<ActiveTimerItem>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ShardClusterItem {
    pub shard_id: u32,
    pub replica_id: u8,
    pub role: String,
    pub is_leader: bool,
    pub leader_addr: String,
    pub consensus_term: u64,
    pub wal_segment_epoch: u64,
    pub wal_base_lsn: u64,
    pub wal_next_lsn: u64,
    pub quorum_committed_lsn: u64,
    pub hot_executions: u32,
    pub hot_executions_capacity: u32,
    pub cold_sleeping_executions: usize,
    pub terminal_lru_executions: u32,
    pub archived_evictions_total: u64,
    pub dag_live_chunks: u32,
    pub dag_chunks_capacity: u32,
    pub dag_live_steps: u32,
    pub dag_steps_capacity: u32,
    pub cas_unique_blobs: usize,
    pub cas_dedup_hits: u64,
    pub cas_bytes_written: u64,
    pub cas_wraps_total: u64,
    pub meta_roots: usize,
    pub meta_journal_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ClusterStatusResponse {
    pub ok: bool,
    pub version: String,
    pub shards_count: usize,
    pub leaders_count: usize,
    pub visibility_indexed_runs: usize,
    pub visibility_pending_events: usize,
    pub shards: Vec<ShardClusterItem>,
}

/// Internal serializable snapshot returned by `ShardRpcCommand::InspectExecutionDeep`
/// (and forwarded seamlessly over `InternalUiShardInspect` when routed via a Follower).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShardDeepExecutionSnap {
    pub summary: ExecutionListItem,
    pub first_execution_run_id: String,
    pub continued_execution_run_id: String,
    pub next_execution_run_id: Option<String>,
    pub workflow_execution_timeout_ms: Option<u64>,
    pub workflow_run_timeout_ms: Option<u64>,
    pub workflow_task_timeout_ms: Option<u64>,
    pub workflow_task_leased: bool,
    pub in_wf_ready_queue: bool,
    pub pending_activities: Vec<PendingActivityItem>,
    pub active_timers: Vec<ActiveTimerItem>,
    pub active_children: Vec<ActiveChildItem>,
    pub unique_cas_blobs: usize,
    pub total_cas_bytes: u64,
    pub inline_bytes: u64,
    pub history_prost_bytes: Vec<u8>,
    #[serde(default)]
    pub activity_last_failures: BTreeMap<String, String>,
}

/// Internal cluster-forwarded RPC envelope for Follower -> Leader UI inspections.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum InternalUiInspectRequest {
    ExecutionDeep {
        namespace: String,
        workflow_id: String,
        run_id: String,
    },
    ForkDag {
        namespace: String,
        workflow_id: String,
        #[serde(default)]
        run_id: String,
    },
    EventPayload {
        namespace: String,
        workflow_id: String,
        run_id: String,
        event_id: i64,
    },
    TimersAndQueues {
        namespace_filter: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum InternalUiInspectResponse {
    ExecutionDeep {
        snap: Box<ShardDeepExecutionSnap>,
    },
    ForkDag {
        dag: Box<ForkDagResponse>,
    },
    EventPayload {
        payloads_prost_bytes: Vec<u8>,
    },
    TimersAndQueues {
        timers: Vec<ActiveTimerItem>,
        queues: Vec<ShardQueueStats>,
    },
}

// ============================================================================
// Payload Preview, Codec Server Encoding/Decoding & Failure Helpers
// ============================================================================

#[inline]
pub fn proto_ts_to_ms(ts: Option<ProtoTimestamp>) -> u64 {
    ts.map(|t| {
        (t.seconds.max(0) as u64)
            .saturating_mul(1000)
            .saturating_add((t.nanos.max(0) as u64) / 1_000_000)
    })
    .unwrap_or(0)
}

pub fn detect_payload_mime_and_kind(p: &Payload) -> (&'static str, &'static str, &'static str) {
    let data = p.data.as_slice();
    if data.starts_with(b"%PDF-") {
        return ("application/pdf", "binary/pdf", "pdf");
    }
    if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        return ("image/png", "image/png", "png");
    }
    if data.starts_with(b"\xff\xd8\xff") {
        return ("image/jpeg", "image/jpeg", "jpg");
    }
    if p.metadata
        .get("encoding")
        .is_some_and(|e| e.as_slice() == b"json/plain")
        || serde_json::from_slice::<Value>(data).is_ok()
    {
        return ("application/json; charset=utf-8", "json/plain", "json");
    }
    if std::str::from_utf8(data).is_ok() {
        return ("text/plain; charset=utf-8", "text/plain", "txt");
    }
    ("application/octet-stream", "binary/octet-stream", "bin")
}

/// Strictly validates an internal CAS preview marker (`claude 1.1` / `codex 70`).
/// - Requires the server-only `x-flux-cas-preview == "1"` metadata tag so user-supplied payloads
///   containing literal `"__FLUX_CAS_TICKET__:"` text can NEVER spoof CAS tickets!
/// - Validates exact 64-char ASCII hex digest and uses char-safe truncation (never byte-index slicing).
fn parse_verified_cas_preview_marker(p: &Payload) -> Option<(usize, String, String)> {
    if !p
        .metadata
        .get("x-flux-cas-preview")
        .is_some_and(|v| v.as_slice() == b"1")
    {
        return None;
    }
    let s = std::str::from_utf8(&p.data).ok()?;
    let rest = s.strip_prefix(UI_CAS_MARKER_STR_PREFIX)?;
    let mut parts = rest.splitn(3, ':');
    let byte_len = parts.next()?.parse::<usize>().ok()?;
    let hex_part = parts.next()?;
    if hex_part.len() != 64 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let short_hex: String = hex_part.chars().take(16).collect();
    Some((byte_len, hex_part.to_string(), short_hex))
}

pub fn preview_single_payload_bytes(p: &Payload, max_chars: usize) -> String {
    let len = p.data.len();
    if len == 0 {
        return String::new();
    }
    if let Some((b_len, _, short_hex)) = parse_verified_cas_preview_marker(p) {
        return format!("[CAS Blob · {b_len} bytes · blake3:{short_hex}]");
    }
    if p.data.starts_with(b"%PDF-") {
        return format!("[Binary PDF Document · {len} bytes]");
    }
    if p.data.starts_with(b"\x89PNG\r\n\x1a\n") {
        return format!("[Binary PNG Image · {len} bytes]");
    }
    if p.data.starts_with(b"\xff\xd8\xff") {
        return format!("[Binary JPEG Image · {len} bytes]");
    }
    if p.metadata
        .get("encoding")
        .is_some_and(|enc| enc.as_slice() == b"binary/plain")
    {
        return format!("[Binary Payload · {len} bytes]");
    }
    let probe = &p.data[..len.min(max_chars.saturating_mul(4).max(2048))];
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
    let preview: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() || probe.len() < len {
        format!("{preview} … ({len} bytes)")
    } else {
        preview
    }
}

pub fn payload_to_encoded_item(p: &Payload, force_resolved: bool) -> EncodedPayloadItem {
    if !force_resolved {
        if let Some((byte_len, hex_str, short_hex)) = parse_verified_cas_preview_marker(p) {
            let mut metadata = BTreeMap::new();
            metadata.insert(
                "encoding".to_string(),
                BASE64_STD.encode(b"binary/cas-ticket"),
            );
            return EncodedPayloadItem {
                metadata,
                data_base64: String::new(),
                byte_len,
                preview: format!("[CAS Blob · {byte_len} bytes · blake3:{short_hex}]"),
                is_cas_ticket: true,
                cas_blake3: Some(hex_str),
            };
        }
        if p.data.len() > 65_536 {
            let byte_len = p.data.len();
            let hex_str = blake3::hash(&p.data).to_hex().to_string();
            let short_hex: String = hex_str.chars().take(12).collect();
            let mut metadata = BTreeMap::new();
            for (k, v) in &p.metadata {
                if k == "x-flux-cas-preview" {
                    continue;
                }
                metadata.insert(k.clone(), BASE64_STD.encode(v));
            }
            return EncodedPayloadItem {
                metadata,
                data_base64: String::new(),
                byte_len,
                preview: format!("[CAS Blob · {byte_len} bytes · blake3:{short_hex}]"),
                is_cas_ticket: true,
                cas_blake3: Some(hex_str),
            };
        }
    }
    let mut metadata = BTreeMap::new();
    for (k, v) in &p.metadata {
        if k == "x-flux-cas-preview" {
            continue;
        }
        metadata.insert(k.clone(), BASE64_STD.encode(v));
    }
    let cas_blake3 = if force_resolved && p.data.len() > 256 {
        Some(blake3::hash(&p.data).to_hex().to_string())
    } else {
        None
    };
    EncodedPayloadItem {
        metadata,
        data_base64: BASE64_STD.encode(&p.data),
        byte_len: p.data.len(),
        preview: preview_single_payload_bytes(p, 512),
        is_cas_ticket: false,
        cas_blake3,
    }
}

pub fn payloads_to_encoded_vec(
    opt: Option<&Payloads>,
    force_resolved: bool,
) -> (Vec<EncodedPayloadItem>, String, usize, Option<String>) {
    let Some(pl) = opt else {
        return (Vec::new(), String::new(), 0, None);
    };
    let mut items = Vec::with_capacity(pl.payloads.len());
    let mut total_bytes = 0usize;
    let mut first_blake3: Option<String> = None;
    let mut previews: Vec<String> = Vec::new();
    for p in &pl.payloads {
        let enc = payload_to_encoded_item(p, force_resolved);
        total_bytes = total_bytes.saturating_add(enc.byte_len);
        if first_blake3.is_none() && enc.cas_blake3.is_some() {
            first_blake3 = enc.cas_blake3.clone();
        }
        if !enc.preview.is_empty() && previews.len() < 3 {
            previews.push(enc.preview.clone());
        }
        items.push(enc);
    }
    let joined_preview = previews.join(", ");
    (items, joined_preview, total_bytes, first_blake3)
}

pub fn decode_action_input_payloads(
    body: &Value,
    field_name: &str,
) -> Result<Option<Payloads>, String> {
    if let Some(enc_arr) = body.get("encoded_payloads").and_then(|v| v.as_array()) {
        if !enc_arr.is_empty() {
            let mut payloads = Vec::with_capacity(enc_arr.len());
            for item in enc_arr {
                let mut metadata = HashMap::new();
                if let Some(m_obj) = item.get("metadata").and_then(|v| v.as_object()) {
                    for (k, v_val) in m_obj {
                        if k == "x-flux-cas-preview" {
                            continue;
                        }
                        if let Some(v_str) = v_val.as_str() {
                            let bytes = BASE64_STD
                                .decode(v_str)
                                .unwrap_or_else(|_| v_str.as_bytes().to_vec());
                            metadata.insert(k.clone(), bytes);
                        }
                    }
                }
                let data_b64 = item
                    .get("data_base64")
                    .or_else(|| item.get("data"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let data = if data_b64.is_empty() {
                    Vec::new()
                } else {
                    BASE64_STD
                        .decode(data_b64)
                        .map_err(|e| format!("invalid base64 in encoded_payloads: {e}"))?
                };
                payloads.push(Payload {
                    metadata,
                    data,
                    ..Default::default()
                });
            }
            return Ok(Some(Payloads { payloads }));
        }
    }

    let use_args_array = body
        .get("use_args_array")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let raw_val_opt = body.get(field_name).or_else(|| body.get("input"));
    let Some(raw_val) = raw_val_opt else {
        return Ok(None);
    };
    if raw_val.is_null() {
        return Ok(None);
    }

    let parsed_json: Value = match raw_val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            serde_json::from_str::<Value>(trimmed).map_err(|e| format!("invalid JSON input: {e}"))?
        }
        other => other.clone(),
    };

    if use_args_array {
        if let Value::Array(elems) = parsed_json {
            if elems.is_empty() {
                return Ok(None);
            }
            let mut payloads = Vec::with_capacity(elems.len());
            for el in elems {
                let bytes = serde_json::to_vec(&el).map_err(|e| e.to_string())?;
                let mut metadata = HashMap::new();
                metadata.insert("encoding".to_string(), b"json/plain".to_vec());
                payloads.push(Payload {
                    metadata,
                    data: bytes,
                    ..Default::default()
                });
            }
            return Ok(Some(Payloads { payloads }));
        }
    }

    let bytes = serde_json::to_vec(&parsed_json).map_err(|e| e.to_string())?;
    Ok(Some(Payloads::from_single_bytes(bytes)))
}

pub fn encode_json_map_to_memo(val: Option<&Value>) -> Option<Memo> {
    let obj = val?.as_object()?;
    if obj.is_empty() {
        return None;
    }
    let mut fields = HashMap::new();
    for (k, v) in obj {
        if let Ok(bytes) = serde_json::to_vec(v) {
            let mut metadata = HashMap::new();
            metadata.insert("encoding".to_string(), b"json/plain".to_vec());
            fields.insert(
                k.clone(),
                Payload {
                    metadata,
                    data: bytes,
                    ..Default::default()
                },
            );
        }
    }
    (!fields.is_empty()).then_some(Memo { fields })
}

pub fn encode_json_map_to_search_attributes(val: Option<&Value>) -> Option<SearchAttributes> {
    let obj = val?.as_object()?;
    if obj.is_empty() {
        return None;
    }
    let mut indexed_fields = HashMap::new();
    for (k, v) in obj {
        if let Ok(bytes) = serde_json::to_vec(v) {
            let mut metadata = HashMap::new();
            metadata.insert("encoding".to_string(), b"json/plain".to_vec());
            indexed_fields.insert(
                k.clone(),
                Payload {
                    metadata,
                    data: bytes,
                    ..Default::default()
                },
            );
        }
    }
    (!indexed_fields.is_empty()).then_some(SearchAttributes { indexed_fields })
}

pub fn failure_to_info(f: &Failure, retry_state_code: Option<i32>) -> FailureInfo {
    let failure_type = match f.failure_info.as_ref() {
        Some(failure::FailureInfo::ApplicationFailureInfo(app)) => {
            if app.r#type.is_empty() {
                "ApplicationFailure".to_string()
            } else {
                app.r#type.clone()
            }
        }
        Some(failure::FailureInfo::TimeoutFailureInfo(_)) => "TimeoutFailure".to_string(),
        Some(failure::FailureInfo::CanceledFailureInfo(_)) => "CanceledFailure".to_string(),
        Some(failure::FailureInfo::TerminatedFailureInfo(_)) => "TerminatedFailure".to_string(),
        Some(failure::FailureInfo::ServerFailureInfo(_)) => "ServerFailure".to_string(),
        Some(failure::FailureInfo::ResetWorkflowFailureInfo(_)) => {
            "ResetWorkflowFailure".to_string()
        }
        Some(failure::FailureInfo::ActivityFailureInfo(_)) => "ActivityFailure".to_string(),
        Some(failure::FailureInfo::ChildWorkflowExecutionFailureInfo(_)) => {
            "ChildWorkflowExecutionFailure".to_string()
        }
        Some(failure::FailureInfo::NexusOperationExecutionFailureInfo(_)) => {
            "NexusOperationFailure".to_string()
        }
        Some(failure::FailureInfo::NexusHandlerFailureInfo(_)) => "NexusHandlerFailure".to_string(),
        None => "Failure".to_string(),
    };

    let stack_trace = if !f.stack_trace.is_empty() {
        f.stack_trace.clone()
    } else {
        f.cause
            .as_ref()
            .map(|c| c.stack_trace.clone())
            .unwrap_or_default()
    };

    let cause_message = f
        .cause
        .as_ref()
        .map(|c| c.message.clone())
        .filter(|s| !s.is_empty());

    let retry_state = retry_state_code
        .filter(|&c| c > 0)
        .map(retry_state_enum_name)
        .map(str::to_string);

    FailureInfo {
        message: if !f.message.is_empty() {
            f.message.clone()
        } else {
            cause_message
                .clone()
                .unwrap_or_else(|| failure_type.clone())
        },
        failure_type,
        stack_trace,
        retry_state,
        cause_message,
    }
}

// ============================================================================
// Restate-Style `WhyWaitingBanner` + `WaterfallSpan` + Raw Event Builder
// ============================================================================

fn count_recent_pollers(
    poller_registry: &std::sync::Mutex<PollerRegistryMap>,
    namespace: &str,
    task_queue: &str,
    tq_type: i32,
    now_ms: u64,
) -> usize {
    let cutoff = now_ms.saturating_sub(60_000);
    let Ok(guard) = poller_registry.lock() else {
        return 0;
    };
    guard
        .get(&(namespace.to_string(), task_queue.to_string(), tq_type))
        .map(|m| m.values().filter(|&&ts| ts >= cutoff).count())
        .unwrap_or(0)
}

pub fn compute_why_waiting_banner(
    snap: &ShardDeepExecutionSnap,
    poller_registry: &std::sync::Mutex<PollerRegistryMap>,
    now_ms: u64,
) -> WhyWaitingBanner {
    let st = snap.summary.status.as_str();
    let ns = snap.summary.namespace.as_str();
    let wf_tq = snap.summary.task_queue.as_str();

    if !matches!(st, "Running" | "ColdSleeping") {
        let (severity, headline) = match st {
            "Completed" => (
                "ok",
                format!("Workflow completed in {} ms", snap.summary.duration_ms),
            ),
            "ContinuedAsNew" => ("info", "Continued as new execution".to_string()),
            "Canceled" => ("warn", "Workflow execution canceled".to_string()),
            "Pruned" => (
                "info",
                "Speculative branch pruned cleanly (0 downstream compute wasted)".to_string(),
            ),
            _ => ("error", format!("Workflow terminated with status {st}")),
        };
        return WhyWaitingBanner {
            kind: "terminal".to_string(),
            severity: severity.to_string(),
            headline,
            detail: format!(
                "Final state: {st} ({} fused DAG steps)",
                snap.summary.step_count
            ),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: None,
            next_wake_at_ms: None,
            attempt: None,
            max_attempts: None,
            last_error: None,
        };
    }

    if snap.summary.residency == "Cold" || st == "ColdSleeping" {
        let next_wake = snap.active_timers.iter().map(|t| t.fire_at_ms).min();
        return WhyWaitingBanner {
            kind: "cold_sleeping".to_string(),
            severity: "info".to_string(),
            headline: "Evicted to .flux.cold NVMe tier (32 B RAM residency)".to_string(),
            detail: "Zero hot-slab occupancy while sleeping; single 4 KiB sector wake on timer or signal.".to_string(),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: None,
            next_wake_at_ms: next_wake,
            attempt: None,
            max_attempts: None,
            last_error: None,
        };
    }

    // 1. Retrying activity (`BACKOFF`) — highest diagnostic value!
    if let Some(retrying) = snap
        .pending_activities
        .iter()
        .find(|a| a.state == "BACKOFF")
    {
        return WhyWaitingBanner {
            kind: "activity_retrying".to_string(),
            severity: "warn".to_string(),
            headline: format!(
                "Activity '{}' retrying after failure (attempt {}{})",
                retrying.activity_type,
                retrying.attempt,
                if retrying.max_attempts > 0 {
                    format!("/{}", retrying.max_attempts)
                } else {
                    String::new()
                }
            ),
            detail: if retrying.last_failure.is_empty() {
                format!(
                    "Scheduled for exponential backoff retry on queue '{}'.",
                    retrying.task_queue
                )
            } else {
                format!("Last failure: {}", retrying.last_failure)
            },
            target_task_queue: Some(retrying.task_queue.clone()),
            connected_pollers: Some(count_recent_pollers(
                poller_registry,
                ns,
                &retrying.task_queue,
                2,
                now_ms,
            )),
            next_wake_at_ms: retrying.next_retry_time_ms,
            attempt: Some(retrying.attempt),
            max_attempts: (retrying.max_attempts > 0).then_some(retrying.max_attempts),
            last_error: (!retrying.last_failure.is_empty()).then(|| retrying.last_failure.clone()),
        };
    }

    // 2. Queued or running activities
    if let Some(queued_act) = snap
        .pending_activities
        .iter()
        .find(|a| a.state == "SCHEDULED")
    {
        let act_pollers = count_recent_pollers(poller_registry, ns, &queued_act.task_queue, 2, now_ms);
        if act_pollers == 0 {
            return WhyWaitingBanner {
                kind: "activity_queued_no_worker".to_string(),
                severity: "warn".to_string(),
                headline: format!(
                    "Activity '{}' queued on '{}' — 0 activity workers polling!",
                    queued_act.activity_type, queued_act.task_queue
                ),
                detail: format!(
                    "Start an activity worker listening on namespace '{ns}' / task queue '{}'.",
                    queued_act.task_queue
                ),
                target_task_queue: Some(queued_act.task_queue.clone()),
                connected_pollers: Some(0),
                next_wake_at_ms: None,
                attempt: Some(queued_act.attempt),
                max_attempts: (queued_act.max_attempts > 0).then_some(queued_act.max_attempts),
                last_error: (!queued_act.last_failure.is_empty())
                    .then(|| queued_act.last_failure.clone()),
            };
        }
        return WhyWaitingBanner {
            kind: "activity_queued".to_string(),
            severity: "info".to_string(),
            headline: format!(
                "Activity '{}' queued for dispatch ({act_pollers} worker{} online)",
                queued_act.activity_type,
                if act_pollers == 1 { "" } else { "s" }
            ),
            detail: format!("Task queue: '{}'", queued_act.task_queue),
            target_task_queue: Some(queued_act.task_queue.clone()),
            connected_pollers: Some(act_pollers),
            next_wake_at_ms: None,
            attempt: Some(queued_act.attempt),
            max_attempts: (queued_act.max_attempts > 0).then_some(queued_act.max_attempts),
            last_error: None,
        };
    }

    if let Some(running_act) = snap
        .pending_activities
        .iter()
        .find(|a| a.state == "STARTED" || a.state == "CANCEL_REQUESTED")
    {
        let act_pollers =
            count_recent_pollers(poller_registry, ns, &running_act.task_queue, 2, now_ms);
        return WhyWaitingBanner {
            kind: "activity_running".to_string(),
            severity: "info".to_string(),
            headline: format!(
                "Executing activity '{}' (attempt {})",
                running_act.activity_type, running_act.attempt
            ),
            detail: if running_act.heartbeat_preview.is_empty() {
                format!("Leased on worker queue '{}'.", running_act.task_queue)
            } else {
                format!("Latest heartbeat: {}", running_act.heartbeat_preview)
            },
            target_task_queue: Some(running_act.task_queue.clone()),
            connected_pollers: Some(act_pollers),
            next_wake_at_ms: None,
            attempt: Some(running_act.attempt),
            max_attempts: (running_act.max_attempts > 0).then_some(running_act.max_attempts),
            last_error: (!running_act.last_failure.is_empty())
                .then(|| running_act.last_failure.clone()),
        };
    }

    // 3. Workflow Task actively leased or queued
    let wf_pollers = count_recent_pollers(poller_registry, ns, wf_tq, 1, now_ms);
    if snap.workflow_task_leased {
        return WhyWaitingBanner {
            kind: "wft_running".to_string(),
            severity: "info".to_string(),
            headline: "Executing deterministic Workflow Task turn on worker".to_string(),
            detail: format!("Active workflow task lease on queue '{wf_tq}'."),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: Some(wf_pollers),
            next_wake_at_ms: None,
            attempt: Some(1),
            max_attempts: None,
            last_error: None,
        };
    }

    if snap.in_wf_ready_queue {
        if wf_pollers == 0 {
            return WhyWaitingBanner {
                kind: "wft_queued_no_worker".to_string(),
                severity: "warn".to_string(),
                headline: format!(
                    "Workflow Task queued on '{wf_tq}' — 0 workflow workers polling!"
                ),
                detail: format!(
                    "Connect a Temporal SDK worker polling namespace '{ns}' and task queue '{wf_tq}' to advance execution."
                ),
                target_task_queue: Some(wf_tq.to_string()),
                connected_pollers: Some(0),
                next_wake_at_ms: None,
                attempt: Some(1),
                max_attempts: None,
                last_error: None,
            };
        }
        return WhyWaitingBanner {
            kind: "wft_running".to_string(),
            severity: "info".to_string(),
            headline: format!(
                "Workflow Task ready on '{wf_tq}' ({wf_pollers} poller{} connected)",
                if wf_pollers == 1 { "" } else { "s" }
            ),
            detail: "Awaiting next worker poll pickup.".to_string(),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: Some(wf_pollers),
            next_wake_at_ms: None,
            attempt: Some(1),
            max_attempts: None,
            last_error: None,
        };
    }

    // 4. Durable timer sleeping
    if let Some(earliest_timer) = snap.active_timers.iter().min_by_key(|t| t.fire_at_ms) {
        return WhyWaitingBanner {
            kind: "timer_sleeping".to_string(),
            severity: "info".to_string(),
            headline: format!(
                "Sleeping on durable timer #{} ({} ms remaining)",
                earliest_timer.timer_id, earliest_timer.remaining_ms
            ),
            detail: format!(
                "Armed in O(1) hierarchical timing wheel on Shard {}.",
                earliest_timer.shard_id
            ),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: Some(wf_pollers),
            next_wake_at_ms: Some(earliest_timer.fire_at_ms),
            attempt: None,
            max_attempts: None,
            last_error: None,
        };
    }

    // 5. Waiting on Child Workflow
    if let Some(child) = snap.active_children.first() {
        return WhyWaitingBanner {
            kind: "waiting_child".to_string(),
            severity: "info".to_string(),
            headline: format!(
                "Awaiting child workflow '{}' ({})",
                child.child_workflow_id, child.workflow_type
            ),
            detail: format!("Child namespace: '{}'", child.namespace),
            target_task_queue: Some(wf_tq.to_string()),
            connected_pollers: Some(wf_pollers),
            next_wake_at_ms: None,
            attempt: None,
            max_attempts: None,
            last_error: None,
        };
    }

    // 6. Parked awaiting external Signal or Update
    WhyWaitingBanner {
        kind: "waiting_signal".to_string(),
        severity: "info".to_string(),
        headline: "Waiting for external Signal or Update".to_string(),
        detail: "Workflow turn completed with no open timers or activities; send a Signal or Update to resume.".to_string(),
        target_task_queue: Some(wf_tq.to_string()),
        connected_pollers: Some(wf_pollers),
        next_wake_at_ms: None,
        attempt: None,
        max_attempts: None,
        last_error: None,
    }
}

#[allow(clippy::too_many_lines)]
pub fn build_events_and_waterfall(
    history: &History,
    snap: &ShardDeepExecutionSnap,
    now_ms: u64,
) -> (
    Vec<RawHistoryEventItem>,
    Vec<WaterfallSpan>,
    String,
    Vec<EncodedPayloadItem>,
    String,
    Vec<EncodedPayloadItem>,
    Option<FailureInfo>,
) {
    let mut raw_events = Vec::with_capacity(history.events.len());
    let mut spans: Vec<WaterfallSpan> = Vec::new();
    let mut wf_input_preview = String::new();
    let mut wf_input_payloads = Vec::new();
    let mut wf_result_preview = String::new();
    let mut wf_result_payloads = Vec::new();
    let mut wf_failure: Option<FailureInfo> = None;

    // Index maps pairing open spans by `scheduled_event_id` / `started_event_id` / `initiated_event_id` / `accepted_event_id`
    let mut wf_root_span_idx: Option<usize> = None;
    let mut act_span_by_sched_ev: HashMap<i64, usize> = HashMap::new();
    let mut act_span_by_act_id: HashMap<String, usize> = HashMap::new();
    let mut timer_span_by_start_ev: HashMap<i64, usize> = HashMap::new();
    let mut timer_span_by_timer_id: HashMap<String, usize> = HashMap::new();
    let mut child_span_by_init_ev: HashMap<i64, usize> = HashMap::new();
    let mut update_span_by_acc_ev: HashMap<i64, usize> = HashMap::new();

    for ev in &history.events {
        let ts_ms = proto_ts_to_ms(ev.event_time).max(snap.summary.start_time_ms);
        let ev_name = event_type_enum_name(ev.event_type);
        let mut summary = String::new();
        let mut payloads_vec = Vec::new();
        let mut payload_preview = String::new();
        let mut payload_bytes = 0usize;
        let mut cas_blake3 = None;
        let mut attrs_map = Map::new();

        match ev.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) => {
                let wt = a
                    .workflow_type
                    .as_ref()
                    .map(|w| w.name.clone())
                    .unwrap_or_else(|| snap.summary.workflow_type.clone());
                let tq = a
                    .task_queue
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| snap.summary.task_queue.clone());
                summary = format!("type={wt} queue={tq}");
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.input.as_ref(), false);
                wf_input_preview = prev.clone();
                wf_input_payloads = pls.clone();
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("workflow_type".into(), json!(wt));
                attrs_map.insert("task_queue".into(), json!(tq));
                attrs_map.insert("attempt".into(), json!(a.attempt));
                if !a.first_execution_run_id.is_empty() {
                    attrs_map.insert(
                        "first_execution_run_id".into(),
                        json!(a.first_execution_run_id),
                    );
                }
                let end_ms = snap.summary.close_time_ms;
                let dur_ms = end_ms.unwrap_or(now_ms).saturating_sub(ts_ms);
                let idx = spans.len();
                spans.push(WaterfallSpan {
                    span_id: format!("wf-{}", ev.event_id),
                    kind: "Workflow".to_string(),
                    label: wt,
                    sublabel: format!("queue:{tq}"),
                    status: snap.summary.status.clone(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: end_ms,
                    duration_ms: dur_ms,
                    attempt: (a.attempt.max(1)) as u32,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: None,
                    child_run_id: None,
                });
                wf_root_span_idx = Some(idx);
            }
            Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => {
                let tq = a
                    .task_queue
                    .as_ref()
                    .map(|t| t.name.as_str())
                    .unwrap_or("");
                summary = format!("queue={tq} attempt={}", a.attempt.max(1));
                attrs_map.insert("task_queue".into(), json!(tq));
                attrs_map.insert("attempt".into(), json!(a.attempt.max(1)));
            }
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(a)) => {
                summary = format!(
                    "scheduled_event_id={} identity={}",
                    a.scheduled_event_id, a.identity
                );
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                attrs_map.insert("identity".into(), json!(a.identity));
                attrs_map.insert("history_size_bytes".into(), json!(a.history_size_bytes));
            }
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(a)) => {
                summary = format!("started_event_id={}", a.started_event_id);
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                attrs_map.insert("started_event_id".into(), json!(a.started_event_id));
                attrs_map.insert("identity".into(), json!(a.identity));
            }
            Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(a)) => {
                let act_type = a
                    .activity_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| format!("activity_{}", a.activity_id));
                let tq = a
                    .task_queue
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| snap.summary.task_queue.clone());
                let max_att = a
                    .retry_policy
                    .as_ref()
                    .and_then(|rp| (rp.maximum_attempts > 0).then_some(rp.maximum_attempts as u32));
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.input.as_ref(), false);
                summary = format!("activity={act_type} id={}", a.activity_id);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("activity_id".into(), json!(a.activity_id));
                attrs_map.insert("activity_type".into(), json!(act_type));
                attrs_map.insert("task_queue".into(), json!(tq));

                let idx = spans.len();
                spans.push(WaterfallSpan {
                    span_id: format!("act-{}", ev.event_id),
                    kind: "Activity".to_string(),
                    label: act_type,
                    sublabel: format!("#{} · {tq}", a.activity_id),
                    status: "Scheduled".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: None,
                    end_time_ms: None,
                    duration_ms: now_ms.saturating_sub(ts_ms),
                    attempt: 1,
                    max_attempts: max_att,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: None,
                    child_run_id: None,
                });
                act_span_by_sched_ev.insert(ev.event_id, idx);
                act_span_by_act_id.insert(a.activity_id.clone(), idx);
            }
            Some(history_event::Attributes::ActivityTaskStartedEventAttributes(a)) => {
                summary = format!(
                    "scheduled_event_id={} attempt={}",
                    a.scheduled_event_id,
                    a.attempt.max(1)
                );
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                attrs_map.insert("attempt".into(), json!(a.attempt.max(1)));
                attrs_map.insert("identity".into(), json!(a.identity));
                if let Some(&idx) = act_span_by_sched_ev.get(&a.scheduled_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Running".to_string();
                    sp.started_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.attempt = (a.attempt.max(1)) as u32;
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::ActivityTaskCompletedEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.result.as_ref(), false);
                summary = format!("scheduled_event_id={}", a.scheduled_event_id);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                attrs_map.insert("started_event_id".into(), json!(a.started_event_id));
                if let Some(&idx) = act_span_by_sched_ev.get(&a.scheduled_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Completed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = prev;
                    sp.payload_bytes = sp.payload_bytes.max(b_len);
                    if sp.cas_blake3.is_none() {
                        sp.cas_blake3 = b3;
                    }
                }
            }
            Some(history_event::Attributes::ActivityTaskFailedEventAttributes(a)) => {
                let fi = a
                    .failure
                    .as_ref()
                    .map(|f| failure_to_info(f, Some(a.retry_state)));
                summary = fi
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_else(|| "activity failed".to_string());
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                attrs_map.insert(
                    "retry_state".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                if let Some(&idx) = act_span_by_sched_ev.get(&a.scheduled_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Failed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    if let Some(ref info) = fi {
                        sp.error_message = Some(info.message.clone());
                        if !info.stack_trace.is_empty() {
                            sp.stack_trace = Some(info.stack_trace.clone());
                        }
                    }
                }
            }
            Some(history_event::Attributes::ActivityTaskTimedOutEventAttributes(a)) => {
                let msg = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_else(|| "Activity task timed out".to_string());
                summary = msg.clone();
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                if let Some(&idx) = act_span_by_sched_ev.get(&a.scheduled_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "TimedOut".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.error_message = Some(msg);
                }
            }
            Some(history_event::Attributes::ActivityTaskCancelRequestedEventAttributes(a)) => {
                summary = format!("scheduled_event_id={}", a.scheduled_event_id);
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
            }
            Some(history_event::Attributes::ActivityTaskCanceledEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.details.as_ref(), false);
                summary = format!("scheduled_event_id={}", a.scheduled_event_id);
                payloads_vec = pls;
                payload_preview = prev;
                payload_bytes = b_len;
                cas_blake3 = b3;
                attrs_map.insert("scheduled_event_id".into(), json!(a.scheduled_event_id));
                if let Some(&idx) = act_span_by_sched_ev.get(&a.scheduled_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Canceled".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::TimerStartedEventAttributes(a)) => {
                let dur_ms = a
                    .start_to_fire_timeout
                    .as_ref()
                    .map(|d| d.to_millis())
                    .unwrap_or(0);
                summary = format!("timer_id={} timeout={}ms", a.timer_id, dur_ms);
                attrs_map.insert("timer_id".into(), json!(a.timer_id));
                attrs_map.insert("start_to_fire_timeout_ms".into(), json!(dur_ms));
                let idx = spans.len();
                spans.push(WaterfallSpan {
                    span_id: format!("tmr-{}", ev.event_id),
                    kind: "Timer".to_string(),
                    label: format!("Timer #{}", a.timer_id),
                    sublabel: format!("{dur_ms}ms sleep"),
                    status: "Running".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: None,
                    duration_ms: now_ms.saturating_sub(ts_ms),
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: format!("{dur_ms} ms"),
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: 0,
                    cas_blake3: None,
                    child_workflow_id: None,
                    child_run_id: None,
                });
                timer_span_by_start_ev.insert(ev.event_id, idx);
                timer_span_by_timer_id.insert(a.timer_id.clone(), idx);
            }
            Some(history_event::Attributes::TimerFiredEventAttributes(a)) => {
                summary = format!("timer_id={}", a.timer_id);
                attrs_map.insert("timer_id".into(), json!(a.timer_id));
                attrs_map.insert("started_event_id".into(), json!(a.started_event_id));
                if let Some(&idx) = timer_span_by_start_ev
                    .get(&a.started_event_id)
                    .or_else(|| timer_span_by_timer_id.get(&a.timer_id))
                {
                    let sp = &mut spans[idx];
                    sp.status = "Completed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = "Fired".to_string();
                }
            }
            Some(history_event::Attributes::TimerCanceledEventAttributes(a)) => {
                summary = format!("timer_id={}", a.timer_id);
                attrs_map.insert("timer_id".into(), json!(a.timer_id));
                attrs_map.insert("started_event_id".into(), json!(a.started_event_id));
                if let Some(&idx) = timer_span_by_start_ev
                    .get(&a.started_event_id)
                    .or_else(|| timer_span_by_timer_id.get(&a.timer_id))
                {
                    let sp = &mut spans[idx];
                    sp.status = "Canceled".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = "Canceled".to_string();
                }
            }
            Some(
                history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a),
            ) => {
                let cwt = a
                    .workflow_type
                    .as_ref()
                    .map(|w| w.name.clone())
                    .unwrap_or_else(|| "ChildWorkflow".to_string());
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.input.as_ref(), false);
                summary = format!("child={} type={cwt}", a.workflow_id);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("workflow_id".into(), json!(a.workflow_id));
                attrs_map.insert("workflow_type".into(), json!(cwt));
                attrs_map.insert("namespace".into(), json!(a.namespace));
                let idx = spans.len();
                spans.push(WaterfallSpan {
                    span_id: format!("child-{}", ev.event_id),
                    kind: "ChildWorkflow".to_string(),
                    label: cwt,
                    sublabel: a.workflow_id.clone(),
                    status: "Scheduled".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: None,
                    end_time_ms: None,
                    duration_ms: now_ms.saturating_sub(ts_ms),
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: Some(a.workflow_id.clone()),
                    child_run_id: None,
                });
                child_span_by_init_ev.insert(ev.event_id, idx);
            }
            Some(history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(a)) => {
                let crun = a
                    .workflow_execution
                    .as_ref()
                    .map(|e| e.run_id.clone())
                    .unwrap_or_default();
                let cwf = a
                    .workflow_execution
                    .as_ref()
                    .map(|e| e.workflow_id.clone())
                    .unwrap_or_default();
                summary = format!("child={cwf} run={crun}");
                attrs_map.insert("initiated_event_id".into(), json!(a.initiated_event_id));
                attrs_map.insert("child_workflow_id".into(), json!(cwf));
                attrs_map.insert("child_run_id".into(), json!(crun));
                if let Some(&idx) = child_span_by_init_ev.get(&a.initiated_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Running".to_string();
                    sp.started_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.last_event_id = ev.event_id;
                    if !cwf.is_empty() {
                        sp.child_workflow_id = Some(cwf);
                    }
                    if !crun.is_empty() {
                        sp.child_run_id = Some(crun);
                    }
                }
            }
            Some(history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.result.as_ref(), false);
                summary = format!("initiated_event_id={}", a.initiated_event_id);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                if let Some(&idx) = child_span_by_init_ev.get(&a.initiated_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Completed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = prev;
                    sp.payload_bytes = sp.payload_bytes.max(b_len);
                    if sp.cas_blake3.is_none() {
                        sp.cas_blake3 = b3;
                    }
                    if let Some(ref ex) = a.workflow_execution {
                        if !ex.run_id.is_empty() {
                            sp.child_run_id = Some(ex.run_id.clone());
                        }
                    }
                }
            }
            Some(history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                a,
            )) => {
                summary = format!("child={} start failed (cause={})", a.workflow_id, a.cause);
                if let Some(&idx) = child_span_by_init_ev.get(&a.initiated_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Failed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.error_message = Some(summary.clone());
                }
            }
            Some(history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(a)) => {
                let msg = a
                    .failure
                    .as_ref()
                    .map(|f| f.message.clone())
                    .unwrap_or_else(|| "Child workflow failed".to_string());
                summary = msg.clone();
                if let Some(&idx) = child_span_by_init_ev.get(&a.initiated_event_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Failed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.error_message = Some(msg);
                }
            }
            Some(history_event::Attributes::ChildWorkflowExecutionCanceledEventAttributes(a)) => {
                let init_id = a.initiated_event_id;
                summary = format!("child Canceled (initiated_event_id={init_id})");
                if let Some(&idx) = child_span_by_init_ev.get(&init_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Canceled".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::ChildWorkflowExecutionTimedOutEventAttributes(a)) => {
                let init_id = a.initiated_event_id;
                summary = format!("child TimedOut (initiated_event_id={init_id})");
                if let Some(&idx) = child_span_by_init_ev.get(&init_id) {
                    let sp = &mut spans[idx];
                    sp.status = "TimedOut".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::ChildWorkflowExecutionTerminatedEventAttributes(
                a,
            )) => {
                let init_id = a.initiated_event_id;
                summary = format!("child Failed (initiated_event_id={init_id})");
                if let Some(&idx) = child_span_by_init_ev.get(&init_id) {
                    let sp = &mut spans[idx];
                    sp.status = "Failed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.input.as_ref(), false);
                summary = format!("signal={}", a.signal_name);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("signal_name".into(), json!(a.signal_name));
                attrs_map.insert("identity".into(), json!(a.identity));
                spans.push(WaterfallSpan {
                    span_id: format!("sig-{}", ev.event_id),
                    kind: "Signal".to_string(),
                    label: format!("Signal: {}", a.signal_name),
                    sublabel: a.identity.clone(),
                    status: "Completed".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: Some(ts_ms),
                    duration_ms: 0,
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: None,
                    child_run_id: None,
                });
            }
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                let uname = a
                    .accepted_request
                    .as_ref()
                    .and_then(|r| r.input.as_ref())
                    .map(|i| i.name.clone())
                    .unwrap_or_else(|| "update".to_string());
                let args_opt = a
                    .accepted_request
                    .as_ref()
                    .and_then(|r| r.input.as_ref())
                    .and_then(|i| i.args.as_ref());
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(args_opt, false);
                summary = format!("update={uname} id={}", a.protocol_instance_id);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                attrs_map.insert("update_name".into(), json!(uname));
                attrs_map.insert("update_id".into(), json!(a.protocol_instance_id));
                let idx = spans.len();
                spans.push(WaterfallSpan {
                    span_id: format!("upd-{}", ev.event_id),
                    kind: "Update".to_string(),
                    label: format!("Update: {uname}"),
                    sublabel: a.protocol_instance_id.clone(),
                    status: "Running".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: None,
                    duration_ms: now_ms.saturating_sub(ts_ms),
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: None,
                    child_run_id: None,
                });
                update_span_by_acc_ev.insert(ev.event_id, idx);
            }
            Some(history_event::Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
                let succ_opt = a.outcome.as_ref().and_then(|o| o.success_ref());
                let fail_opt = a.outcome.as_ref().and_then(|o| o.failure_ref());
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(succ_opt, false);
                let uid = a
                    .meta
                    .as_ref()
                    .map(|m| m.update_id.as_str())
                    .unwrap_or("");
                summary = format!("update_id={uid}");
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                if let Some(&idx) = update_span_by_acc_ev.get(&a.accepted_event_id) {
                    let sp = &mut spans[idx];
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    if let Some(f) = fail_opt {
                        sp.status = "Failed".to_string();
                        sp.error_message = Some(f.message.clone());
                    } else {
                        sp.status = "Completed".to_string();
                        sp.output_preview = prev;
                        sp.payload_bytes = sp.payload_bytes.max(b_len);
                        if sp.cas_blake3.is_none() {
                            sp.cas_blake3 = b3;
                        }
                    }
                }
            }
            Some(history_event::Attributes::MarkerRecordedEventAttributes(a)) => {
                summary = format!("marker={}", a.marker_name);
                attrs_map.insert("marker_name".into(), json!(a.marker_name));
                // Deterministic detail key selection (`claude 0.2`) — prefer `"data"`, else lexicographically smallest key!
                let first_pl = a.details.get("data").or_else(|| {
                    a.details
                        .iter()
                        .min_by(|(ka, _), (kb, _)| ka.cmp(kb))
                        .map(|(_, v)| v)
                });
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(first_pl, false);
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                spans.push(WaterfallSpan {
                    span_id: format!("mrk-{}", ev.event_id),
                    kind: "Marker".to_string(),
                    label: format!("Marker: {}", a.marker_name),
                    sublabel: String::new(),
                    status: "Completed".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: Some(ts_ms),
                    duration_ms: 0,
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: b_len,
                    cas_blake3: b3,
                    child_workflow_id: None,
                    child_run_id: None,
                });
            }
            Some(history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(a)) => {
                let sa_map = decode_search_attributes_to_map(a.search_attributes.as_ref());
                let prev = serde_json::to_string(&sa_map).unwrap_or_default();
                summary = format!(
                    "keys={}",
                    sa_map.keys().cloned().collect::<Vec<_>>().join(",")
                );
                payload_preview = prev.clone();
                attrs_map.insert("search_attributes".into(), json!(sa_map));
                spans.push(WaterfallSpan {
                    span_id: format!("sa-{}", ev.event_id),
                    kind: "Properties".to_string(),
                    label: "Upsert Search Attributes".to_string(),
                    sublabel: summary.clone(),
                    status: "Completed".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: Some(ts_ms),
                    duration_ms: 0,
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: 0,
                    cas_blake3: None,
                    child_workflow_id: None,
                    child_run_id: None,
                });
            }
            Some(history_event::Attributes::WorkflowPropertiesModifiedEventAttributes(a)) => {
                let m_map = decode_memo_to_map(a.upserted_memo.as_ref());
                let prev = serde_json::to_string(&m_map).unwrap_or_default();
                summary = format!(
                    "memo_keys={}",
                    m_map.keys().cloned().collect::<Vec<_>>().join(",")
                );
                payload_preview = prev.clone();
                attrs_map.insert("upserted_memo".into(), json!(m_map));
                spans.push(WaterfallSpan {
                    span_id: format!("prop-{}", ev.event_id),
                    kind: "Properties".to_string(),
                    label: "Upsert Workflow Memo".to_string(),
                    sublabel: summary.clone(),
                    status: "Completed".to_string(),
                    start_time_ms: ts_ms,
                    started_time_ms: Some(ts_ms),
                    end_time_ms: Some(ts_ms),
                    duration_ms: 0,
                    attempt: 1,
                    max_attempts: None,
                    first_event_id: ev.event_id,
                    last_event_id: ev.event_id,
                    input_preview: prev,
                    output_preview: String::new(),
                    error_message: None,
                    stack_trace: None,
                    heartbeat_preview: None,
                    payload_bytes: 0,
                    cas_blake3: None,
                    child_workflow_id: None,
                    child_run_id: None,
                });
            }
            Some(history_event::Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.result.as_ref(), false);
                wf_result_preview = prev.clone();
                wf_result_payloads = pls.clone();
                payloads_vec = pls;
                payload_preview = prev.clone();
                payload_bytes = b_len;
                cas_blake3 = b3.clone();
                if let Some(ridx) = wf_root_span_idx {
                    let sp = &mut spans[ridx];
                    sp.status = "Completed".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = prev;
                    sp.payload_bytes = sp.payload_bytes.max(b_len);
                    if sp.cas_blake3.is_none() {
                        sp.cas_blake3 = b3;
                    }
                }
            }
            Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
                if let Some(ref f) = a.failure {
                    let fi = failure_to_info(f, Some(a.retry_state));
                    summary = fi.message.clone();
                    if let Some(ridx) = wf_root_span_idx {
                        let sp = &mut spans[ridx];
                        sp.status = "Failed".to_string();
                        sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                        sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                        sp.last_event_id = ev.event_id;
                        sp.error_message = Some(fi.message.clone());
                        if !fi.stack_trace.is_empty() {
                            sp.stack_trace = Some(fi.stack_trace.clone());
                        }
                    }
                    wf_failure = Some(fi);
                }
            }
            Some(history_event::Attributes::WorkflowExecutionCanceledEventAttributes(a)) => {
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.details.as_ref(), false);
                payloads_vec = pls;
                payload_preview = prev;
                payload_bytes = b_len;
                cas_blake3 = b3;
                if let Some(ridx) = wf_root_span_idx {
                    let sp = &mut spans[ridx];
                    sp.status = "Canceled".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                }
            }
            Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(a)) => {
                summary = a.reason.clone();
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.details.as_ref(), false);
                payloads_vec = pls;
                payload_preview = prev;
                payload_bytes = b_len;
                cas_blake3 = b3;
                let reason_msg = if a.reason.is_empty() {
                    "Workflow execution terminated".to_string()
                } else {
                    a.reason.clone()
                };
                wf_failure = Some(FailureInfo {
                    message: reason_msg.clone(),
                    failure_type: "TerminatedFailure".to_string(),
                    stack_trace: String::new(),
                    retry_state: None,
                    cause_message: None,
                });
                if let Some(ridx) = wf_root_span_idx {
                    let sp = &mut spans[ridx];
                    sp.status = "Terminated".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.error_message = Some(reason_msg);
                }
            }
            Some(history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(_)) => {
                summary = "Workflow execution timed out".to_string();
                wf_failure = Some(FailureInfo {
                    message: summary.clone(),
                    failure_type: "TimeoutFailure".to_string(),
                    stack_trace: String::new(),
                    retry_state: None,
                    cause_message: None,
                });
                if let Some(ridx) = wf_root_span_idx {
                    let sp = &mut spans[ridx];
                    sp.status = "TimedOut".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.error_message = Some(summary.clone());
                }
            }
            Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) => {
                summary = format!("new_run_id={}", a.new_execution_run_id);
                attrs_map.insert("new_execution_run_id".into(), json!(a.new_execution_run_id));
                let (pls, prev, b_len, b3) = payloads_to_encoded_vec(a.input.as_ref(), false);
                payloads_vec = pls;
                payload_preview = prev;
                payload_bytes = b_len;
                cas_blake3 = b3;
                if let Some(ridx) = wf_root_span_idx {
                    let sp = &mut spans[ridx];
                    sp.status = "ContinuedAsNew".to_string();
                    sp.end_time_ms = Some(ts_ms.max(sp.start_time_ms));
                    sp.duration_ms = ts_ms.saturating_sub(sp.start_time_ms);
                    sp.last_event_id = ev.event_id;
                    sp.output_preview = summary.clone();
                }
            }
            _ => {}
        }

        raw_events.push(RawHistoryEventItem {
            event_id: ev.event_id,
            event_type: ev_name.to_string(),
            event_type_code: ev.event_type,
            timestamp_ms: ts_ms,
            summary,
            payload_preview,
            payload_bytes,
            cas_blake3,
            payloads: payloads_vec,
            attributes: attrs_map,
        });
    }

    // Overlay live pending/retrying activity state (`BACKOFF`, `STARTED`, `attempt`, `heartbeat_preview`, `last_failure`)
    // onto any open `Activity` spans so in-flight & retrying activities show live progress in the Waterfall!
    for pa in &snap.pending_activities {
        if let Some(&idx) = act_span_by_act_id.get(&pa.activity_id) {
            let sp = &mut spans[idx];
            if sp.end_time_ms.is_none() {
                sp.attempt = pa.attempt;
                if pa.max_attempts > 0 {
                    sp.max_attempts = Some(pa.max_attempts);
                }
                sp.status = match pa.state.as_str() {
                    "BACKOFF" => "Retrying".to_string(),
                    "STARTED" | "CANCEL_REQUESTED" => "Running".to_string(),
                    _ => "Scheduled".to_string(),
                };
                if matches!(pa.state.as_str(), "STARTED" | "CANCEL_REQUESTED") {
                    if let Some(st_ms) = pa.last_started_time_ms.filter(|&m| m > 0) {
                        sp.started_time_ms = Some(st_ms.max(sp.start_time_ms));
                    }
                }
                sp.duration_ms = now_ms.saturating_sub(sp.start_time_ms);
                if !pa.heartbeat_preview.is_empty() {
                    sp.heartbeat_preview = Some(pa.heartbeat_preview.clone());
                }
                if !pa.last_failure.is_empty() {
                    sp.error_message = Some(pa.last_failure.clone());
                }
            }
        } else {
            let start_ms = if pa.scheduled_time_ms > 0 {
                pa.scheduled_time_ms
            } else {
                snap.summary.start_time_ms
            };
            spans.push(WaterfallSpan {
                span_id: format!("act-live-{}", pa.activity_id),
                kind: "Activity".to_string(),
                label: pa.activity_type.clone(),
                sublabel: format!("#{} · {}", pa.activity_id, pa.task_queue),
                status: if pa.state == "BACKOFF" {
                    "Retrying".to_string()
                } else if pa.state == "STARTED" {
                    "Running".to_string()
                } else {
                    "Scheduled".to_string()
                },
                start_time_ms: start_ms,
                started_time_ms: pa
                    .last_started_time_ms
                    .filter(|&m| m > 0 && matches!(pa.state.as_str(), "STARTED" | "CANCEL_REQUESTED")),
                end_time_ms: None,
                duration_ms: now_ms.saturating_sub(start_ms),
                attempt: pa.attempt,
                max_attempts: (pa.max_attempts > 0).then_some(pa.max_attempts),
                first_event_id: 0,
                last_event_id: 0,
                input_preview: String::new(),
                output_preview: String::new(),
                error_message: (!pa.last_failure.is_empty()).then(|| pa.last_failure.clone()),
                stack_trace: None,
                heartbeat_preview: (!pa.heartbeat_preview.is_empty())
                    .then(|| pa.heartbeat_preview.clone()),
                payload_bytes: 0,
                cas_blake3: None,
                child_workflow_id: None,
                child_run_id: None,
            });
        }
    }

    // Overlay live sleeping timer countdowns onto open `Timer` spans
    for at in &snap.active_timers {
        if let Some(&idx) = timer_span_by_timer_id.get(&at.timer_id) {
            let sp = &mut spans[idx];
            if sp.end_time_ms.is_none() {
                sp.status = "Running".to_string();
                sp.duration_ms = now_ms.saturating_sub(sp.start_time_ms);
                sp.sublabel = format!("{}ms remaining ({})", at.remaining_ms, at.residency);
            }
        }
    }

    // Overlay `active_children` run_ids onto open `ChildWorkflow` spans
    for ch in &snap.active_children {
        if let Some(&idx) = child_span_by_init_ev.get(&ch.initiated_event_id) {
            let sp = &mut spans[idx];
            if sp.child_run_id.is_none() && !ch.child_run_id.is_empty() {
                sp.child_run_id = Some(ch.child_run_id.clone());
            }
        }
    }

    // Preserve prior-attempt `last_failure` error string on recovered spans (`attempt > 1`)
    for (act_id_str, err_msg) in &snap.activity_last_failures {
        if err_msg.is_empty() {
            continue;
        }
        if let Some(&idx) = act_span_by_act_id.get(act_id_str) {
            let sp = &mut spans[idx];
            if sp.attempt > 1 && sp.error_message.is_none() {
                sp.error_message = Some(err_msg.clone());
            }
        }
    }

    // Close any still-open child/activity/timer/update/root spans at `close_time_ms` when parent workflow is terminal
    if matches!(
        snap.summary.status.as_str(),
        "Completed"
            | "Failed"
            | "Terminated"
            | "Canceled"
            | "TimedOut"
            | "Pruned"
            | "ContinuedAsNew"
    ) {
        let term_close_ms = snap
            .summary
            .close_time_ms
            .unwrap_or_else(|| snap.summary.last_active_ms.max(snap.summary.start_time_ms));
        for (i, sp) in spans.iter_mut().enumerate() {
            if sp.end_time_ms.is_none() {
                let close_at = term_close_ms.max(sp.start_time_ms);
                sp.end_time_ms = Some(close_at);
                sp.duration_ms = close_at.saturating_sub(sp.start_time_ms);
                if Some(i) == wf_root_span_idx {
                    sp.status = snap.summary.status.clone();
                } else if matches!(sp.status.as_str(), "Running" | "Scheduled" | "Retrying") {
                    sp.status = match snap.summary.status.as_str() {
                        "Completed" | "ContinuedAsNew" => "Canceled".to_string(),
                        other => other.to_string(),
                    };
                }
            }
        }
    }

    (
        raw_events,
        spans,
        wf_input_preview,
        wf_input_payloads,
        wf_result_preview,
        wf_result_payloads,
        wf_failure,
    )
}

// ============================================================================
// Canonical Temporal ProtoJSON `History` Serializer (`replay.json`)
// Verified 100% compatible with `temporalio.client.WorkflowHistory.from_json`
// and `temporalio.worker.Replayer().replay_workflow(...)`!
// ============================================================================

pub fn event_type_enum_name(code: i32) -> &'static str {
    match code {
        EVENT_TYPE_WORKFLOW_EXECUTION_STARTED => "EVENT_TYPE_WORKFLOW_EXECUTION_STARTED",
        EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED => "EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED",
        EVENT_TYPE_WORKFLOW_EXECUTION_FAILED => "EVENT_TYPE_WORKFLOW_EXECUTION_FAILED",
        EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT => "EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT",
        EVENT_TYPE_WORKFLOW_TASK_SCHEDULED => "EVENT_TYPE_WORKFLOW_TASK_SCHEDULED",
        EVENT_TYPE_WORKFLOW_TASK_STARTED => "EVENT_TYPE_WORKFLOW_TASK_STARTED",
        EVENT_TYPE_WORKFLOW_TASK_COMPLETED => "EVENT_TYPE_WORKFLOW_TASK_COMPLETED",
        EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT => "EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT",
        EVENT_TYPE_WORKFLOW_TASK_FAILED => "EVENT_TYPE_WORKFLOW_TASK_FAILED",
        EVENT_TYPE_ACTIVITY_TASK_SCHEDULED => "EVENT_TYPE_ACTIVITY_TASK_SCHEDULED",
        EVENT_TYPE_ACTIVITY_TASK_STARTED => "EVENT_TYPE_ACTIVITY_TASK_STARTED",
        EVENT_TYPE_ACTIVITY_TASK_COMPLETED => "EVENT_TYPE_ACTIVITY_TASK_COMPLETED",
        EVENT_TYPE_ACTIVITY_TASK_FAILED => "EVENT_TYPE_ACTIVITY_TASK_FAILED",
        EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT => "EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT",
        EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED => "EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED",
        EVENT_TYPE_ACTIVITY_TASK_CANCELED => "EVENT_TYPE_ACTIVITY_TASK_CANCELED",
        EVENT_TYPE_TIMER_STARTED => "EVENT_TYPE_TIMER_STARTED",
        EVENT_TYPE_TIMER_FIRED => "EVENT_TYPE_TIMER_FIRED",
        EVENT_TYPE_TIMER_CANCELED => "EVENT_TYPE_TIMER_CANCELED",
        EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED => {
            "EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED"
        }
        EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED => "EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED",
        EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
            "EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED"
        }
        EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED => {
            "EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED"
        }
        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED => {
            "EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED"
        }
        EVENT_TYPE_MARKER_RECORDED => "EVENT_TYPE_MARKER_RECORDED",
        EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED => "EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED",
        EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED => "EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED",
        EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW => {
            "EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW"
        }
        EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED => {
            "EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED"
        }
        EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED => {
            "EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED"
        }
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED => {
            "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED"
        }
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED => {
            "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED"
        }
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED => "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED",
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED => {
            "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED"
        }
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT => {
            "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT"
        }
        EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED => {
            "EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED"
        }
        EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
            "EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED"
        }
        EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED => {
            "EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED"
        }
        EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED => {
            "EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED"
        }
        EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES => {
            "EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES"
        }
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED => {
            "EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED"
        }
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED => {
            "EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED"
        }
        EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED => {
            "EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED"
        }
        EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY => {
            "EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY"
        }
        EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY => {
            "EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY"
        }
        EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED => "EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED",
        _ => "EVENT_TYPE_UNSPECIFIED",
    }
}

fn retry_state_enum_name(code: i32) -> &'static str {
    match code {
        1 => "RETRY_STATE_IN_PROGRESS",
        RETRY_STATE_NON_RETRYABLE_FAILURE => "RETRY_STATE_NON_RETRYABLE_FAILURE",
        RETRY_STATE_TIMEOUT => "RETRY_STATE_TIMEOUT",
        RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED => "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED",
        5 => "RETRY_STATE_RETRY_POLICY_NOT_SET",
        6 => "RETRY_STATE_INTERNAL_SERVER_ERROR",
        7 => "RETRY_STATE_CANCEL_REQUESTED",
        _ => "RETRY_STATE_UNSPECIFIED",
    }
}

fn timeout_type_enum_name(code: i32) -> &'static str {
    match code {
        TIMEOUT_TYPE_START_TO_CLOSE => "TIMEOUT_TYPE_START_TO_CLOSE",
        TIMEOUT_TYPE_SCHEDULE_TO_START => "TIMEOUT_TYPE_SCHEDULE_TO_START",
        TIMEOUT_TYPE_SCHEDULE_TO_CLOSE => "TIMEOUT_TYPE_SCHEDULE_TO_CLOSE",
        TIMEOUT_TYPE_HEARTBEAT => "TIMEOUT_TYPE_HEARTBEAT",
        _ => "TIMEOUT_TYPE_UNSPECIFIED",
    }
}

fn task_queue_kind_enum_name(code: i32) -> &'static str {
    match code {
        TASK_QUEUE_KIND_STICKY => "TASK_QUEUE_KIND_STICKY",
        _ => "TASK_QUEUE_KIND_NORMAL",
    }
}

fn parent_close_policy_enum_name(code: i32) -> &'static str {
    match code {
        PARENT_CLOSE_POLICY_TERMINATE => "PARENT_CLOSE_POLICY_TERMINATE",
        PARENT_CLOSE_POLICY_ABANDON => "PARENT_CLOSE_POLICY_ABANDON",
        PARENT_CLOSE_POLICY_REQUEST_CANCEL => "PARENT_CLOSE_POLICY_REQUEST_CANCEL",
        _ => "PARENT_CLOSE_POLICY_UNSPECIFIED",
    }
}

fn id_reuse_policy_enum_name(code: i32) -> &'static str {
    match code {
        WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE => "WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE",
        WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY => {
            "WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY"
        }
        WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE => "WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE",
        WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING => {
            "WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING"
        }
        _ => "WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED",
    }
}

fn civil_from_days_utc(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = (y + if m <= 2 { 1 } else { 0 }) as i32;
    (year, m, d)
}

fn pj_timestamp(ts: ProtoTimestamp) -> Value {
    let sec = ts.seconds.max(0) as u64;
    let nanos = ts.nanos.clamp(0, 999_999_999) as u32;
    let days = (sec / 86_400) as i64;
    let rem = sec % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    let (year, month, day) = civil_from_days_utc(days);
    Value::String(format!(
        "{year:04}-{month:02}-{day:02}T{hh:02}:{mm:02}:{ss:02}.{nanos:09}Z"
    ))
}

fn pj_duration(d: ProtoDuration) -> Value {
    let s = d.seconds.max(0);
    let n = d.nanos.clamp(0, 999_999_999);
    if n == 0 {
        Value::String(format!("{s}s"))
    } else if n % 1_000_000 == 0 {
        Value::String(format!("{s}.{:03}s", n / 1_000_000))
    } else {
        Value::String(format!("{s}.{n:09}s"))
    }
}

fn pj_payload(p: &Payload) -> Value {
    let mut meta = Map::new();
    for (k, v) in &p.metadata {
        meta.insert(k.clone(), Value::String(BASE64_STD.encode(v)));
    }
    let mut obj = Map::new();
    if !meta.is_empty() {
        obj.insert("metadata".into(), Value::Object(meta));
    }
    if !p.data.is_empty() {
        obj.insert("data".into(), Value::String(BASE64_STD.encode(&p.data)));
    }
    Value::Object(obj)
}

fn pj_payloads(pl: &Payloads) -> Value {
    let arr: Vec<Value> = pl.payloads.iter().map(pj_payload).collect();
    json!({ "payloads": arr })
}

fn pj_task_queue(tq: &TaskQueue) -> Value {
    let mut m = Map::new();
    m.insert("name".into(), json!(tq.name));
    m.insert("kind".into(), json!(task_queue_kind_enum_name(tq.kind)));
    if !tq.normal_name.is_empty() {
        m.insert("normalName".into(), json!(tq.normal_name));
    }
    Value::Object(m)
}

fn pj_workflow_exec(ex: &WorkflowExecution) -> Value {
    json!({
        "workflowId": ex.workflow_id,
        "runId": ex.run_id,
    })
}

fn pj_header(h: &Header) -> Value {
    let mut fields = Map::new();
    for (k, v) in &h.fields {
        fields.insert(k.clone(), pj_payload(v));
    }
    json!({ "fields": fields })
}

fn pj_memo(m: &Memo) -> Value {
    let mut fields = Map::new();
    for (k, v) in &m.fields {
        fields.insert(k.clone(), pj_payload(v));
    }
    json!({ "fields": fields })
}

fn pj_search_attributes(sa: &SearchAttributes) -> Value {
    let mut fields = Map::new();
    for (k, v) in &sa.indexed_fields {
        fields.insert(k.clone(), pj_payload(v));
    }
    json!({ "indexedFields": fields })
}

fn pj_retry_policy(rp: &RetryPolicy) -> Value {
    let mut m = Map::new();
    if let Some(ii) = rp.initial_interval {
        m.insert("initialInterval".into(), pj_duration(ii));
    }
    if rp.backoff_coefficient > 0.0 {
        m.insert("backoffCoefficient".into(), json!(rp.backoff_coefficient));
    }
    if let Some(mi) = rp.maximum_interval {
        m.insert("maximumInterval".into(), pj_duration(mi));
    }
    if rp.maximum_attempts != 0 {
        m.insert("maximumAttempts".into(), json!(rp.maximum_attempts));
    }
    if !rp.non_retryable_error_types.is_empty() {
        m.insert(
            "nonRetryableErrorTypes".into(),
            json!(rp.non_retryable_error_types),
        );
    }
    Value::Object(m)
}

fn pj_failure(f: &Failure) -> Value {
    let mut m = Map::new();
    if !f.message.is_empty() {
        m.insert("message".into(), json!(f.message));
    }
    if !f.source.is_empty() {
        m.insert("source".into(), json!(f.source));
    }
    if !f.stack_trace.is_empty() {
        m.insert("stackTrace".into(), json!(f.stack_trace));
    }
    if let Some(ref enc) = f.encoded_attributes {
        m.insert("encodedAttributes".into(), pj_payload(enc));
    }
    if let Some(ref c) = f.cause {
        m.insert("cause".into(), pj_failure(c));
    }
    match f.failure_info.as_ref() {
        Some(failure::FailureInfo::ApplicationFailureInfo(app)) => {
            let mut am = Map::new();
            if !app.r#type.is_empty() {
                am.insert("type".into(), json!(app.r#type));
            }
            if app.non_retryable {
                am.insert("nonRetryable".into(), json!(true));
            }
            if let Some(ref det) = app.details {
                am.insert("details".into(), pj_payloads(det));
            }
            if let Some(d) = app.next_retry_delay {
                am.insert("nextRetryDelay".into(), pj_duration(d));
            }
            m.insert("applicationFailureInfo".into(), Value::Object(am));
        }
        Some(failure::FailureInfo::TimeoutFailureInfo(to)) => {
            let mut tm = Map::new();
            tm.insert(
                "timeoutType".into(),
                json!(timeout_type_enum_name(to.timeout_type)),
            );
            if let Some(ref hb) = to.last_heartbeat_details {
                tm.insert("lastHeartbeatDetails".into(), pj_payloads(hb));
            }
            m.insert("timeoutFailureInfo".into(), Value::Object(tm));
        }
        Some(failure::FailureInfo::CanceledFailureInfo(cf)) => {
            let mut cm = Map::new();
            if let Some(ref det) = cf.details {
                cm.insert("details".into(), pj_payloads(det));
            }
            m.insert("canceledFailureInfo".into(), Value::Object(cm));
        }
        Some(failure::FailureInfo::TerminatedFailureInfo(_)) => {
            m.insert("terminatedFailureInfo".into(), json!({}));
        }
        Some(failure::FailureInfo::ServerFailureInfo(sf)) => {
            let mut sm = Map::new();
            if sf.non_retryable {
                sm.insert("nonRetryable".into(), json!(true));
            }
            m.insert("serverFailureInfo".into(), Value::Object(sm));
        }
        Some(failure::FailureInfo::ResetWorkflowFailureInfo(rf)) => {
            let mut rm = Map::new();
            if let Some(ref det) = rf.last_heartbeat_details {
                rm.insert("lastHeartbeatDetails".into(), pj_payloads(det));
            }
            m.insert("resetWorkflowFailureInfo".into(), Value::Object(rm));
        }
        Some(failure::FailureInfo::ActivityFailureInfo(af)) => {
            let mut am = Map::new();
            am.insert(
                "scheduledEventId".into(),
                json!(af.scheduled_event_id.to_string()),
            );
            am.insert(
                "startedEventId".into(),
                json!(af.started_event_id.to_string()),
            );
            if !af.identity.is_empty() {
                am.insert("identity".into(), json!(af.identity));
            }
            if let Some(ref at) = af.activity_type {
                am.insert("activityType".into(), json!({ "name": at.name }));
            }
            if !af.activity_id.is_empty() {
                am.insert("activityId".into(), json!(af.activity_id));
            }
            am.insert(
                "retryState".into(),
                json!(retry_state_enum_name(af.retry_state)),
            );
            m.insert("activityFailureInfo".into(), Value::Object(am));
        }
        Some(failure::FailureInfo::ChildWorkflowExecutionFailureInfo(cwf)) => {
            let mut cm = Map::new();
            if !cwf.namespace.is_empty() {
                cm.insert("namespace".into(), json!(cwf.namespace));
            }
            if let Some(ref ex) = cwf.workflow_execution {
                cm.insert("workflowExecution".into(), pj_workflow_exec(ex));
            }
            if let Some(ref wt) = cwf.workflow_type {
                cm.insert("workflowType".into(), json!({ "name": wt.name }));
            }
            cm.insert(
                "initiatedEventId".into(),
                json!(cwf.initiated_event_id.to_string()),
            );
            cm.insert(
                "startedEventId".into(),
                json!(cwf.started_event_id.to_string()),
            );
            cm.insert(
                "retryState".into(),
                json!(retry_state_enum_name(cwf.retry_state)),
            );
            m.insert(
                "childWorkflowExecutionFailureInfo".into(),
                Value::Object(cm),
            );
        }
        _ => {}
    }
    Value::Object(m)
}

#[allow(clippy::too_many_lines)]
pub fn serialize_history_protojson(history: &History) -> String {
    let mut events_out = Vec::with_capacity(history.events.len());
    for ev in &history.events {
        let mut e = Map::new();
        e.insert("eventId".into(), json!(ev.event_id.to_string()));
        if let Some(ts) = ev.event_time {
            e.insert("eventTime".into(), pj_timestamp(ts));
        }
        e.insert("eventType".into(), json!(event_type_enum_name(ev.event_type)));
        if ev.version != 0 {
            e.insert("version".into(), json!(ev.version.to_string()));
        }
        if ev.task_id != 0 {
            e.insert("taskId".into(), json!(ev.task_id.to_string()));
        }

        match ev.attributes.as_ref() {
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                if !a.parent_workflow_namespace.is_empty() {
                    m.insert(
                        "parentWorkflowNamespace".into(),
                        json!(a.parent_workflow_namespace),
                    );
                }
                if let Some(ref pex) = a.parent_workflow_execution {
                    m.insert("parentWorkflowExecution".into(), pj_workflow_exec(pex));
                }
                if a.parent_initiated_event_id > 0 {
                    m.insert(
                        "parentInitiatedEventId".into(),
                        json!(a.parent_initiated_event_id.to_string()),
                    );
                }
                if let Some(ref tq) = a.task_queue {
                    m.insert("taskQueue".into(), pj_task_queue(tq));
                }
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if let Some(d) = a.workflow_execution_timeout {
                    m.insert("workflowExecutionTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.workflow_run_timeout {
                    m.insert("workflowRunTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.workflow_task_timeout {
                    m.insert("workflowTaskTimeout".into(), pj_duration(d));
                }
                if !a.continued_execution_run_id.is_empty() {
                    m.insert(
                        "continuedExecutionRunId".into(),
                        json!(a.continued_execution_run_id),
                    );
                }
                if let Some(ref lcr) = a.last_completion_result {
                    m.insert("lastCompletionResult".into(), pj_payloads(lcr));
                }
                if !a.original_execution_run_id.is_empty() {
                    m.insert(
                        "originalExecutionRunId".into(),
                        json!(a.original_execution_run_id),
                    );
                }
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                if !a.first_execution_run_id.is_empty() {
                    m.insert(
                        "firstExecutionRunId".into(),
                        json!(a.first_execution_run_id),
                    );
                }
                if let Some(ref rp) = a.retry_policy {
                    m.insert("retryPolicy".into(), pj_retry_policy(rp));
                }
                m.insert("attempt".into(), json!(a.attempt.max(1)));
                if !a.cron_schedule.is_empty() {
                    m.insert("cronSchedule".into(), json!(a.cron_schedule));
                }
                if let Some(ref memo) = a.memo {
                    m.insert("memo".into(), pj_memo(memo));
                }
                if let Some(ref sa) = a.search_attributes {
                    m.insert("searchAttributes".into(), pj_search_attributes(sa));
                }
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                e.insert(
                    "workflowExecutionStartedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowTaskScheduledEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref tq) = a.task_queue {
                    m.insert("taskQueue".into(), pj_task_queue(tq));
                }
                if let Some(d) = a.start_to_close_timeout {
                    m.insert("startToCloseTimeout".into(), pj_duration(d));
                }
                m.insert("attempt".into(), json!(a.attempt.max(1)));
                e.insert(
                    "workflowTaskScheduledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                if !a.request_id.is_empty() {
                    m.insert("requestId".into(), json!(a.request_id));
                }
                if a.suggest_continue_as_new {
                    m.insert("suggestContinueAsNew".into(), json!(true));
                }
                if a.history_size_bytes > 0 {
                    m.insert(
                        "historySizeBytes".into(),
                        json!(a.history_size_bytes.to_string()),
                    );
                }
                e.insert(
                    "workflowTaskStartedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                if let Some(ref sm) = a.sdk_metadata {
                    let mut sm_obj = Map::new();
                    if !sm.core_used_flags.is_empty() {
                        sm_obj.insert("coreUsedFlags".into(), json!(sm.core_used_flags));
                    }
                    if !sm.lang_used_flags.is_empty() {
                        sm_obj.insert("langUsedFlags".into(), json!(sm.lang_used_flags));
                    }
                    if !sm.sdk_name.is_empty() {
                        sm_obj.insert("sdkName".into(), json!(sm.sdk_name));
                    }
                    if !sm.sdk_version.is_empty() {
                        sm_obj.insert("sdkVersion".into(), json!(sm.sdk_version));
                    }
                    m.insert("sdkMetadata".into(), Value::Object(sm_obj));
                }
                e.insert(
                    "workflowTaskCompletedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowTaskTimedOutEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                m.insert(
                    "timeoutType".into(),
                    json!(timeout_type_enum_name(a.timeout_type)),
                );
                e.insert(
                    "workflowTaskTimedOutEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowTaskFailedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                m.insert("cause".into(), json!(a.cause));
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                if !a.binary_checksum.is_empty() {
                    m.insert("binaryChecksum".into(), json!(a.binary_checksum));
                }
                e.insert(
                    "workflowTaskFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref res) = a.result {
                    m.insert("result".into(), pj_payloads(res));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                e.insert(
                    "workflowExecutionCompletedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if !a.new_execution_run_id.is_empty() {
                    m.insert("newExecutionRunId".into(), json!(a.new_execution_run_id));
                }
                e.insert(
                    "workflowExecutionFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                if !a.new_execution_run_id.is_empty() {
                    m.insert("newExecutionRunId".into(), json!(a.new_execution_run_id));
                }
                e.insert(
                    "workflowExecutionTimedOutEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ActivityTaskScheduledEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("activityId".into(), json!(a.activity_id));
                if let Some(ref at) = a.activity_type {
                    m.insert("activityType".into(), json!({ "name": at.name }));
                }
                if let Some(ref tq) = a.task_queue {
                    m.insert("taskQueue".into(), pj_task_queue(tq));
                }
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if let Some(d) = a.schedule_to_close_timeout {
                    m.insert("scheduleToCloseTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.schedule_to_start_timeout {
                    m.insert("scheduleToStartTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.start_to_close_timeout {
                    m.insert("startToCloseTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.heartbeat_timeout {
                    m.insert("heartbeatTimeout".into(), pj_duration(d));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(ref rp) = a.retry_policy {
                    m.insert("retryPolicy".into(), pj_retry_policy(rp));
                }
                e.insert(
                    "activityTaskScheduledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ActivityTaskStartedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                if !a.request_id.is_empty() {
                    m.insert("requestId".into(), json!(a.request_id));
                }
                m.insert("attempt".into(), json!(a.attempt.max(1)));
                e.insert(
                    "activityTaskStartedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ActivityTaskCompletedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref res) = a.result {
                    m.insert("result".into(), pj_payloads(res));
                }
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                e.insert(
                    "activityTaskCompletedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ActivityTaskFailedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                e.insert("activityTaskFailedEventAttributes".into(), Value::Object(m));
            }
            Some(history_event::Attributes::ActivityTaskTimedOutEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                e.insert(
                    "activityTaskTimedOutEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ActivityTaskCancelRequestedEventAttributes(a)) => {
                e.insert(
                    "activityTaskCancelRequestedEventAttributes".into(),
                    json!({
                        "scheduledEventId": a.scheduled_event_id.to_string(),
                        "workflowTaskCompletedEventId": a.workflow_task_completed_event_id.to_string(),
                    }),
                );
            }
            Some(history_event::Attributes::ActivityTaskCanceledEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref det) = a.details {
                    m.insert("details".into(), pj_payloads(det));
                }
                m.insert(
                    "latestCancelRequestedEventId".into(),
                    json!(a.latest_cancel_requested_event_id.to_string()),
                );
                m.insert(
                    "scheduledEventId".into(),
                    json!(a.scheduled_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                e.insert(
                    "activityTaskCanceledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::TimerStartedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("timerId".into(), json!(a.timer_id));
                if let Some(d) = a.start_to_fire_timeout {
                    m.insert("startToFireTimeout".into(), pj_duration(d));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                e.insert("timerStartedEventAttributes".into(), Value::Object(m));
            }
            Some(history_event::Attributes::TimerFiredEventAttributes(a)) => {
                e.insert(
                    "timerFiredEventAttributes".into(),
                    json!({
                        "timerId": a.timer_id,
                        "startedEventId": a.started_event_id.to_string(),
                    }),
                );
            }
            Some(history_event::Attributes::TimerCanceledEventAttributes(a)) => {
                e.insert(
                    "timerCanceledEventAttributes".into(),
                    json!({
                        "timerId": a.timer_id,
                        "startedEventId": a.started_event_id.to_string(),
                        "workflowTaskCompletedEventId": a.workflow_task_completed_event_id.to_string(),
                        "identity": a.identity,
                    }),
                );
            }
            Some(history_event::Attributes::MarkerRecordedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("markerName".into(), json!(a.marker_name));
                if !a.details.is_empty() {
                    let mut sorted_keys: Vec<&String> = a.details.keys().collect();
                    sorted_keys.sort();
                    let mut det_map = Map::new();
                    for k in sorted_keys {
                        if let Some(v) = a.details.get(k) {
                            det_map.insert(k.clone(), pj_payloads(v));
                        }
                    }
                    m.insert("details".into(), Value::Object(det_map));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                e.insert("markerRecordedEventAttributes".into(), Value::Object(m));
            }
            Some(history_event::Attributes::WorkflowExecutionSignaledEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("signalName".into(), json!(a.signal_name));
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                e.insert(
                    "workflowExecutionSignaledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionTerminatedEventAttributes(a)) => {
                let mut m = Map::new();
                if !a.reason.is_empty() {
                    m.insert("reason".into(), json!(a.reason));
                }
                if let Some(ref det) = a.details {
                    m.insert("details".into(), pj_payloads(det));
                }
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                e.insert(
                    "workflowExecutionTerminatedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionCancelRequestedEventAttributes(a)) => {
                let mut m = Map::new();
                if !a.cause.is_empty() {
                    m.insert("cause".into(), json!(a.cause));
                }
                if a.external_initiated_event_id > 0 {
                    m.insert(
                        "externalInitiatedEventId".into(),
                        json!(a.external_initiated_event_id.to_string()),
                    );
                }
                if let Some(ref ex) = a.external_workflow_execution {
                    m.insert("externalWorkflowExecution".into(), pj_workflow_exec(ex));
                }
                if !a.identity.is_empty() {
                    m.insert("identity".into(), json!(a.identity));
                }
                e.insert(
                    "workflowExecutionCancelRequestedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionCanceledEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(ref det) = a.details {
                    m.insert("details".into(), pj_payloads(det));
                }
                e.insert(
                    "workflowExecutionCanceledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("newExecutionRunId".into(), json!(a.new_execution_run_id));
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                if let Some(ref tq) = a.task_queue {
                    m.insert("taskQueue".into(), pj_task_queue(tq));
                }
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if let Some(d) = a.workflow_run_timeout {
                    m.insert("workflowRunTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.workflow_task_timeout {
                    m.insert("workflowTaskTimeout".into(), pj_duration(d));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(d) = a.backoff_start_interval {
                    m.insert("backoffStartInterval".into(), pj_duration(d));
                }
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                if let Some(ref lcr) = a.last_completion_result {
                    m.insert("lastCompletionResult".into(), pj_payloads(lcr));
                }
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                if let Some(ref memo) = a.memo {
                    m.insert("memo".into(), pj_memo(memo));
                }
                if let Some(ref sa) = a.search_attributes {
                    m.insert("searchAttributes".into(), pj_search_attributes(sa));
                }
                e.insert(
                    "workflowExecutionContinuedAsNewEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a),
            ) => {
                let mut m = Map::new();
                m.insert("namespace".into(), json!(a.namespace));
                m.insert("workflowId".into(), json!(a.workflow_id));
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                if let Some(ref tq) = a.task_queue {
                    m.insert("taskQueue".into(), pj_task_queue(tq));
                }
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if let Some(d) = a.workflow_execution_timeout {
                    m.insert("workflowExecutionTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.workflow_run_timeout {
                    m.insert("workflowRunTimeout".into(), pj_duration(d));
                }
                if let Some(d) = a.workflow_task_timeout {
                    m.insert("workflowTaskTimeout".into(), pj_duration(d));
                }
                m.insert(
                    "parentClosePolicy".into(),
                    json!(parent_close_policy_enum_name(a.parent_close_policy)),
                );
                if !a.control.is_empty() {
                    m.insert("control".into(), json!(a.control));
                }
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                m.insert(
                    "workflowIdReusePolicy".into(),
                    json!(id_reuse_policy_enum_name(a.workflow_id_reuse_policy)),
                );
                if let Some(ref rp) = a.retry_policy {
                    m.insert("retryPolicy".into(), pj_retry_policy(rp));
                }
                if !a.cron_schedule.is_empty() {
                    m.insert("cronSchedule".into(), json!(a.cron_schedule));
                }
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                if let Some(ref memo) = a.memo {
                    m.insert("memo".into(), pj_memo(memo));
                }
                if let Some(ref sa) = a.search_attributes {
                    m.insert("searchAttributes".into(), pj_search_attributes(sa));
                }
                e.insert(
                    "startChildWorkflowExecutionInitiatedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                a,
            )) => {
                let mut m = Map::new();
                m.insert("namespace".into(), json!(a.namespace));
                m.insert("workflowId".into(), json!(a.workflow_id));
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert("cause".into(), json!(a.cause));
                m.insert("control".into(), json!(a.control));
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                e.insert(
                    "startChildWorkflowExecutionFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("namespace".into(), json!(a.namespace));
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                e.insert(
                    "childWorkflowExecutionStartedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref res) = a.result {
                    m.insert("result".into(), pj_payloads(res));
                }
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                e.insert(
                    "childWorkflowExecutionCompletedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref f) = a.failure {
                    m.insert("failure".into(), pj_failure(f));
                }
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                e.insert(
                    "childWorkflowExecutionFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionCanceledEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref det) = a.details {
                    m.insert("details".into(), pj_payloads(det));
                }
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                e.insert(
                    "childWorkflowExecutionCanceledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionTimedOutEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                m.insert(
                    "retryState".into(),
                    json!(retry_state_enum_name(a.retry_state)),
                );
                e.insert(
                    "childWorkflowExecutionTimedOutEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ChildWorkflowExecutionTerminatedEventAttributes(
                a,
            )) => {
                let mut m = Map::new();
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if let Some(ref wt) = a.workflow_type {
                    m.insert("workflowType".into(), json!({ "name": wt.name }));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert(
                    "startedEventId".into(),
                    json!(a.started_event_id.to_string()),
                );
                e.insert(
                    "childWorkflowExecutionTerminatedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
                    a,
                ),
            ) => {
                let mut m = Map::new();
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                if !a.control.is_empty() {
                    m.insert("control".into(), json!(a.control));
                }
                if a.child_workflow_only {
                    m.insert("childWorkflowOnly".into(), json!(true));
                }
                if !a.reason.is_empty() {
                    m.insert("reason".into(), json!(a.reason));
                }
                e.insert(
                    "requestCancelExternalWorkflowExecutionInitiatedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(
                    a,
                ),
            ) => {
                let mut m = Map::new();
                m.insert("cause".into(), json!(a.cause));
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert("control".into(), json!(a.control));
                e.insert(
                    "requestCancelExternalWorkflowExecutionFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::ExternalWorkflowExecutionCancelRequestedEventAttributes(
                    a,
                ),
            ) => {
                let mut m = Map::new();
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                e.insert(
                    "externalWorkflowExecutionCancelRequestedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                    a,
                ),
            ) => {
                let mut m = Map::new();
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                m.insert("signalName".into(), json!(a.signal_name));
                if let Some(ref inp) = a.input {
                    m.insert("input".into(), pj_payloads(inp));
                }
                if !a.control.is_empty() {
                    m.insert("control".into(), json!(a.control));
                }
                if a.child_workflow_only {
                    m.insert("childWorkflowOnly".into(), json!(true));
                }
                if let Some(ref hdr) = a.header {
                    m.insert("header".into(), pj_header(hdr));
                }
                e.insert(
                    "signalExternalWorkflowExecutionInitiatedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(
                history_event::Attributes::SignalExternalWorkflowExecutionFailedEventAttributes(a),
            ) => {
                let mut m = Map::new();
                m.insert("cause".into(), json!(a.cause));
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert("control".into(), json!(a.control));
                e.insert(
                    "signalExternalWorkflowExecutionFailedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::ExternalWorkflowExecutionSignaledEventAttributes(
                a,
            )) => {
                let mut m = Map::new();
                m.insert(
                    "initiatedEventId".into(),
                    json!(a.initiated_event_id.to_string()),
                );
                m.insert("namespace".into(), json!(a.namespace));
                if let Some(ref ex) = a.workflow_execution {
                    m.insert("workflowExecution".into(), pj_workflow_exec(ex));
                }
                m.insert("control".into(), json!(a.control));
                e.insert(
                    "externalWorkflowExecutionSignaledEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::UpsertWorkflowSearchAttributesEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(ref sa) = a.search_attributes {
                    m.insert("searchAttributes".into(), pj_search_attributes(sa));
                }
                e.insert(
                    "upsertWorkflowSearchAttributesEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowPropertiesModifiedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert(
                    "workflowTaskCompletedEventId".into(),
                    json!(a.workflow_task_completed_event_id.to_string()),
                );
                if let Some(ref memo) = a.upserted_memo {
                    m.insert("upsertedMemo".into(), pj_memo(memo));
                }
                e.insert(
                    "workflowPropertiesModifiedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                let mut m = Map::new();
                m.insert("protocolInstanceId".into(), json!(a.protocol_instance_id));
                m.insert(
                    "acceptedRequestMessageId".into(),
                    json!(a.accepted_request_message_id),
                );
                m.insert(
                    "acceptedRequestSequencingEventId".into(),
                    json!(a.accepted_request_sequencing_event_id.to_string()),
                );
                if let Some(ref req) = a.accepted_request {
                    let mut rm = Map::new();
                    if let Some(ref meta) = req.meta {
                        rm.insert(
                            "meta".into(),
                            json!({
                                "updateId": meta.update_id,
                                "identity": meta.identity,
                            }),
                        );
                    }
                    if let Some(ref inp) = req.input {
                        let mut im = Map::new();
                        if let Some(ref hdr) = inp.header {
                            im.insert("header".into(), pj_header(hdr));
                        }
                        im.insert("name".into(), json!(inp.name));
                        if let Some(ref args) = inp.args {
                            im.insert("args".into(), pj_payloads(args));
                        }
                        rm.insert("input".into(), Value::Object(im));
                    }
                    m.insert("acceptedRequest".into(), Value::Object(rm));
                }
                e.insert(
                    "workflowExecutionUpdateAcceptedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            Some(history_event::Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
                let mut m = Map::new();
                if let Some(ref meta) = a.meta {
                    m.insert(
                        "meta".into(),
                        json!({
                            "updateId": meta.update_id,
                            "identity": meta.identity,
                        }),
                    );
                }
                m.insert(
                    "acceptedEventId".into(),
                    json!(a.accepted_event_id.to_string()),
                );
                if let Some(ref out) = a.outcome {
                    let mut om = Map::new();
                    if let Some(succ) = out.success_ref() {
                        om.insert("success".into(), pj_payloads(succ));
                    } else if let Some(fail) = out.failure_ref() {
                        om.insert("failure".into(), pj_failure(fail));
                    }
                    m.insert("outcome".into(), Value::Object(om));
                }
                e.insert(
                    "workflowExecutionUpdateCompletedEventAttributes".into(),
                    Value::Object(m),
                );
            }
            _ => {}
        }

        events_out.push(Value::Object(e));
    }
    serde_json::to_string_pretty(&json!({ "events": events_out })).unwrap_or_else(|_| {
        "{\"events\":[]}".to_string()
    })
}

// ============================================================================
// Multi-Tenant HTTP Security & Namespace Enforcement
// ============================================================================

#[derive(Clone, Debug)]
struct UiCallerAuth {
    scope: AuthScope,
    credential: ActiveUiCredential,
    strict_tenant_ns: Option<String>,
    /// Explicit `X-Flux-Namespace` header supplied by caller (if any).
    header_namespace: Option<String>,
    /// Bearer API key to forward on local gRPC actions (`FluxTemporalClient`).
    grpc_bearer_key: Option<String>,
}

impl UiCallerAuth {
    /// Resolve effective namespace for read queries (`requested_ns` may be `"*"` for Admin).
    fn resolve_namespace(&self, requested_ns: Option<&str>) -> Result<String, (u16, String)> {
        let req_clean = requested_ns.map(str::trim).filter(|s| !s.is_empty());
        if let Some(ref locked) = self.strict_tenant_ns {
            if let Some(rn) = req_clean {
                if rn != "*" && rn != locked {
                    return Err((
                        403,
                        format!(
                            "forbidden: caller is strictly scoped to namespace '{locked}', access to '{rn}' denied"
                        ),
                    ));
                }
            }
            return Ok(locked.clone());
        }
        if let Some(ref hdr_ns) = self.header_namespace {
            if let Some(rn) = req_clean {
                if rn != "*" && rn != hdr_ns {
                    return Err((
                        403,
                        format!(
                            "forbidden: X-Flux-Namespace header is scoped to '{hdr_ns}', access to '{rn}' denied"
                        ),
                    ));
                }
                if rn == "*" {
                    return Ok(hdr_ns.clone());
                }
                return Ok(rn.to_string());
            }
            return Ok(hdr_ns.clone());
        }
        Ok(req_clean.unwrap_or("default").to_string())
    }

    /// Resolve a concrete target namespace for mutating actions (never returns `"*"`!).
    fn resolve_target_namespace(
        &self,
        requested_ns: Option<&str>,
    ) -> Result<String, (u16, String)> {
        let ns = self.resolve_namespace(requested_ns)?;
        if ns.is_empty() || ns == "*" {
            Ok("default".to_string())
        } else {
            Ok(ns)
        }
    }
}

fn parse_query_map(query: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for kv in query.split('&') {
        if kv.is_empty() {
            continue;
        }
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        if !k.is_empty() {
            out.insert(url_decode(k), url_decode(v));
        }
    }
    out
}

fn url_decode(raw: &str) -> String {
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

fn authenticate_ui_axum(
    method: &Method,
    headers: &AxumHeaderMap,
    query_params: &HashMap<String, String>,
    peer_ip: IpAddr,
    tenant_registry: &SingleNodeAuth,
    admin_api_key: Option<&str>,
) -> Result<UiCallerAuth, (u16, String)> {
    let header_ns = headers
        .get("x-flux-namespace")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != "*");

    // Build unified tonic HeaderMap (only permitting `?token=` fallback on safe GET/HEAD requests).
    let mut grpc_hdrs = tonic::codegen::http::HeaderMap::new();
    for (k, v) in headers {
        if let (Ok(tk), Ok(tv)) = (
            tonic::codegen::http::HeaderName::from_bytes(k.as_str().as_bytes()),
            tonic::codegen::http::HeaderValue::from_bytes(v.as_bytes()),
        ) {
            grpc_hdrs.append(tk, tv);
        }
    }
    let is_safe_method = matches!(*method, Method::GET | Method::HEAD);
    if !is_safe_method && query_params.get("token").is_some_and(|s| !s.trim().is_empty()) {
        return Err((
            400,
            "passing credentials in ?token= query parameter is prohibited on mutating requests; use Authorization: Bearer or POST /api/v1/ui/session".to_string(),
        ));
    }
    if is_safe_method
        && SingleNodeAuth::extract_bearer_token(&grpc_hdrs).is_none()
        && extract_cookie_value(&grpc_hdrs, UI_SESSION_COOKIE_NAME).is_none()
    {
        if let Some(qt) = query_params
            .get("token")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            if let Ok(hv) = tonic::codegen::http::HeaderValue::from_str(&format!("Bearer {qt}")) {
                grpc_hdrs.insert("authorization", hv);
            }
        }
    }

    let (scope, cred) = tenant_registry
        .authenticate_ui_http(&grpc_hdrs, admin_api_key)
        .map_err(|st| (401, st.message().to_string()))?;

    if matches!(cred, ActiveUiCredential::LoopbackDev)
        && !is_local_or_container_bridge_peer(peer_ip)
    {
        return Err((
            403,
            "unauthenticated UI access is restricted to loopback (127.0.0.1 / ::1); configure --api-key for remote access".to_string(),
        ));
    }

    match &scope {
        AuthScope::Admin { bearer_token } => {
            let eff_key = bearer_token
                .as_ref()
                .map(|b| b.to_string())
                .or_else(|| admin_api_key.map(str::to_string));
            Ok(UiCallerAuth {
                scope,
                credential: cred,
                strict_tenant_ns: None,
                header_namespace: header_ns,
                grpc_bearer_key: eff_key,
            })
        }
    }
}

// ============================================================================
// Leader-Forwarding Helpers for Deep Shard Inspections & gRPC Actions
// ============================================================================

fn normalize_grpc_endpoint(raw: &str) -> String {
    let replaced = raw.trim().replace("0.0.0.0", "127.0.0.1");
    if replaced.starts_with("http://") || replaced.starts_with("https://") {
        replaced
    } else {
        format!("http://{replaced}")
    }
}

async fn connect_grpc_client(
    local_grpc_url: &str,
    caller: &UiCallerAuth,
) -> Result<FluxTemporalClient, (u16, String)> {
    FluxTemporalClient::connect_pooled(normalize_grpc_endpoint(local_grpc_url))
        .await
        .map(|c| c.with_api_key(caller.grpc_bearer_key.clone()))
        .map_err(|e| (503, format!("local gRPC unavailable: {e}")))
}

fn route_shard_idx(shards_len: usize, namespace: &str, workflow_id: &str) -> usize {
    if shards_len <= 1 {
        return 0;
    }
    let root_id = crate::grpc_server::hash_ns_workflow_root(namespace, workflow_id);
    (root_id as usize) % shards_len
}

pub(crate) async fn call_shard_ui_inspect(
    shards: &[ShardEdgeHandle],
    shard_idx: usize,
    req: InternalUiInspectRequest,
) -> Result<InternalUiInspectResponse, Status> {
    let s = shards
        .get(shard_idx)
        .ok_or_else(|| Status::not_found("shard index out of range"))?;
    if !s.is_clustered() || s.is_leader() {
        return s.execute_ui_inspect_local(req).await;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_millis(2500);
    let mut last_err = Status::unavailable("no active shard leader");
    loop {
        if s.is_leader() {
            return s.execute_ui_inspect_local(req).await;
        }
        if let Some(leader_url) = s.known_leader_addr().filter(|u| !u.is_empty()) {
            let norm_leader = normalize_grpc_endpoint(&leader_url);
            match FluxTemporalClient::connect_pooled(norm_leader.clone()).await {
                Ok(mut cli) => {
                    let req_bytes =
                        serde_json::to_vec(&req).map_err(|e| Status::internal(e.to_string()))?;
                    match cli
                        .call_internal_ui_shard_inspect(
                            shard_idx,
                            Payload {
                                metadata: HashMap::new(),
                                data: req_bytes,
                                ..Default::default()
                            },
                            current_cluster_forward_secret(),
                        )
                        .await
                    {
                        Ok(resp_pl) => {
                            return serde_json::from_slice::<InternalUiInspectResponse>(
                                &resp_pl.data,
                            )
                            .map_err(|e| Status::internal(format!("decode inspect resp: {e}")));
                        }
                        Err(e) => {
                            if e.code() == tonic::Code::Unavailable {
                                s.clear_stale_leader_addr(&leader_url);
                            } else {
                                return Err(e);
                            }
                            last_err = e;
                        }
                    }
                }
                Err(e) => {
                    s.clear_stale_leader_addr(&leader_url);
                    last_err = Status::unavailable(format!("leader connect failed: {e}"));
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(last_err);
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn tonic_status_to_http(st: Status) -> (u16, String) {
    let code = match st.code() {
        tonic::Code::InvalidArgument => 400,
        tonic::Code::Unauthenticated => 401,
        tonic::Code::PermissionDenied => 403,
        tonic::Code::NotFound => 404,
        tonic::Code::AlreadyExists => 409,
        tonic::Code::FailedPrecondition => 412,
        tonic::Code::ResourceExhausted => 429,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => 503,
        _ => 500,
    };
    (code, st.message().to_string())
}

// ============================================================================
// Native Axum Response Builders & Top-Level `/api/v1/ui/*` Router Entry Point
// ============================================================================

fn build_bytes_response(
    status_code: u16,
    content_type: &str,
    extra_header: Option<(header::HeaderName, String)>,
    body: Vec<u8>,
) -> Response {
    let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = status;
    if let Ok(ct) = HeaderValue::from_str(content_type) {
        resp.headers_mut().insert(header::CONTENT_TYPE, ct);
    }
    if let Some((hn, hv_str)) = extra_header {
        if let Ok(hv) = HeaderValue::from_str(&hv_str) {
            resp.headers_mut().insert(hn, hv);
        }
    }
    resp
}

fn json_error_response(status_code: u16, msg: &str) -> Response {
    let body = serde_json::to_vec(&json!({
        "ok": false,
        "error": msg,
    }))
    .unwrap_or_else(|_| b"{\"ok\":false,\"error\":\"internal error\"}".to_vec());
    build_bytes_response(status_code, "application/json; charset=utf-8", None, body)
}

fn json_value_response<T: Serialize>(status_code: u16, val: &T) -> Response {
    match serde_json::to_vec(val) {
        Ok(bytes) => {
            build_bytes_response(status_code, "application/json; charset=utf-8", None, bytes)
        }
        Err(e) => json_error_response(500, &format!("JSON serialization error: {e}")),
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn handle_ui_http_request(
    peer_ip: IpAddr,
    method: Method,
    path: &str,
    query: &str,
    headers: &AxumHeaderMap,
    body_bytes: &[u8],
    shards: Arc<Vec<ShardEdgeHandle>>,
    tenant_registry: SingleNodeAuth,
    local_grpc_url: Arc<String>,
    admin_api_key: Arc<Option<String>>,
    obs: EdgeObservabilityState,
) -> Response {
    if method == Method::OPTIONS {
        return build_bytes_response(204, "text/plain; charset=utf-8", None, Vec::new());
    }

    let qparams = parse_query_map(query);

    // ------------------------------------------------------------------------
    // 0. `HttpOnly; SameSite=Strict` UI Session Issuance & Logout (`claude 1.8`, `codex 32`)
    // ------------------------------------------------------------------------
    if path == "/api/v1/ui/session" {
        let is_https = headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|p| p.trim().eq_ignore_ascii_case("https"));
        let secure_attr = if is_https { "; Secure" } else { "" };

        if method == Method::DELETE {
            let mut grpc_hdrs = tonic::codegen::http::HeaderMap::new();
            if let Some(c) = headers.get(header::COOKIE) {
                if let Ok(hv) = tonic::codegen::http::HeaderValue::from_bytes(c.as_bytes()) {
                    grpc_hdrs.insert("cookie", hv);
                }
            }
            if let Some(tok) = extract_cookie_value(&grpc_hdrs, UI_SESSION_COOKIE_NAME) {
                tenant_registry.revoke_ui_session(tok);
            }
            let clear_cookie = format!(
                "{UI_SESSION_COOKIE_NAME}=; Path=/api/v1/ui; HttpOnly; SameSite=Strict; Max-Age=0{secure_attr}"
            );
            let body = serde_json::to_vec(&json!({ "ok": true })).unwrap_or_default();
            return build_bytes_response(
                200,
                "application/json; charset=utf-8",
                Some((header::SET_COOKIE, clear_cookie)),
                body,
            );
        }

        if method == Method::POST {
            let mut merged_headers = headers.clone();
            if !merged_headers.contains_key(header::AUTHORIZATION) && !body_bytes.is_empty() {
                if let Ok(body_json) = serde_json::from_slice::<Value>(body_bytes) {
                    if let Some(k) = body_json
                        .get("api_key")
                        .or_else(|| body_json.get("token"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {k}")) {
                            merged_headers.insert(header::AUTHORIZATION, hv);
                        }
                    }
                }
            }
            let caller = match authenticate_ui_axum(
                &Method::POST,
                &merged_headers,
                &HashMap::new(),
                peer_ip,
                &tenant_registry,
                (*admin_api_key).as_deref(),
            ) {
                Ok(c) => c,
                Err((code, msg)) => return json_error_response(code, &msg),
            };
            let sess_tok = tenant_registry.issue_ui_session(&caller.scope);
            let set_cookie = format!(
                "{UI_SESSION_COOKIE_NAME}={sess_tok}; Path=/api/v1/ui; HttpOnly; SameSite=Strict; Max-Age=43200{secure_attr}"
            );
            let body = serde_json::to_vec(&json!({
                "ok": true,
                "namespace": caller.strict_tenant_ns.as_deref().unwrap_or("*"),
            }))
            .unwrap_or_default();
            return build_bytes_response(
                200,
                "application/json; charset=utf-8",
                Some((header::SET_COOKIE, set_cookie)),
                body,
            );
        }
        return json_error_response(405, "method not allowed");
    }

    let caller = match authenticate_ui_axum(
        &method,
        headers,
        &qparams,
        peer_ip,
        &tenant_registry,
        (*admin_api_key).as_deref(),
    ) {
        Ok(c) => c,
        Err((code, msg)) => return json_error_response(code, &msg),
    };

    let http_method = method.as_str();

    // ------------------------------------------------------------------------
    // 1. Live SSE Stream: `GET /api/v1/ui/stream`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/stream" {
        let stream_ns_filter: Option<String> = if let Some(ref locked) = caller.strict_tenant_ns {
            if let Some(qns) = qparams
                .get("namespace")
                .filter(|s| !s.is_empty() && *s != "*")
            {
                if qns != locked {
                    return json_error_response(
                        403,
                        &format!("forbidden: stream scoped to '{locked}'"),
                    );
                }
            }
            Some(locked.clone())
        } else if let Some(ref hns) = caller.header_namespace {
            if let Some(qns) = qparams
                .get("namespace")
                .filter(|s| !s.is_empty() && *s != "*")
            {
                if qns != hns {
                    return json_error_response(
                        403,
                        &format!("forbidden: X-Flux-Namespace scoped to '{hns}'"),
                    );
                }
            }
            Some(hns.clone())
        } else {
            qparams
                .get("namespace")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty() && s != "*")
        };

        static ACTIVE_SSE_STREAMS: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(0);
        struct SseStreamPermit;
        impl Drop for SseStreamPermit {
            fn drop(&mut self) {
                ACTIVE_SSE_STREAMS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let prev_sse = ACTIVE_SSE_STREAMS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if prev_sse >= 64 {
            ACTIVE_SSE_STREAMS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            return json_error_response(503, "maximum concurrent SSE streams (64) reached");
        }
        let sse_permit = SseStreamPermit;

        let is_strict_tenant = caller.strict_tenant_ns.is_some();
        let active_cred = caller.credential.clone();
        let reg_for_stream = tenant_registry.clone();
        let mut rx = obs.visibility.subscribe_sse();
        let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<SseEvent, Infallible>>(64);

        let hello = json!({
            "kind": "hello",
            "namespace": stream_ns_filter.clone().unwrap_or_else(|| "*".to_string()),
            "timestamp_ms": vis_now_ms(),
        });
        let _ = sse_tx
            .send(Ok(SseEvent::default().event("hello").data(hello.to_string())))
            .await;

        tokio::spawn(async move {
            let _hold_permit = sse_permit;
            let mut keepalive = tokio::time::interval(Duration::from_secs(1));
            keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let _ = keepalive.tick().await;
            let mut tick_count = 0u64;

            loop {
                tokio::select! {
                    _ = sse_tx.closed() => break,
                    _ = keepalive.tick() => {
                        tick_count = tick_count.wrapping_add(1);
                        // Re-verify active key / session revocation every 1s (`claude 1.8`, `codex 32`)!
                        if !reg_for_stream.is_ui_credential_valid(&active_cred) {
                            let _ = sse_tx.send(Ok(SseEvent::default().event("revoked").data("{\"kind\":\"auth_revoked\"}"))).await;
                            break;
                        }
                        if tick_count.is_multiple_of(2)
                            && sse_tx.send(Ok(SseEvent::default().comment("keepalive"))).await.is_err()
                        {
                            break;
                        }
                    }
                    msg = rx.recv() => {
                        if !reg_for_stream.is_ui_credential_valid(&active_cred) {
                            break;
                        }
                        match msg {
                            Ok(json_str) => {
                                if let Some(ref req_ns) = stream_ns_filter {
                                    let allowed = match serde_json::from_str::<Value>(&json_str) {
                                        Ok(v) => match v.get("namespace").and_then(|x| x.as_str()) {
                                            Some(ev_ns) if ev_ns == req_ns => true,
                                            Some(ev_ns) if ev_ns.is_empty() && !is_strict_tenant => true,
                                            None if !is_strict_tenant => true,
                                            _ => false,
                                        },
                                        Err(_) => false,
                                    };
                                    if !allowed {
                                        continue;
                                    }
                                }
                                if sse_tx.send(Ok(SseEvent::default().data(json_str))).await.is_err() {
                                    break;
                                }
                            }
                            Err(RecvError::Lagged(skipped)) => {
                                let resync = json!({
                                    "kind": "resync_required",
                                    "skipped": skipped,
                                    "timestamp_ms": vis_now_ms(),
                                });
                                if sse_tx.send(Ok(SseEvent::default().data(resync.to_string()))).await.is_err() {
                                    break;
                                }
                            }
                            Err(RecvError::Closed) => break,
                        }
                    }
                }
            }
        });

        let mut resp = Sse::new(ReceiverStream::new(sse_rx)).into_response();
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache, no-transform"),
        );
        resp.headers_mut().insert(
            header::HeaderName::from_static("x-accel-buffering"),
            HeaderValue::from_static("no"),
        );
        return resp;
    }

    // ------------------------------------------------------------------------
    // 2. Off-Core Executions List: `GET /api/v1/ui/executions` (`0.00 µs` ShardCore tax!)
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/executions" {
        let q_ns_raw = qparams.get("namespace").map(String::as_str);
        let eff_ns = match caller.resolve_namespace(q_ns_raw) {
            Ok(ns) => ns,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let include_branches = qparams
            .get("include_branches")
            .map(|v| !matches!(v.trim(), "0" | "false" | "FALSE"))
            .unwrap_or(true);
        let limit = match qparams.get("limit") {
            Some(raw) => match raw.trim().parse::<usize>() {
                Ok(n) if n > 0 => n.clamp(1, 250),
                _ => {
                    return json_error_response(400, "limit must be a positive integer");
                }
            },
            None => 100,
        };
        let offset = qparams
            .get("offset")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);

        let vq = VisibilityQuery {
            namespace: eff_ns,
            status: qparams.get("status").cloned().unwrap_or_default(),
            workflow_type: qparams.get("workflow_type").cloned().unwrap_or_default(),
            task_queue: qparams.get("task_queue").cloned().unwrap_or_default(),
            include_branches,
            search: qparams.get("search").cloned().unwrap_or_default(),
            sql_query: qparams.get("query").cloned().unwrap_or_default(),
            limit,
            offset,
        };

        let enforced_ns_for_list = if caller.strict_tenant_ns.is_some() {
            caller.strict_tenant_ns.as_deref()
        } else if q_ns_raw.is_none_or(|s| s.trim().is_empty() || s.trim() == "*")
            && caller.header_namespace.is_some()
        {
            caller.header_namespace.as_deref()
        } else {
            None
        };

        let mut extra_ns = tenant_registry.list_namespaces();
        if let Ok(g) = obs.registered_namespaces.lock() {
            for n in g.iter() {
                extra_ns.push(n.clone());
            }
        }
        let page_tok_owned = qparams.get("next_page_token").cloned();
        let enforced_owned = enforced_ns_for_list.map(str::to_string);
        let vis_clone = obs.visibility.clone();
        let resp = match tokio::task::spawn_blocking(move || {
            vis_clone.query_with_token(
                &vq,
                page_tok_owned.as_deref(),
                enforced_owned.as_deref(),
                &extra_ns,
            )
        })
        .await
        {
            Ok(r) => r,
            Err(e) => return json_error_response(500, &format!("visibility query task failed: {e}")),
        };
        let status_code = if resp.ok { 200 } else { 400 };
        return json_value_response(status_code, &resp);
    }

    // ------------------------------------------------------------------------
    // 3. Deep Single-Execution Inspector: `GET /api/v1/ui/execution`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/execution" {
        let ns = match caller.resolve_target_namespace(qparams.get("namespace").map(String::as_str))
        {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let wf_id = qparams.get("workflow_id").cloned().unwrap_or_default();
        if wf_id.is_empty() {
            return json_error_response(400, "missing workflow_id");
        }
        let run_id = qparams
            .get("run_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let shard_idx = route_shard_idx(shards.len(), &ns, &wf_id);

        let snap = match call_shard_ui_inspect(
            &shards,
            shard_idx,
            InternalUiInspectRequest::ExecutionDeep {
                namespace: ns,
                workflow_id: wf_id,
                run_id,
            },
        )
        .await
        {
            Ok(InternalUiInspectResponse::ExecutionDeep { snap }) => *snap,
            Ok(_) => return json_error_response(500, "unexpected shard inspect response"),
            Err(st) => {
                let (c, m) = tonic_status_to_http(st);
                return json_error_response(c, &m);
            }
        };

        let history = History::decode(snap.history_prost_bytes.as_slice()).unwrap_or_default();
        let now = vis_now_ms();
        let why_waiting = compute_why_waiting_banner(&snap, &obs.poller_registry, now);
        let (
            events,
            timeline,
            input_preview,
            input_payloads,
            result_preview,
            result_payloads,
            failure,
        ) = build_events_and_waterfall(&history, &snap, now);

        let mut summary = snap.summary.clone();
        if summary.waiting_summary.is_empty() {
            summary.waiting_summary = why_waiting.headline.clone();
        }
        let detail = ExecutionDetailResponse {
            ok: true,
            execution: ExecutionDetailInfo {
                summary,
                first_execution_run_id: snap.first_execution_run_id,
                continued_execution_run_id: snap.continued_execution_run_id,
                next_execution_run_id: snap.next_execution_run_id,
                workflow_execution_timeout_ms: snap.workflow_execution_timeout_ms,
                workflow_run_timeout_ms: snap.workflow_run_timeout_ms,
                workflow_task_timeout_ms: snap.workflow_task_timeout_ms,
                input_preview,
                input_payloads,
                result_preview,
                result_payloads,
                failure,
            },
            why_waiting,
            pending_activities: snap.pending_activities,
            active_timers: snap.active_timers,
            active_children: snap.active_children,
            timeline,
            events,
            cas_stats: CasStatsInfo {
                unique_cas_blobs: snap.unique_cas_blobs,
                total_cas_bytes: snap.total_cas_bytes,
                inline_bytes: snap.inline_bytes,
            },
        };
        return json_value_response(200, &detail);
    }

    // ------------------------------------------------------------------------
    // 4. Canonical Temporal ProtoJSON Export: `GET /api/v1/ui/execution/replay.json`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/execution/replay.json" {
        let ns = match caller.resolve_target_namespace(qparams.get("namespace").map(String::as_str))
        {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let wf_id = qparams.get("workflow_id").cloned().unwrap_or_default();
        if wf_id.is_empty() {
            return json_error_response(400, "missing workflow_id");
        }
        let run_id = qparams
            .get("run_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        let mut cli = match connect_grpc_client(&local_grpc_url, &caller).await {
            Ok(c) => c,
            Err((c, m)) => return json_error_response(c, &m),
        };

        let mut all_events: Vec<HistoryEvent> = Vec::new();
        let mut page_tok: Vec<u8> = Vec::new();
        loop {
            match cli
                .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                    namespace: ns.clone(),
                    execution: Some(WorkflowExecution {
                        workflow_id: wf_id.clone(),
                        run_id: run_id.clone(),
                    }),
                    maximum_page_size: 1000,
                    next_page_token: page_tok.clone(),
                    wait_new_event: false,
                    history_event_filter_type: HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
                    ..Default::default()
                })
                .await
            {
                Ok(resp) => {
                    if let Some(h) = resp.history {
                        all_events.extend(h.events);
                    }
                    if resp.next_page_token.is_empty()
                        || resp.next_page_token == FLUX_PREVIEW_PAGE_TOKEN
                    {
                        break;
                    }
                    page_tok = resp.next_page_token;
                }
                Err(st) => {
                    if st.code() == tonic::Code::NotFound && st.message().contains("archived") {
                        return json_error_response(409, st.message());
                    }
                    let (c, m) = tonic_status_to_http(st);
                    return json_error_response(c, &m);
                }
            }
        }

        let proto_json = serialize_history_protojson(&History { events: all_events });
        let safe_wf: String = wf_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let disp = format!("attachment; filename=\"{safe_wf}-replay.json\"");
        return build_bytes_response(
            200,
            "application/json; charset=utf-8",
            Some((header::CONTENT_DISPOSITION, disp)),
            proto_json.into_bytes(),
        );
    }

    // ------------------------------------------------------------------------
    // 5. Lazy CAS / Event Payload Resolver: `GET /api/v1/ui/payload`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/payload" {
        let ns = match caller.resolve_target_namespace(qparams.get("namespace").map(String::as_str))
        {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let wf_id = qparams.get("workflow_id").cloned().unwrap_or_default();
        let run_id = qparams
            .get("run_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let event_id = qparams
            .get("event_id")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let download = qparams
            .get("download")
            .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE"));

        if wf_id.is_empty() || event_id <= 0 {
            return json_error_response(400, "workflow_id and positive event_id are required");
        }

        let shard_idx = route_shard_idx(shards.len(), &ns, &wf_id);
        let payloads = match call_shard_ui_inspect(
            &shards,
            shard_idx,
            InternalUiInspectRequest::EventPayload {
                namespace: ns,
                workflow_id: wf_id.clone(),
                run_id,
                event_id,
            },
        )
        .await
        {
            Ok(InternalUiInspectResponse::EventPayload {
                payloads_prost_bytes,
            }) => Payloads::decode(payloads_prost_bytes.as_slice()).unwrap_or_default(),
            Ok(_) => return json_error_response(500, "unexpected payload inspect response"),
            Err(st) => {
                let (c, m) = tonic_status_to_http(st);
                return json_error_response(c, &m);
            }
        };

        if download {
            let first = payloads.payloads.first().cloned().unwrap_or_default();
            let (mime, _, ext) = detect_payload_mime_and_kind(&first);
            let safe_wf: String = wf_id
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let disp = format!("attachment; filename=\"{safe_wf}-event-{event_id}.{ext}\"");
            return build_bytes_response(
                200,
                mime,
                Some((header::CONTENT_DISPOSITION, disp)),
                first.data,
            );
        }

        let (enc_items, preview, total_bytes, _) = payloads_to_encoded_vec(Some(&payloads), true);
        let content_kind = payloads
            .payloads
            .first()
            .map(|p| detect_payload_mime_and_kind(p).1)
            .unwrap_or("empty");
        let text_preview = payloads
            .payloads
            .first()
            .map(|p| preview_single_payload_bytes(p, 4096))
            .unwrap_or(preview);

        return json_value_response(
            200,
            &json!({
                "ok": true,
                "event_id": event_id,
                "byte_len": total_bytes,
                "content_kind": content_kind,
                "text_preview": text_preview,
                "payloads": enc_items,
            }),
        );
    }

    // ------------------------------------------------------------------------
    // 6. CoW Merkle-DAG Inspector: `GET /api/v1/ui/dag`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/dag" {
        let ns = match caller.resolve_target_namespace(qparams.get("namespace").map(String::as_str))
        {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let raw_wf_id = qparams.get("workflow_id").cloned().unwrap_or_default();
        if raw_wf_id.is_empty() {
            return json_error_response(400, "missing workflow_id");
        }
        let run_id = qparams
            .get("run_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let shard_idx = route_shard_idx(shards.len(), &ns, &raw_wf_id);

        return match call_shard_ui_inspect(
            &shards,
            shard_idx,
            InternalUiInspectRequest::ForkDag {
                namespace: ns,
                workflow_id: raw_wf_id,
                run_id,
            },
        )
        .await
        {
            Ok(InternalUiInspectResponse::ForkDag { dag }) => json_value_response(200, &*dag),
            Ok(_) => json_error_response(500, "unexpected DAG inspect response"),
            Err(st) => {
                let (c, m) = tonic_status_to_http(st);
                json_error_response(c, &m)
            }
        };
    }

    // ------------------------------------------------------------------------
    // 7. Task Queues & Connected Pollers: `GET /api/v1/ui/task-queues`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/task-queues" {
        let q_ns = qparams.get("namespace").map(String::as_str);
        let ns_filter_opt: Option<String> = if caller.strict_tenant_ns.is_some()
            || caller.header_namespace.is_some()
            || q_ns.is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
        {
            match caller.resolve_namespace(q_ns) {
                Ok(n) => Some(n),
                Err((c, m)) => return json_error_response(c, &m),
            }
        } else {
            None
        };

        let now = vis_now_ms();
        let cutoff = now.saturating_sub(60_000);
        let mut by_key: BTreeMap<(String, String), TaskQueueSummaryItem> = BTreeMap::new();

        for idx in 0..shards.len() {
            if let Ok(InternalUiInspectResponse::TimersAndQueues { queues, .. }) =
                call_shard_ui_inspect(
                    &shards,
                    idx,
                    InternalUiInspectRequest::TimersAndQueues {
                        namespace_filter: ns_filter_opt.clone(),
                    },
                )
                .await
            {
                for sq in queues {
                    if let Some(ref nf) = ns_filter_opt {
                        if &sq.namespace != nf {
                            continue;
                        }
                    }
                    let entry = by_key
                        .entry((sq.namespace.clone(), sq.task_queue.clone()))
                        .or_insert_with(|| TaskQueueSummaryItem {
                            namespace: sq.namespace,
                            task_queue: sq.task_queue,
                            is_sticky: false,
                            normal_queue_name: None,
                            workflow_pollers: Vec::new(),
                            activity_pollers: Vec::new(),
                            running_workflows: 0,
                            queued_workflow_tasks: 0,
                            queued_activity_tasks: 0,
                            in_flight_activities: 0,
                        });
                    entry.running_workflows += sq.running_workflows;
                    entry.queued_workflow_tasks += sq.queued_workflow_tasks;
                    entry.queued_activity_tasks += sq.queued_activity_tasks;
                    entry.in_flight_activities += sq.in_flight_activities;
                }
            }
        }

        let sticky_snapshot: HashMap<(String, String), String> = obs
            .sticky_tq_map
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();

        if let Ok(reg) = obs.poller_registry.lock() {
            for ((ns, tq, tq_type), ident_map) in reg.iter() {
                if let Some(ref nf) = ns_filter_opt {
                    if ns != nf {
                        continue;
                    }
                }
                let active_pollers: Vec<TaskQueuePollerItem> = ident_map
                    .iter()
                    .filter(|(_, &ts)| ts >= cutoff)
                    .map(|(ident, &ts)| TaskQueuePollerItem {
                        identity: ident.clone(),
                        last_access_ms: ts,
                        age_ms: now.saturating_sub(ts),
                    })
                    .collect();
                if active_pollers.is_empty() && !by_key.contains_key(&(ns.clone(), tq.clone())) {
                    continue;
                }
                let normal_opt = sticky_snapshot.get(&(ns.clone(), tq.clone())).cloned();
                let entry = by_key
                    .entry((ns.clone(), tq.clone()))
                    .or_insert_with(|| TaskQueueSummaryItem {
                        namespace: ns.clone(),
                        task_queue: tq.clone(),
                        is_sticky: normal_opt.is_some(),
                        normal_queue_name: normal_opt.clone(),
                        workflow_pollers: Vec::new(),
                        activity_pollers: Vec::new(),
                        running_workflows: 0,
                        queued_workflow_tasks: 0,
                        queued_activity_tasks: 0,
                        in_flight_activities: 0,
                    });
                if let Some(norm) = normal_opt {
                    entry.is_sticky = true;
                    entry.normal_queue_name = Some(norm);
                }
                if *tq_type == 2 {
                    entry.activity_pollers = active_pollers;
                    entry.activity_pollers.sort_by_key(|p| p.age_ms);
                } else {
                    entry.workflow_pollers = active_pollers;
                    entry.workflow_pollers.sort_by_key(|p| p.age_ms);
                }
            }
        }

        let mut queues: Vec<TaskQueueSummaryItem> = by_key.into_values().collect();
        queues.sort_by(|a, b| {
            a.is_sticky
                .cmp(&b.is_sticky)
                .then_with(|| b.running_workflows.cmp(&a.running_workflows))
                .then_with(|| a.task_queue.cmp(&b.task_queue))
        });
        return json_value_response(200, &TaskQueuesResponse { ok: true, queues });
    }

    // ------------------------------------------------------------------------
    // 8. Schedules + Cluster-Wide Active Timers: `/api/v1/ui/schedules*`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/schedules" {
        let q_ns = qparams.get("namespace").map(String::as_str);
        let ns_filter_opt: Option<String> = if caller.strict_tenant_ns.is_some()
            || caller.header_namespace.is_some()
            || q_ns.is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
        {
            match caller.resolve_namespace(q_ns) {
                Ok(n) => Some(n),
                Err((c, m)) => return json_error_response(c, &m),
            }
        } else {
            None
        };

        let schedules = obs.schedules.list(ns_filter_opt.as_deref());
        let mut active_timers = Vec::new();
        for idx in 0..shards.len() {
            if let Ok(InternalUiInspectResponse::TimersAndQueues { mut timers, .. }) =
                call_shard_ui_inspect(
                    &shards,
                    idx,
                    InternalUiInspectRequest::TimersAndQueues {
                        namespace_filter: ns_filter_opt.clone(),
                    },
                )
                .await
            {
                active_timers.append(&mut timers);
            }
        }
        active_timers.sort_by_key(|t| t.fire_at_ms);
        return json_value_response(
            200,
            &SchedulesResponse {
                ok: true,
                schedules,
                active_timers,
            },
        );
    }

    if path.starts_with("/api/v1/ui/schedules") && matches!(http_method, "POST" | "DELETE") {
        let body_json: Value = if body_bytes.is_empty() {
            json!({})
        } else {
            match serde_json::from_slice(body_bytes) {
                Ok(v) => v,
                Err(e) => return json_error_response(400, &format!("invalid JSON body: {e}")),
            }
        };
        let body_ns = body_json
            .get("namespace")
            .and_then(|v| v.as_str())
            .or_else(|| qparams.get("namespace").map(String::as_str));
        let eff_ns = match caller.resolve_target_namespace(body_ns) {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };

        return match (http_method, path) {
            ("POST", "/api/v1/ui/schedules") => {
                let mut input: CreateScheduleInput = match serde_json::from_value(body_json) {
                    Ok(inp) => inp,
                    Err(e) => {
                        return json_error_response(400, &format!("invalid schedule payload: {e}"));
                    }
                };
                input.namespace = eff_ns;
                match obs.schedules.create_with_scope(input, &caller.scope).await {
                    Ok(item) => json_value_response(200, &json!({ "ok": true, "schedule": item })),
                    Err(e) => json_error_response(400, &e),
                }
            }
            ("POST", "/api/v1/ui/schedules/pause") => {
                let sid = body_json
                    .get("schedule_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                match obs.schedules.set_paused_clustered(&eff_ns, sid, true).await {
                    Ok(item) => json_value_response(200, &json!({ "ok": true, "schedule": item })),
                    Err(e) => json_error_response(404, &e),
                }
            }
            ("POST", "/api/v1/ui/schedules/unpause") => {
                let sid = body_json
                    .get("schedule_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                match obs
                    .schedules
                    .set_paused_clustered(&eff_ns, sid, false)
                    .await
                {
                    Ok(item) => json_value_response(200, &json!({ "ok": true, "schedule": item })),
                    Err(e) => json_error_response(404, &e),
                }
            }
            ("POST", "/api/v1/ui/schedules/trigger") => {
                let sid = body_json
                    .get("schedule_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                match obs.schedules.trigger_now(&eff_ns, sid).await {
                    Ok((sched, rec)) => json_value_response(
                        200,
                        &json!({
                            "ok": true,
                            "workflow_id": rec.workflow_id,
                            "run_id": rec.run_id,
                            "schedule": sched,
                            "run": rec,
                        }),
                    ),
                    Err(e) => json_error_response(400, &e),
                }
            }
            ("POST", "/api/v1/ui/schedules/delete") | ("DELETE", "/api/v1/ui/schedules") => {
                let sid = body_json
                    .get("schedule_id")
                    .and_then(|v| v.as_str())
                    .or_else(|| qparams.get("schedule_id").map(String::as_str))
                    .unwrap_or("");
                match obs.schedules.delete_clustered(&eff_ns, sid).await {
                    Ok(deleted) => {
                        json_value_response(200, &json!({ "ok": true, "deleted": deleted }))
                    }
                    Err(e) => json_error_response(500, &e),
                }
            }
            _ => json_error_response(404, "unknown schedule endpoint"),
        };
    }

    // ------------------------------------------------------------------------
    // 9. Cluster & Storage Telemetry: `GET /api/v1/ui/cluster`
    // ------------------------------------------------------------------------
    if method == Method::GET && path == "/api/v1/ui/cluster" {
        let tenant_ns_filter = caller.strict_tenant_ns.clone();
        let is_tenant_scoped = tenant_ns_filter.is_some();
        let mut shard_items = Vec::with_capacity(shards.len());
        let mut leaders_count = 0usize;
        for s in shards.iter() {
            if let Ok(snap) = s
                .inspect_shard_for_namespace(false, tenant_ns_filter.clone(), 0)
                .await
            {
                if snap.is_leader {
                    leaders_count += 1;
                }
                let leader_addr = if is_tenant_scoped {
                    String::new()
                } else if snap.is_leader {
                    (*local_grpc_url).clone()
                } else {
                    s.known_leader_addr().unwrap_or_default()
                };
                shard_items.push(ShardClusterItem {
                    shard_id: snap.shard_id,
                    replica_id: snap.replica_id,
                    role: snap.role,
                    is_leader: snap.is_leader,
                    leader_addr,
                    consensus_term: snap.consensus_term,
                    wal_segment_epoch: snap.wal_segment_epoch,
                    wal_base_lsn: if is_tenant_scoped { 0 } else { snap.wal_base_lsn },
                    wal_next_lsn: if is_tenant_scoped { 0 } else { snap.wal_next_lsn },
                    quorum_committed_lsn: if is_tenant_scoped {
                        0
                    } else {
                        snap.quorum_committed_lsn
                    },
                    hot_executions: snap.hot_executions,
                    hot_executions_capacity: snap.hot_executions_capacity,
                    cold_sleeping_executions: snap.cold_sleeping_executions,
                    terminal_lru_executions: snap.terminal_lru_executions,
                    archived_evictions_total: if is_tenant_scoped {
                        0
                    } else {
                        snap.archived_evictions_total
                    },
                    dag_live_chunks: if is_tenant_scoped {
                        0
                    } else {
                        snap.dag_live_chunks
                    },
                    dag_chunks_capacity: snap.dag_chunks_capacity,
                    dag_live_steps: snap.dag_live_steps,
                    dag_steps_capacity: snap.dag_steps_capacity,
                    cas_unique_blobs: if is_tenant_scoped {
                        0
                    } else {
                        snap.cas_unique_blobs
                    },
                    cas_dedup_hits: if is_tenant_scoped {
                        0
                    } else {
                        snap.cas_dedup_hits
                    },
                    cas_bytes_written: if is_tenant_scoped {
                        0
                    } else {
                        snap.cas_bytes_written
                    },
                    cas_wraps_total: if is_tenant_scoped {
                        0
                    } else {
                        snap.cas_wraps_total
                    },
                    meta_roots: snap.meta_roots,
                    meta_journal_bytes: if is_tenant_scoped {
                        0
                    } else {
                        snap.meta_journal_bytes
                    },
                });
            }
        }
        let visibility_indexed_runs = if let Some(ref tns) = tenant_ns_filter {
            obs.visibility.indexed_runs_count_for_namespace(tns)
        } else {
            obs.visibility.indexed_runs_count()
        };
        let visibility_pending_events = if is_tenant_scoped {
            0
        } else {
            obs.visibility.pending_events_count()
        };
        let resp = ClusterStatusResponse {
            ok: true,
            version: "1.26.0-flux".to_string(),
            shards_count: shard_items.len(),
            leaders_count,
            visibility_indexed_runs,
            visibility_pending_events,
            shards: shard_items,
        };
        return json_value_response(200, &resp);
    }

    // ------------------------------------------------------------------------
    // 10. Live Workflow Actions: `POST /api/v1/ui/actions/*`
    // ------------------------------------------------------------------------
    if method == Method::POST && path.starts_with("/api/v1/ui/actions/") {
        let body: Value = if body_bytes.is_empty() {
            json!({})
        } else {
            match serde_json::from_slice(body_bytes) {
                Ok(v) => v,
                Err(e) => return json_error_response(400, &format!("invalid JSON body: {e}")),
            }
        };
        let req_ns = body
            .get("namespace")
            .and_then(|v| v.as_str())
            .or_else(|| qparams.get("namespace").map(String::as_str));
        let query_scope_ns = match caller.resolve_namespace(req_ns) {
            Ok(n) => n,
            Err((c, m)) => return json_error_response(c, &m),
        };
        let ns = if query_scope_ns.is_empty() || query_scope_ns == "*" {
            "default".to_string()
        } else {
            query_scope_ns.clone()
        };

        let mut cli = match connect_grpc_client(&local_grpc_url, &caller).await {
            Ok(c) => c,
            Err((c, m)) => return json_error_response(c, &m),
        };

        return match path {
            "/api/v1/ui/actions/start" => {
                let wf_type = body
                    .get("workflow_type")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if wf_type.is_empty() {
                    return json_error_response(400, "workflow_type is required");
                }
                let tq = body
                    .get("task_queue")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default");
                let now = vis_now_ms();
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("{wf_type}-{now}"));

                let input = match decode_action_input_payloads(&body, "input_json") {
                    Ok(p) => p,
                    Err(e) => return json_error_response(400, &e),
                };
                let memo = encode_json_map_to_memo(body.get("memo"));
                let search_attributes =
                    encode_json_map_to_search_attributes(body.get("search_attributes"));
                let exec_to = body
                    .get("workflow_execution_timeout_ms")
                    .and_then(|v| v.as_u64())
                    .filter(|&m| m > 0)
                    .map(ProtoDuration::from_millis);
                let run_to = body
                    .get("workflow_run_timeout_ms")
                    .and_then(|v| v.as_u64())
                    .filter(|&m| m > 0)
                    .map(ProtoDuration::from_millis);
                let wft_to = body
                    .get("workflow_task_timeout_ms")
                    .and_then(|v| v.as_u64())
                    .filter(|&m| m > 0)
                    .map(ProtoDuration::from_millis);

                let req = StartWorkflowExecutionRequest {
                    namespace: ns.clone(),
                    workflow_id: wf_id.clone(),
                    workflow_type: Some(WorkflowType {
                        name: wf_type.to_string(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: tq.to_string(),
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    input,
                    workflow_execution_timeout: exec_to,
                    workflow_run_timeout: run_to,
                    workflow_task_timeout: wft_to,
                    identity: "flux-web-console".to_string(),
                    request_id: format!("ui-start-{wf_id}-{now}"),
                    memo,
                    search_attributes,
                    ..Default::default()
                };
                match cli.start_workflow(req).await {
                    Ok(resp) => json_value_response(
                        200,
                        &json!({
                            "ok": true,
                            "namespace": ns,
                            "workflow_id": wf_id,
                            "run_id": resp.run_id,
                        }),
                    ),
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/signal" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let sig_name = body
                    .get("signal_name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if wf_id.is_empty() || sig_name.is_empty() {
                    return json_error_response(400, "workflow_id and signal_name are required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let input = match decode_action_input_payloads(&body, "input_json") {
                    Ok(p) => p,
                    Err(e) => return json_error_response(400, &e),
                };
                match cli
                    .signal_workflow_execution(SignalWorkflowExecutionRequest {
                        namespace: ns,
                        workflow_execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        signal_name: sig_name.to_string(),
                        input,
                        identity: "flux-web-console".to_string(),
                        request_id: format!("ui-sig-{}-{}", wf_id, vis_now_ms()),
                        ..Default::default()
                    })
                    .await
                {
                    Ok(_) => json_value_response(200, &json!({ "ok": true })),
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/query" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let query_type = body
                    .get("query_type")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if wf_id.is_empty() || query_type.is_empty() {
                    return json_error_response(400, "workflow_id and query_type are required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let query_args = match decode_action_input_payloads(&body, "input_json") {
                    Ok(p) => p,
                    Err(e) => return json_error_response(400, &e),
                };
                match cli
                    .query_workflow(QueryWorkflowRequest {
                        namespace: ns,
                        execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        query: Some(WorkflowQuery {
                            query_type: query_type.to_string(),
                            query_args,
                            ..Default::default()
                        }),
                        query_reject_condition: 0,
                    })
                    .await
                {
                    Ok(resp) => {
                        let (pls, prev, _, _) =
                            payloads_to_encoded_vec(resp.query_result.as_ref(), true);
                        let res_json = resp
                            .query_result
                            .as_ref()
                            .and_then(|p| p.payloads.first())
                            .map(decode_payload_to_json_value)
                            .unwrap_or(Value::Null);
                        let rejected_status = resp
                            .query_rejected
                            .as_ref()
                            .map(|qr| format!("{}", qr.status));
                        json_value_response(
                            200,
                            &json!({
                                "ok": true,
                                "query_type": query_type,
                                "result_preview": prev,
                                "result_json": res_json,
                                "result": res_json,
                                "payloads": pls,
                                "rejected_status": rejected_status,
                            }),
                        )
                    }
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/update" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let upd_name = body
                    .get("update_name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if wf_id.is_empty() || upd_name.is_empty() {
                    return json_error_response(400, "workflow_id and update_name are required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let upd_id = body
                    .get("update_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("ui-upd-{}", vis_now_ms()));
                let args = match decode_action_input_payloads(&body, "input_json") {
                    Ok(p) => p,
                    Err(e) => return json_error_response(400, &e),
                };
                match cli
                    .update_workflow_execution(UpdateWorkflowExecutionRequest {
                        namespace: ns,
                        workflow_execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        first_execution_run_id: String::new(),
                        wait_policy: Some(UpdateWaitPolicy {
                            lifecycle_stage: UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
                        }),
                        request: Some(UpdateRequest {
                            meta: Some(UpdateMeta {
                                update_id: upd_id.clone(),
                                identity: "flux-web-console".to_string(),
                            }),
                            input: Some(UpdateInput {
                                header: None,
                                name: upd_name.to_string(),
                                args,
                            }),
                            ..Default::default()
                        }),
                    })
                    .await
                {
                    Ok(resp) => {
                        let stage_str = match resp.stage {
                            UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED => "COMPLETED",
                            UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED => "ACCEPTED",
                            UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED => "ADMITTED",
                            _ => "UNSPECIFIED",
                        };
                        let succ_pl = resp.outcome.as_ref().and_then(|o| o.success_ref());
                        let fail_info = resp
                            .outcome
                            .as_ref()
                            .and_then(|o| o.failure_ref())
                            .map(|f| failure_to_info(f, None));
                        let (pls, prev, _, _) = payloads_to_encoded_vec(succ_pl, true);
                        let res_json = succ_pl
                            .and_then(|p| p.payloads.first())
                            .map(decode_payload_to_json_value)
                            .unwrap_or(Value::Null);
                        let final_uid = resp
                            .update_ref
                            .as_ref()
                            .map(|u| u.update_id.clone())
                            .unwrap_or(upd_id);
                        json_value_response(
                            200,
                            &json!({
                                "ok": fail_info.is_none(),
                                "update_id": final_uid,
                                "stage": stage_str,
                                "status": stage_str,
                                "result_preview": prev,
                                "result_json": res_json,
                                "result": res_json,
                                "payloads": pls,
                                "failure": fail_info,
                                "error": fail_info.as_ref().map(|f| f.message.clone()),
                            }),
                        )
                    }
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/fork" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if wf_id.is_empty() {
                    return json_error_response(400, "workflow_id is required");
                }
                let raw_count_opt = body
                    .get("branch_count")
                    .or_else(|| body.get("num_branches"))
                    .or_else(|| body.get("branches"))
                    .or_else(|| body.get("count"));
                let count: u32 = match raw_count_opt {
                    None | Some(Value::Null) => 4u32,
                    Some(v) => match v.as_u64() {
                        Some(n) if (1..=128).contains(&n) => n as u32,
                        _ => {
                            return json_error_response(
                                400,
                                "branch_count must be an integer in 1..=128",
                            );
                        }
                    },
                };
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format_run_id(0));
                let wake = body
                    .get("wake_sleeping_timers")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let req_id = body
                    .get("request_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();

                match cli
                    .fork_workflow_execution(ForkWorkflowExecutionRequest {
                        namespace: ns,
                        parent_execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        branch_count: count,
                        request_id: req_id,
                        wake_sleeping_timers: wake,
                    })
                    .await
                {
                    Ok(resp) => {
                        let branches_out: Vec<Value> = resp
                            .child_executions
                            .iter()
                            .map(|ex| {
                                let bid = crate::grpc_server::parse_branch_from_run_id(&ex.run_id);
                                json!({
                                    "branch_id": bid,
                                    "workflow_id": ex.workflow_id,
                                    "run_id": ex.run_id,
                                })
                            })
                            .collect();
                        let wf_ids: Vec<String> = resp
                            .child_executions
                            .iter()
                            .map(|e| e.workflow_id.clone())
                            .collect();
                        let child_execs: Vec<Value> = resp
                            .child_executions
                            .iter()
                            .map(|e| json!({ "workflow_id": e.workflow_id, "run_id": e.run_id }))
                            .collect();
                        json_value_response(
                            200,
                            &json!({
                                "ok": true,
                                "workflow_id": wf_id,
                                "root_workflow_id": strip_branch_tag(wf_id),
                                "num_branches": branches_out.len(),
                                "fork_latency_ns": resp.fork_latency_ns,
                                "latency_ns": resp.fork_latency_ns,
                                "branch_workflow_ids": wf_ids,
                                "branches": branches_out,
                                "child_executions": child_execs,
                            }),
                        )
                    }
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/prune" => {
                let default_wf = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let mut execs_to_prune: Vec<WorkflowExecution> = Vec::new();

                if let Some(arr) = body.get("executions").and_then(|v| v.as_array()) {
                    for item in arr {
                        let w = item
                            .get("workflow_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or(default_wf);
                        let r = item
                            .get("run_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .trim();
                        if !w.is_empty() && !r.is_empty() {
                            execs_to_prune.push(WorkflowExecution {
                                workflow_id: w.to_string(),
                                run_id: r.to_string(),
                            });
                        }
                    }
                }
                if execs_to_prune.is_empty() {
                    if let Some(rids) = body.get("run_ids").and_then(|v| v.as_array()) {
                        for r in rids.iter().filter_map(|x| x.as_str()) {
                            if !default_wf.is_empty() && !r.trim().is_empty() {
                                execs_to_prune.push(WorkflowExecution {
                                    workflow_id: default_wf.to_string(),
                                    run_id: r.trim().to_string(),
                                });
                            }
                        }
                    }
                }
                if execs_to_prune.is_empty() && !default_wf.is_empty() {
                    let run_str = body
                        .get("run_id")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            body.get("branch_id").and_then(|v| v.as_u64()).map(|bid| {
                                if bid == 0 {
                                    "trunk-0".to_string()
                                } else {
                                    format!("branch-{bid}")
                                }
                            })
                        })
                        .unwrap_or_default();
                    if !run_str.is_empty() {
                        execs_to_prune.push(WorkflowExecution {
                            workflow_id: default_wf.to_string(),
                            run_id: run_str,
                        });
                    }
                }

                if execs_to_prune.is_empty() {
                    return json_error_response(
                        400,
                        "provide workflow_id + run_id (or branch_id / run_ids / executions)",
                    );
                }

                match cli
                    .prune_workflow_branches(PruneWorkflowBranchesRequest {
                        namespace: ns,
                        executions_to_prune: execs_to_prune,
                    })
                    .await
                {
                    Ok(resp) => {
                        json_value_response(200, &json!({ "ok": true, "pruned_count": resp.pruned_count }))
                    }
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/cancel" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if wf_id.is_empty() {
                    return json_error_response(400, "workflow_id is required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let reason = body
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Requested via Flux Console")
                    .to_string();
                match cli
                    .request_cancel_workflow_execution(RequestCancelWorkflowExecutionRequest {
                        namespace: ns,
                        workflow_execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        identity: "flux-web-console".to_string(),
                        request_id: format!("ui-cancel-{wf_id}-{}", vis_now_ms()),
                        first_execution_run_id: String::new(),
                        reason,
                        ..Default::default()
                    })
                    .await
                {
                    Ok(_) => json_value_response(200, &json!({ "ok": true })),
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/terminate" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if wf_id.is_empty() {
                    return json_error_response(400, "workflow_id is required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let reason = body
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Terminated via Flux Console")
                    .to_string();
                match cli
                    .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
                        namespace: ns,
                        workflow_execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id,
                        }),
                        reason,
                        details: None,
                        identity: "flux-web-console".to_string(),
                        first_execution_run_id: String::new(),
                        ..Default::default()
                    })
                    .await
                {
                    Ok(_) => json_value_response(200, &json!({ "ok": true })),
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/retry" => {
                let wf_id = body
                    .get("workflow_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if wf_id.is_empty() {
                    return json_error_response(400, "workflow_id is required");
                }
                let run_id = body
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let desc = match cli
                    .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                        namespace: ns.clone(),
                        execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id: run_id.clone(),
                        }),
                    })
                    .await
                {
                    Ok(d) => d,
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        return json_error_response(c, &m);
                    }
                };
                let info = desc.workflow_execution_info.unwrap_or_default();
                if info.status == WORKFLOW_EXECUTION_STATUS_RUNNING {
                    return json_error_response(
                        409,
                        "cannot retry a workflow execution while it is still running",
                    );
                }
                let target_run_id = info
                    .execution
                    .as_ref()
                    .map(|e| e.run_id.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(run_id);
                let mut wf_type_name = info
                    .r#type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default();
                let mut tq_name = info.task_queue.clone();
                if tq_name.is_empty() {
                    tq_name = desc
                        .execution_config
                        .as_ref()
                        .and_then(|c| c.task_queue.as_ref())
                        .map(|t| t.name.clone())
                        .unwrap_or_default();
                }
                let mut start_input = None;
                let mut start_memo = info.memo;
                let mut start_header = None;
                let mut start_sa = info.search_attributes;
                let mut exec_to = desc
                    .execution_config
                    .as_ref()
                    .and_then(|c| c.workflow_execution_timeout);
                let mut run_to = desc
                    .execution_config
                    .as_ref()
                    .and_then(|c| c.workflow_run_timeout);
                let mut wft_to = desc
                    .execution_config
                    .as_ref()
                    .and_then(|c| c.default_workflow_task_timeout);
                let mut retry_pol = None;
                if let Ok(hist_resp) = cli
                    .get_workflow_execution_history(GetWorkflowExecutionHistoryRequest {
                        namespace: ns.clone(),
                        execution: Some(WorkflowExecution {
                            workflow_id: wf_id.to_string(),
                            run_id: target_run_id,
                        }),
                        maximum_page_size: 16,
                        ..Default::default()
                    })
                    .await
                {
                    if let Some(hist) = hist_resp.history {
                        for ev in hist.events {
                            if let Some(
                                history_event::Attributes::WorkflowExecutionStartedEventAttributes(
                                    sa,
                                ),
                            ) = ev.attributes
                            {
                                if wf_type_name.is_empty() {
                                    wf_type_name = sa
                                        .workflow_type
                                        .map(|w| w.name)
                                        .unwrap_or_default();
                                }
                                if tq_name.is_empty() {
                                    tq_name = sa.task_queue.map(|t| t.name).unwrap_or_default();
                                }
                                start_input = sa.input;
                                if sa.memo.is_some() {
                                    start_memo = sa.memo;
                                }
                                start_header = sa.header;
                                if sa.search_attributes.is_some() {
                                    start_sa = sa.search_attributes;
                                }
                                if sa.workflow_execution_timeout.is_some() {
                                    exec_to = sa.workflow_execution_timeout;
                                }
                                if sa.workflow_run_timeout.is_some() {
                                    run_to = sa.workflow_run_timeout;
                                }
                                if sa.workflow_task_timeout.is_some() {
                                    wft_to = sa.workflow_task_timeout;
                                }
                                retry_pol = sa.retry_policy;
                                break;
                            }
                        }
                    }
                }
                if wf_type_name.is_empty() {
                    wf_type_name = "AgentWorkflow".to_string();
                }
                if tq_name.is_empty() {
                    tq_name = "default".to_string();
                }
                let now = vis_now_ms();
                let start_req = StartWorkflowExecutionRequest {
                    namespace: ns.clone(),
                    workflow_id: wf_id.to_string(),
                    workflow_type: Some(WorkflowType { name: wf_type_name }),
                    task_queue: Some(TaskQueue {
                        name: tq_name,
                        kind: TASK_QUEUE_KIND_NORMAL,
                        ..Default::default()
                    }),
                    input: start_input,
                    workflow_execution_timeout: exec_to,
                    workflow_run_timeout: run_to,
                    workflow_task_timeout: wft_to,
                    workflow_id_reuse_policy: WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
                    identity: "flux-web-console".to_string(),
                    request_id: format!("ui-retry-{wf_id}-{now}"),
                    retry_policy: retry_pol,
                    memo: start_memo,
                    header: start_header,
                    search_attributes: start_sa,
                    ..Default::default()
                };
                match cli.start_workflow(start_req).await {
                    Ok(resp) => json_value_response(
                        200,
                        &json!({
                            "ok": true,
                            "namespace": ns,
                            "workflow_id": wf_id,
                            "run_id": resp.run_id,
                        }),
                    ),
                    Err(st) => {
                        let (c, m) = tonic_status_to_http(st);
                        json_error_response(c, &m)
                    }
                }
            }
            "/api/v1/ui/actions/batch" => {
                let action = body
                    .get("action")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if !matches!(action.as_str(), "cancel" | "terminate" | "signal" | "delete") {
                    return json_error_response(
                        400,
                        "action must be cancel, terminate, signal, or delete",
                    );
                }
                let reason = body
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Batch action via Flux Console")
                    .to_string();

                // Each batch target preserves its own `(target_namespace, workflow_id, run_id)` (`claude 1.5` / `codex 69`)!
                let mut targets: Vec<(String, String, String)> = Vec::new();
                for key_name in ["items", "executions"] {
                    if let Some(arr) = body.get(key_name).and_then(|v| v.as_array()) {
                        for it in arr {
                            let item_ns_opt = it
                                .get("namespace")
                                .and_then(|v| v.as_str())
                                .map(str::trim)
                                .filter(|s| !s.is_empty() && *s != "*");
                            let resolved_item_ns =
                                match caller.resolve_target_namespace(item_ns_opt.or(req_ns)) {
                                    Ok(n) => n,
                                    Err((c, m)) => return json_error_response(c, &m),
                                };
                            let w = it
                                .get("workflow_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let r = it
                                .get("run_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            if !w.is_empty()
                                && !targets
                                    .iter()
                                    .any(|x| x.0 == resolved_item_ns && x.1 == w && x.2 == r)
                            {
                                targets.push((resolved_item_ns, w, r));
                            }
                        }
                    }
                }
                if targets.is_empty() {
                    if let Some(wf_ids) = body.get("workflow_ids").and_then(|v| v.as_array()) {
                        for w in wf_ids.iter().filter_map(|v| v.as_str()) {
                            if !w.is_empty() {
                                targets.push((ns.clone(), w.to_string(), String::new()));
                            }
                        }
                    }
                }
                if targets.is_empty() {
                    if let Some(q_sql) = body
                        .get("query")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.trim().is_empty())
                    {
                        let mut page_offset = 0usize;
                        const PAGE_SIZE: usize = 500;
                        const MAX_BATCH_SQL_TARGETS: usize = 5_000;
                        while targets.len() < MAX_BATCH_SQL_TARGETS {
                            let matched = obs.visibility.query(
                                &VisibilityQuery {
                                    namespace: query_scope_ns.clone(),
                                    include_branches: true,
                                    sql_query: q_sql.to_string(),
                                    limit: PAGE_SIZE,
                                    offset: page_offset,
                                    ..Default::default()
                                },
                                caller.strict_tenant_ns.as_deref(),
                                &[],
                            );
                            let count_in_page = matched.executions.len();
                            for ex in matched.executions {
                                let ex_ns = match caller.resolve_target_namespace(Some(&ex.namespace))
                                {
                                    Ok(n) => n,
                                    Err(_) => continue,
                                };
                                if !targets.iter().any(|x| {
                                    x.0 == ex_ns && x.1 == ex.workflow_id && x.2 == ex.run_id
                                }) {
                                    targets.push((ex_ns, ex.workflow_id, ex.run_id));
                                    if targets.len() >= MAX_BATCH_SQL_TARGETS {
                                        break;
                                    }
                                }
                            }
                            if count_in_page < PAGE_SIZE {
                                break;
                            }
                            page_offset = page_offset.saturating_add(PAGE_SIZE);
                        }
                    }
                }

                let sig_name = body
                    .get("signal_name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("batch_signal")
                    .to_string();
                let sig_input = decode_action_input_payloads(&body, "input_json")
                    .ok()
                    .flatten();

                let mut succeeded = 0usize;
                let mut failed = 0usize;
                let mut results = Vec::with_capacity(targets.len());

                for (item_ns, w, r) in &targets {
                    let outcome: Result<(), Status> = match action.as_str() {
                        "cancel" => cli
                            .request_cancel_workflow_execution(
                                RequestCancelWorkflowExecutionRequest {
                                    namespace: item_ns.clone(),
                                    workflow_execution: Some(WorkflowExecution {
                                        workflow_id: w.clone(),
                                        run_id: r.clone(),
                                    }),
                                    identity: "flux-web-console".to_string(),
                                    request_id: format!("ui-batch-cancel-{w}-{}", vis_now_ms()),
                                    first_execution_run_id: String::new(),
                                    reason: reason.clone(),
                                    ..Default::default()
                                },
                            )
                            .await
                            .map(|_| ()),
                        "terminate" => cli
                            .terminate_workflow_execution(TerminateWorkflowExecutionRequest {
                                namespace: item_ns.clone(),
                                workflow_execution: Some(WorkflowExecution {
                                    workflow_id: w.clone(),
                                    run_id: r.clone(),
                                }),
                                reason: reason.clone(),
                                details: None,
                                identity: "flux-web-console".to_string(),
                                first_execution_run_id: String::new(),
                                ..Default::default()
                            })
                            .await
                            .map(|_| ()),
                        "signal" => cli
                            .signal_workflow_execution(SignalWorkflowExecutionRequest {
                                namespace: item_ns.clone(),
                                workflow_execution: Some(WorkflowExecution {
                                    workflow_id: w.clone(),
                                    run_id: r.clone(),
                                }),
                                signal_name: sig_name.clone(),
                                input: sig_input.clone(),
                                identity: "flux-web-console".to_string(),
                                request_id: format!("ui-batch-sig-{w}-{}", vis_now_ms()),
                                ..Default::default()
                            })
                            .await
                            .map(|_| ()),
                        _ => cli
                            .delete_workflow_execution(DeleteWorkflowExecutionRequest {
                                namespace: item_ns.clone(),
                                workflow_execution: Some(WorkflowExecution {
                                    workflow_id: w.clone(),
                                    run_id: r.clone(),
                                }),
                            })
                            .await
                            .map(|_| ()),
                    };
                    match outcome {
                        Ok(()) => {
                            succeeded += 1;
                            results.push(json!({
                                "namespace": item_ns,
                                "workflow_id": w,
                                "run_id": r,
                                "ok": true,
                            }));
                        }
                        Err(e) => {
                            failed += 1;
                            results.push(json!({
                                "namespace": item_ns,
                                "workflow_id": w,
                                "run_id": r,
                                "ok": false,
                                "error": e.message(),
                            }));
                        }
                    }
                }

                json_value_response(
                    200,
                    &json!({
                        "ok": true,
                        "action": action,
                        "total": targets.len(),
                        "succeeded": succeeded,
                        "failed": failed,
                        "results": results,
                    }),
                )
            }
            _ => json_error_response(404, "unknown UI action endpoint"),
        };
    }

    let _ = BTreeSet::<u8>::new();
    json_error_response(404, "unknown /api/v1/ui route")
}

//! Cluster-wide `WorkerHeartbeat` registry, SQL predicate evaluator (`ListWorkers` / `CountWorkers`),
//! and cursor pagination (`DescribeWorker` / `ListWorkers` / `CountWorkers` / `RecordWorkerHeartbeat`).

#![allow(clippy::result_large_err)]

use chrono::{DateTime, NaiveDateTime};
use flux_proto::temporal::api::enums::v1::WorkerStatus;
use flux_proto::temporal::api::worker::v1 as worker_v1;
use prost_types::Timestamp as ProtoTimestamp;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tonic::Status;

/// Default worker heartbeat visibility retention (10 minutes), matching Temporal Server's
/// `matching.workerRegistryTTL` so `WORKER_STATUS_SHUTTING_DOWN` final heartbeats remain
/// queryable via `ListWorkers` and `DescribeWorker` after worker shutdown.
pub(crate) const WORKER_HEARTBEAT_TTL_MS: u64 = 600_000;

const MAX_TRACKED_WORKERS: usize = 16_384;
const MAX_WORKER_QUERY_TOKENS: usize = 2048;
const MAX_WORKER_QUERY_DEPTH: usize = 32;
const MAX_WORKER_IN_ITEMS: usize = 256;

#[inline]
fn normalize_ns(ns: &str) -> String {
    let trimmed = ns.trim();
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed.to_string()
    }
}

#[inline]
fn proto_ts_order_key(ts: Option<&ProtoTimestamp>) -> Option<(i64, i32)> {
    let t = ts?;
    if t.seconds == 0 && t.nanos == 0 {
        None
    } else {
        Some((t.seconds, t.nanos))
    }
}

#[inline]
fn proto_ts_nanos(ts: Option<&ProtoTimestamp>) -> Option<i128> {
    let t = ts?;
    if t.seconds == 0 && t.nanos == 0 {
        None
    } else {
        Some((t.seconds as i128) * 1_000_000_000 + (t.nanos as i128))
    }
}

/// Merge two `WorkerHeartbeat` snapshots for the same `(namespace, worker_instance_key)`:
/// 1. Keeps the snapshot with the newer `heartbeat_time` (or higher lifecycle status on tie)
///    so out-of-order network delivery never overwrites a `WORKER_STATUS_SHUTTING_DOWN` final
///    heartbeat with an earlier `WORKER_STATUS_RUNNING` heartbeat.
/// 2. Preserves `environment` from whichever snapshot reported it, because Go and Rust SDKs
///    only transmit `EnvironmentInfo` on the first accepted heartbeat and omit it thereafter.
pub(crate) fn merge_worker_heartbeat_pair(
    existing: &worker_v1::WorkerHeartbeat,
    incoming: &worker_v1::WorkerHeartbeat,
) -> worker_v1::WorkerHeartbeat {
    let existing_ts = proto_ts_order_key(existing.heartbeat_time.as_ref());
    let incoming_ts = proto_ts_order_key(incoming.heartbeat_time.as_ref());

    let incoming_wins = match (existing_ts, incoming_ts) {
        (Some(e_ts), Some(i_ts)) => {
            i_ts > e_ts || (i_ts == e_ts && incoming.status >= existing.status)
        }
        (None, Some(_)) => true,
        (Some(_), None) => incoming.status > existing.status,
        (None, None) => incoming.status >= existing.status,
    };

    let (mut winner, other) = if incoming_wins {
        (incoming.clone(), existing)
    } else {
        (existing.clone(), incoming)
    };

    if winner.environment.is_none() && other.environment.is_some() {
        winner.environment = other.environment.clone();
    }
    winner
}

#[derive(Clone, Debug)]
struct StoredWorkerEntry {
    hb: worker_v1::WorkerHeartbeat,
    last_seen_ms: u64,
    deleted: bool,
}

#[derive(Default)]
struct WorkerRegistryInner {
    by_ns: HashMap<String, HashMap<String, StoredWorkerEntry>>,
    total_entries: usize,
}

impl WorkerRegistryInner {
    fn evict_expired(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(WORKER_HEARTBEAT_TTL_MS);
        let mut total = 0usize;
        self.by_ns.retain(|_, ns_map| {
            ns_map.retain(|_, entry| entry.last_seen_ms >= cutoff);
            total += ns_map.len();
            !ns_map.is_empty()
        });
        self.total_entries = total;
    }

    fn evict_oldest_one(&mut self) -> bool {
        let mut oldest_target: Option<(String, String, u64)> = None;
        for (ns, ns_map) in &self.by_ns {
            for (wik, entry) in ns_map {
                if oldest_target
                    .as_ref()
                    .is_none_or(|(_, _, ts)| entry.last_seen_ms < *ts)
                {
                    oldest_target = Some((ns.clone(), wik.clone(), entry.last_seen_ms));
                }
            }
        }
        let Some((ns, wik, _)) = oldest_target else {
            return false;
        };
        if let Some(ns_map) = self.by_ns.get_mut(&ns) {
            if ns_map.remove(&wik).is_some() {
                self.total_entries = self.total_entries.saturating_sub(1);
            }
            if ns_map.is_empty() {
                self.by_ns.remove(&ns);
            }
        }
        true
    }
}

/// Thread-safe in-memory worker heartbeat registry shared between `TemporalWorkflowServiceServer`
/// and `EdgeObservabilityState`.
#[derive(Clone, Default)]
pub struct WorkerHeartbeatRegistry {
    inner: Arc<Mutex<WorkerRegistryInner>>,
}

impl WorkerHeartbeatRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_batch(
        &self,
        namespace: &str,
        heartbeats: &[worker_v1::WorkerHeartbeat],
        now_ms: u64,
    ) {
        if heartbeats.is_empty() {
            return;
        }
        let ns = normalize_ns(namespace);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.evict_expired(now_ms);

        for raw_hb in heartbeats {
            let mut hb = raw_hb.clone();
            if hb.worker_instance_key.is_empty() {
                hb.worker_instance_key = format!("{}:{}", hb.task_queue, hb.worker_identity);
            }
            let key = hb.worker_instance_key.clone();
            let is_shutdown_removed = hb.status == WorkerStatus::Shutdown as i32;

            let ns_map = guard.by_ns.entry(ns.clone()).or_default();
            if let Some(existing) = ns_map.get_mut(&key) {
                existing.hb = merge_worker_heartbeat_pair(&existing.hb, &hb);
                existing.last_seen_ms = existing.last_seen_ms.max(now_ms);
                existing.deleted = existing.hb.status == WorkerStatus::Shutdown as i32;
            } else {
                ns_map.insert(
                    key,
                    StoredWorkerEntry {
                        hb,
                        last_seen_ms: now_ms,
                        deleted: is_shutdown_removed,
                    },
                );
                guard.total_entries += 1;
            }
        }

        while guard.total_entries > MAX_TRACKED_WORKERS {
            if !guard.evict_oldest_one() {
                break;
            }
        }
    }

    pub fn get_worker(
        &self,
        namespace: &str,
        worker_instance_key: &str,
        now_ms: u64,
    ) -> Option<worker_v1::WorkerHeartbeat> {
        if worker_instance_key.is_empty() {
            return None;
        }
        let ns = normalize_ns(namespace);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.evict_expired(now_ms);
        let entry = guard.by_ns.get(&ns)?.get(worker_instance_key)?;
        if entry.deleted {
            None
        } else {
            Some(entry.hb.clone())
        }
    }

    /// Returns all live (non-`WORKER_STATUS_SHUTDOWN`, non-expired) `WorkerHeartbeat`s recorded on
    /// this node for `namespace`.
    pub fn list_namespace_heartbeats(
        &self,
        namespace: &str,
        now_ms: u64,
    ) -> BTreeMap<String, worker_v1::WorkerHeartbeat> {
        let ns = normalize_ns(namespace);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.evict_expired(now_ms);
        let Some(ns_map) = guard.by_ns.get(&ns) else {
            return BTreeMap::new();
        };
        let mut out = BTreeMap::new();
        for (wik, entry) in ns_map {
            if !entry.deleted {
                out.insert(wik.clone(), entry.hb.clone());
            }
        }
        out
    }
}

/// Converts a full `WorkerHeartbeat` into `WorkerListInfo`, matching Temporal Server's
/// `workerHeartbeatToListInfo` (`service/matching/handler.go`) field for field.
pub(crate) fn worker_heartbeat_to_list_info(
    hb: &worker_v1::WorkerHeartbeat,
) -> worker_v1::WorkerListInfo {
    let host_info = hb.host_info.as_ref();
    worker_v1::WorkerListInfo {
        worker_instance_key: hb.worker_instance_key.clone(),
        worker_identity: hb.worker_identity.clone(),
        task_queue: hb.task_queue.clone(),
        deployment_version: hb.deployment_version.clone(),
        sdk_name: hb.sdk_name.clone(),
        sdk_version: hb.sdk_version.clone(),
        status: hb.status,
        start_time: hb.start_time,
        host_name: host_info.map(|h| h.host_name.clone()).unwrap_or_default(),
        worker_grouping_key: host_info
            .map(|h| h.worker_grouping_key.clone())
            .unwrap_or_default(),
        process_id: host_info.map(|h| h.process_id.clone()).unwrap_or_default(),
        plugins: hb.plugins.clone(),
        drivers: hb.drivers.clone(),
    }
}

#[inline]
pub(crate) fn is_system_worker_heartbeat(hb: &worker_v1::WorkerHeartbeat) -> bool {
    hb.task_queue.starts_with("temporal-sys/") || hb.task_queue.starts_with("/_sys/")
}

// ============================================================================
// Cursor Pagination (`ListWorkers`)
// ============================================================================

#[derive(Serialize, Deserialize)]
struct ListWorkersPageToken {
    #[serde(rename = "l")]
    last_worker_instance_key: String,
}

#[derive(Clone, Debug)]
pub(crate) struct CandidateWorkerEntry {
    pub(crate) worker_instance_key: String,
    pub(crate) heartbeat: worker_v1::WorkerHeartbeat,
    /// `true` when backed by a real `RecordWorkerHeartbeat` / `ShutdownWorker` heartbeat;
    /// `false` when synthesized from `poller_registry` for legacy pollers without heartbeats.
    pub(crate) is_real_heartbeat: bool,
}

pub(crate) fn paginate_worker_entries(
    mut entries: Vec<CandidateWorkerEntry>,
    page_size: i32,
    next_page_token: &[u8],
) -> Result<(Vec<CandidateWorkerEntry>, Vec<u8>), Status> {
    if !next_page_token.is_empty() {
        let tok: ListWorkersPageToken = serde_json::from_slice(next_page_token)
            .map_err(|_| Status::invalid_argument("invalid next_page_token"))?;
        entries.sort_by(|a, b| a.worker_instance_key.cmp(&b.worker_instance_key));
        let start_idx = match entries
            .binary_search_by(|e| e.worker_instance_key.cmp(&tok.last_worker_instance_key))
        {
            Ok(idx) => idx + 1,
            Err(idx) => idx,
        };
        if start_idx >= entries.len() {
            return Ok((Vec::new(), Vec::new()));
        }
        let end_idx = if page_size > 0 {
            (start_idx + page_size as usize).min(entries.len())
        } else {
            entries.len()
        };
        let slice = entries[start_idx..end_idx].to_vec();
        let new_tok = if end_idx < entries.len() {
            let last_key = slice
                .last()
                .map(|e| e.worker_instance_key.clone())
                .unwrap_or_default();
            serde_json::to_vec(&ListWorkersPageToken {
                last_worker_instance_key: last_key,
            })
            .unwrap_or_default()
        } else {
            Vec::new()
        };
        return Ok((slice, new_tok));
    }

    if entries.is_empty() {
        return Ok((entries, Vec::new()));
    }

    entries.sort_by(|a, b| a.worker_instance_key.cmp(&b.worker_instance_key));
    if page_size <= 0 || (page_size as usize) >= entries.len() {
        return Ok((entries, Vec::new()));
    }

    let end_idx = page_size as usize;
    let slice = entries[..end_idx].to_vec();
    let last_key = slice
        .last()
        .map(|e| e.worker_instance_key.clone())
        .unwrap_or_default();
    let new_tok = serde_json::to_vec(&ListWorkersPageToken {
        last_worker_instance_key: last_key,
    })
    .unwrap_or_default();
    Ok((slice, new_tok))
}

// ============================================================================
// Worker Query Filter Compiler & Evaluator (`ListWorkers` / `CountWorkers`)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerCol {
    WorkerInstanceKey,
    WorkerIdentity,
    HostName,
    TaskQueue,
    DeploymentName,
    BuildId,
    SdkName,
    SdkVersion,
    WorkerGroupingKey,
    ProcessId,
    WorkerStatus,
    StartTime,
    HeartbeatTime,
}

impl WorkerCol {
    fn parse(raw: &str) -> Result<Self, Status> {
        match raw {
            "WorkerInstanceKey" => Ok(Self::WorkerInstanceKey),
            "WorkerIdentity" => Ok(Self::WorkerIdentity),
            "HostName" => Ok(Self::HostName),
            "TaskQueue" => Ok(Self::TaskQueue),
            "DeploymentName" => Ok(Self::DeploymentName),
            "BuildId" => Ok(Self::BuildId),
            "SdkName" => Ok(Self::SdkName),
            "SdkVersion" => Ok(Self::SdkVersion),
            "WorkerGroupingKey" => Ok(Self::WorkerGroupingKey),
            "ProcessId" => Ok(Self::ProcessId),
            "WorkerStatus" | "Status" | "status" => Ok(Self::WorkerStatus),
            "StartTime" => Ok(Self::StartTime),
            "HeartbeatTime" => Ok(Self::HeartbeatTime),
            other => Err(Status::invalid_argument(format!(
                "unknown or unsupported worker heartbeat search field: {other}"
            ))),
        }
    }

    fn is_time(self) -> bool {
        matches!(self, Self::StartTime | Self::HeartbeatTime)
    }

    fn extract_str<'a>(self, hb: &'a worker_v1::WorkerHeartbeat) -> &'a str {
        match self {
            Self::WorkerInstanceKey => &hb.worker_instance_key,
            Self::WorkerIdentity => &hb.worker_identity,
            Self::HostName => hb.host_info.as_ref().map_or("", |h| h.host_name.as_str()),
            Self::TaskQueue => &hb.task_queue,
            Self::DeploymentName => hb
                .deployment_version
                .as_ref()
                .map_or("", |d| d.deployment_name.as_str()),
            Self::BuildId => hb
                .deployment_version
                .as_ref()
                .map_or("", |d| d.build_id.as_str()),
            Self::SdkName => &hb.sdk_name,
            Self::SdkVersion => &hb.sdk_version,
            Self::WorkerGroupingKey => hb
                .host_info
                .as_ref()
                .map_or("", |h| h.worker_grouping_key.as_str()),
            Self::ProcessId => hb.host_info.as_ref().map_or("", |h| h.process_id.as_str()),
            Self::WorkerStatus => worker_status_canonical_name(hb.status),
            Self::StartTime | Self::HeartbeatTime => "",
        }
    }

    fn extract_time_nanos(self, hb: &worker_v1::WorkerHeartbeat) -> Option<i128> {
        match self {
            Self::StartTime => proto_ts_nanos(hb.start_time.as_ref()),
            Self::HeartbeatTime => proto_ts_nanos(hb.heartbeat_time.as_ref()),
            _ => None,
        }
    }
}

fn worker_status_canonical_name(status: i32) -> &'static str {
    match status {
        1 => "Running",
        2 => "ShuttingDown",
        3 => "Shutdown",
        _ => "Unspecified",
    }
}

fn normalize_worker_status_query_val(raw: &str) -> Option<&'static str> {
    match raw.trim() {
        "Running" | "RUNNING" | "WORKER_STATUS_RUNNING" | "1" => Some("Running"),
        "ShuttingDown" | "SHUTTING_DOWN" | "WORKER_STATUS_SHUTTING_DOWN" | "2" => {
            Some("ShuttingDown")
        }
        "Shutdown" | "SHUTDOWN" | "WORKER_STATUS_SHUTDOWN" | "3" => Some("Shutdown"),
        "Unspecified" | "UNSPECIFIED" | "WORKER_STATUS_UNSPECIFIED" | "0" => Some("Unspecified"),
        _ => None,
    }
}

fn status_matches_value(actual_status: i32, query_val: &str) -> bool {
    let actual_canonical = worker_status_canonical_name(actual_status);
    match normalize_worker_status_query_val(query_val) {
        Some(norm) => actual_canonical == norm,
        None => actual_canonical == query_val,
    }
}

#[derive(Clone, Debug)]
enum WorkerExpr {
    And(Vec<WorkerExpr>),
    Or(Vec<WorkerExpr>),
    Not(Box<WorkerExpr>),
    StrCmp {
        col: WorkerCol,
        op: StrOp,
        val: String,
    },
    StrIn {
        col: WorkerCol,
        negated: bool,
        vals: Vec<String>,
    },
    TimeCmp {
        col: WorkerCol,
        op: TimeOp,
        target_ns: i128,
    },
    TimeBetween {
        col: WorkerCol,
        negated: bool,
        low_ns: i128,
        high_ns: i128,
    },
    IsNull {
        col: WorkerCol,
        negated: bool,
    },
}

#[derive(Clone, Copy, Debug)]
enum StrOp {
    Eq,
    Ne,
    StartsWith,
    NotStartsWith,
}

#[derive(Clone, Copy, Debug)]
enum TimeOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug)]
pub(crate) struct CompiledWorkerQuery {
    expr: WorkerExpr,
}

impl CompiledWorkerQuery {
    pub(crate) fn matches(&self, hb: &worker_v1::WorkerHeartbeat) -> bool {
        eval_worker_expr(&self.expr, hb)
    }
}

fn eval_worker_expr(expr: &WorkerExpr, hb: &worker_v1::WorkerHeartbeat) -> bool {
    match expr {
        WorkerExpr::And(items) => items.iter().all(|e| eval_worker_expr(e, hb)),
        WorkerExpr::Or(items) => items.iter().any(|e| eval_worker_expr(e, hb)),
        WorkerExpr::Not(inner) => !eval_worker_expr(inner, hb),
        WorkerExpr::StrCmp { col, op, val } => {
            if *col == WorkerCol::WorkerStatus {
                return match op {
                    StrOp::Eq => status_matches_value(hb.status, val),
                    StrOp::Ne => !status_matches_value(hb.status, val),
                    StrOp::StartsWith => worker_status_canonical_name(hb.status).starts_with(val),
                    StrOp::NotStartsWith => {
                        !worker_status_canonical_name(hb.status).starts_with(val)
                    }
                };
            }
            let actual = col.extract_str(hb);
            match op {
                StrOp::Eq => actual == val,
                StrOp::Ne => actual != val,
                StrOp::StartsWith => actual.starts_with(val),
                StrOp::NotStartsWith => !actual.starts_with(val),
            }
        }
        WorkerExpr::StrIn { col, negated, vals } => {
            let hit = if *col == WorkerCol::WorkerStatus {
                vals.iter().any(|v| status_matches_value(hb.status, v))
            } else {
                let actual = col.extract_str(hb);
                vals.iter().any(|v| actual == v)
            };
            if *negated {
                !hit
            } else {
                hit
            }
        }
        WorkerExpr::TimeCmp { col, op, target_ns } => {
            let actual_ns = col.extract_time_nanos(hb).unwrap_or(i128::MIN);
            if col.extract_time_nanos(hb).is_none() {
                // Zero/unset timestamp compared against concrete timestamp:
                // in Go `time.Time{}` is year 0001, which is `<` any modern timestamp and `!=` it.
                return match op {
                    TimeOp::Ne | TimeOp::Lt | TimeOp::Le => true,
                    TimeOp::Eq | TimeOp::Gt | TimeOp::Ge => false,
                };
            }
            match op {
                TimeOp::Eq => actual_ns == *target_ns,
                TimeOp::Ne => actual_ns != *target_ns,
                TimeOp::Lt => actual_ns < *target_ns,
                TimeOp::Le => actual_ns <= *target_ns,
                TimeOp::Gt => actual_ns > *target_ns,
                TimeOp::Ge => actual_ns >= *target_ns,
            }
        }
        WorkerExpr::TimeBetween {
            col,
            negated,
            low_ns,
            high_ns,
        } => {
            let Some(actual_ns) = col.extract_time_nanos(hb) else {
                // Matches Temporal's `worker_query_engine.go`: unset timestamp returns false for BETWEEN.
                return false;
            };
            let inside = actual_ns >= *low_ns && actual_ns <= *high_ns;
            if *negated {
                !inside
            } else {
                inside
            }
        }
        WorkerExpr::IsNull { col, negated } => {
            let is_null = if col.is_time() {
                col.extract_time_nanos(hb).is_none()
            } else if *col == WorkerCol::WorkerStatus {
                hb.status == 0
            } else {
                col.extract_str(hb).is_empty()
            };
            if *negated {
                !is_null
            } else {
                is_null
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum WTok {
    Ident(String),
    Str(String),
    Num(String),
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

fn malformed_worker_query(detail: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("malformed query: {detail}"))
}

fn tokenize_worker_sql(input: &str) -> Result<Vec<WTok>, Status> {
    if input.contains('\0') {
        return Err(malformed_worker_query("NUL byte is not allowed in query"));
    }
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                out.push(WTok::LParen);
                i += 1;
            }
            b')' => {
                out.push(WTok::RParen);
                i += 1;
            }
            b',' => {
                out.push(WTok::Comma);
                i += 1;
            }
            b'=' => {
                out.push(WTok::Eq);
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push(WTok::Ne);
                i += 2;
            }
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'>' => {
                out.push(WTok::Ne);
                i += 2;
            }
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push(WTok::Le);
                i += 2;
            }
            b'<' => {
                out.push(WTok::Lt);
                i += 1;
            }
            b'>' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push(WTok::Ge);
                i += 2;
            }
            b'>' => {
                out.push(WTok::Gt);
                i += 1;
            }
            b'\'' | b'"' => {
                let quote = b;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    let ch_b = bytes[i];
                    if ch_b == b'\\' {
                        if i + 1 >= bytes.len() {
                            return Err(malformed_worker_query("unterminated escape sequence"));
                        }
                        i += 1;
                        let Some(esc_ch) = input[i..].chars().next() else {
                            return Err(malformed_worker_query("unterminated escape sequence"));
                        };
                        match esc_ch {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            other => s.push(other),
                        }
                        i += esc_ch.len_utf8();
                        continue;
                    }
                    if ch_b == quote {
                        if i + 1 < bytes.len() && bytes[i + 1] == quote {
                            s.push(quote as char);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    let Some(ch) = input[i..].chars().next() else {
                        break;
                    };
                    s.push(ch);
                    i += ch.len_utf8();
                }
                if !closed {
                    return Err(malformed_worker_query("unterminated string literal"));
                }
                out.push(WTok::Str(s));
            }
            b'`' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'`' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return Err(malformed_worker_query("unterminated backtick identifier"));
                }
                let ident = input[start..i].trim().to_string();
                if ident.is_empty() {
                    return Err(malformed_worker_query("empty identifier"));
                }
                out.push(WTok::Ident(ident));
                i += 1;
            }
            b'-' | b'+' | b'0'..=b'9' => {
                let start = i;
                if b == b'-' || b == b'+' {
                    i += 1;
                    if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                        return Err(malformed_worker_query("unexpected sign in query"));
                    }
                }
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                out.push(WTok::Num(input[start..i].to_string()));
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || matches!(bytes[i], b'_' | b'.' | b'-' | b':'))
                {
                    i += 1;
                }
                out.push(WTok::Ident(input[start..i].to_string()));
            }
            _ => {
                return Err(malformed_worker_query(format!(
                    "unexpected character '{}'",
                    input[i..].chars().next().unwrap_or('?')
                )));
            }
        }
        if out.len() > MAX_WORKER_QUERY_TOKENS {
            return Err(malformed_worker_query(
                "query exceeds maximum token limit (2048)",
            ));
        }
    }
    Ok(out)
}

fn parse_worker_timestamp_nanos(raw: &str) -> Result<i128, Status> {
    let s = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        let secs = dt.timestamp() as i128;
        let nanos = dt.timestamp_subsec_nanos() as i128;
        return Ok(secs * 1_000_000_000 + nanos);
    }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            let dt = ndt.and_utc();
            let secs = dt.timestamp() as i128;
            let nanos = dt.timestamp_subsec_nanos() as i128;
            return Ok(secs * 1_000_000_000 + nanos);
        }
    }
    if let Ok(v) = s.parse::<i128>() {
        let ns = if v.abs() >= 10_000_000_000_000_000 {
            v
        } else if v.abs() >= 10_000_000_000_000 {
            v * 1_000
        } else if v.abs() >= 10_000_000_000 {
            v * 1_000_000
        } else {
            v * 1_000_000_000
        };
        return Ok(ns);
    }
    Err(Status::invalid_argument(format!(
        "invalid timestamp value '{raw}' (expected RFC3339)"
    )))
}

struct WorkerQueryParser {
    toks: Vec<WTok>,
    pos: usize,
    depth: usize,
}

impl WorkerQueryParser {
    fn peek(&self) -> Option<&WTok> {
        self.toks.get(self.pos)
    }

    fn peek_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(WTok::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_root(&mut self) -> Result<WorkerExpr, Status> {
        let expr = self.parse_or()?;
        if self.peek_kw("LIMIT") {
            return Err(Status::invalid_argument(
                "operation is not supported: 'limit' clause",
            ));
        }
        if self.peek_kw("ORDER") {
            return Err(Status::invalid_argument(
                "operation is not supported: 'order by' clause",
            ));
        }
        if self.pos < self.toks.len() {
            return Err(malformed_worker_query(
                "unexpected trailing tokens in worker query",
            ));
        }
        Ok(expr)
    }

    fn parse_or(&mut self) -> Result<WorkerExpr, Status> {
        let first = self.parse_and()?;
        let mut items = vec![first];
        while self.eat_kw("OR") {
            items.push(self.parse_and()?);
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(WorkerExpr::Or(items))
        }
    }

    fn parse_and(&mut self) -> Result<WorkerExpr, Status> {
        let first = self.parse_not()?;
        let mut items = vec![first];
        while self.eat_kw("AND") {
            items.push(self.parse_not()?);
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(WorkerExpr::And(items))
        }
    }

    fn parse_not(&mut self) -> Result<WorkerExpr, Status> {
        if self.eat_kw("NOT") {
            if self.depth >= MAX_WORKER_QUERY_DEPTH {
                return Err(malformed_worker_query(
                    "worker query exceeds maximum nesting depth",
                ));
            }
            self.depth += 1;
            let inner = self.parse_not()?;
            self.depth -= 1;
            Ok(WorkerExpr::Not(Box::new(inner)))
        } else {
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<WorkerExpr, Status> {
        if matches!(self.peek(), Some(WTok::LParen)) {
            if self.depth >= MAX_WORKER_QUERY_DEPTH {
                return Err(malformed_worker_query(
                    "worker query exceeds maximum parenthesis nesting depth",
                ));
            }
            self.pos += 1;
            self.depth += 1;
            let inner = self.parse_or();
            self.depth -= 1;
            let inner = inner?;
            if !matches!(self.peek(), Some(WTok::RParen)) {
                return Err(malformed_worker_query("missing closing ')'"));
            }
            self.pos += 1;
            return Ok(inner);
        }

        let field_name = self.parse_ident()?;
        let col = WorkerCol::parse(&field_name)?;

        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            if !self.eat_kw("NULL") {
                return Err(Status::invalid_argument(
                    "operation is not supported: only IS NULL and IS NOT NULL are supported",
                ));
            }
            return Ok(WorkerExpr::IsNull { col, negated });
        }

        let negated = self.eat_kw("NOT");
        if self.eat_kw("STARTS_WITH") {
            if col.is_time() {
                return Err(Status::invalid_argument(format!(
                    "invalid expression: operation starts_with is not supported for {field_name} column"
                )));
            }
            let val = self.parse_string_val(&field_name)?;
            return Ok(WorkerExpr::StrCmp {
                col,
                op: if negated {
                    StrOp::NotStartsWith
                } else {
                    StrOp::StartsWith
                },
                val,
            });
        }

        if self.eat_kw("IN") {
            if col.is_time() {
                return Err(Status::invalid_argument(format!(
                    "invalid expression: operation IN is not supported for {field_name} column"
                )));
            }
            if !matches!(self.peek(), Some(WTok::LParen)) {
                return Err(malformed_worker_query("expected '(' after IN"));
            }
            self.pos += 1;
            let mut vals = Vec::new();
            if !matches!(self.peek(), Some(WTok::RParen)) {
                loop {
                    if vals.len() >= MAX_WORKER_IN_ITEMS {
                        return Err(malformed_worker_query(
                            "IN (...) list exceeds maximum item count (256)",
                        ));
                    }
                    vals.push(self.parse_string_or_status_val(col, &field_name)?);
                    if matches!(self.peek(), Some(WTok::Comma)) {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
            }
            if !matches!(self.peek(), Some(WTok::RParen)) {
                return Err(malformed_worker_query("expected ')' after IN list"));
            }
            self.pos += 1;
            return Ok(WorkerExpr::StrIn { col, negated, vals });
        }

        if self.eat_kw("BETWEEN") {
            if !col.is_time() {
                return Err(Status::invalid_argument(format!(
                    "unknown or unsupported column name for BETWEEN: {field_name}"
                )));
            }
            let low_ns = self.parse_time_val(&field_name)?;
            if !self.eat_kw("AND") {
                return Err(malformed_worker_query("expected AND in BETWEEN clause"));
            }
            let high_ns = self.parse_time_val(&field_name)?;
            return Ok(WorkerExpr::TimeBetween {
                col,
                negated,
                low_ns,
                high_ns,
            });
        }

        if negated {
            return Err(malformed_worker_query(
                "expected IN, BETWEEN, or STARTS_WITH after NOT on column",
            ));
        }

        let tok = self.peek().cloned();
        if col.is_time() {
            let op = match tok {
                Some(WTok::Eq) => TimeOp::Eq,
                Some(WTok::Ne) => TimeOp::Ne,
                Some(WTok::Lt) => TimeOp::Lt,
                Some(WTok::Le) => TimeOp::Le,
                Some(WTok::Gt) => TimeOp::Gt,
                Some(WTok::Ge) => TimeOp::Ge,
                _ => {
                    return Err(Status::invalid_argument(format!(
                        "invalid expression: expected comparison operator for {field_name}"
                    )));
                }
            };
            self.pos += 1;
            let target_ns = self.parse_time_val(&field_name)?;
            Ok(WorkerExpr::TimeCmp { col, op, target_ns })
        } else {
            let op = match tok {
                Some(WTok::Eq) => StrOp::Eq,
                Some(WTok::Ne) => StrOp::Ne,
                Some(WTok::Lt | WTok::Le | WTok::Gt | WTok::Ge) => {
                    return Err(Status::invalid_argument(format!(
                        "invalid expression: ordered comparison is not supported for {field_name} column"
                    )));
                }
                _ => {
                    return Err(malformed_worker_query(format!(
                        "expected comparison operator after '{field_name}'"
                    )));
                }
            };
            self.pos += 1;
            let val = self.parse_string_or_status_val(col, &field_name)?;
            Ok(WorkerExpr::StrCmp { col, op, val })
        }
    }

    fn parse_ident(&mut self) -> Result<String, Status> {
        match self.peek().cloned() {
            Some(WTok::Ident(s)) => {
                self.pos += 1;
                Ok(s)
            }
            _ => Err(malformed_worker_query("expected column identifier")),
        }
    }

    fn parse_string_val(&mut self, col_name: &str) -> Result<String, Status> {
        match self.peek().cloned() {
            Some(WTok::Str(s)) => {
                self.pos += 1;
                if s.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "{col_name} cannot be empty"
                    )));
                }
                Ok(s)
            }
            _ => Err(Status::invalid_argument(format!(
                "invalid value for {col_name}: expected quoted string"
            ))),
        }
    }

    fn parse_string_or_status_val(
        &mut self,
        col: WorkerCol,
        col_name: &str,
    ) -> Result<String, Status> {
        match self.peek().cloned() {
            Some(WTok::Str(s)) => {
                self.pos += 1;
                if s.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "{col_name} cannot be empty"
                    )));
                }
                Ok(s)
            }
            Some(WTok::Num(n)) if col == WorkerCol::WorkerStatus => {
                self.pos += 1;
                Ok(n)
            }
            Some(WTok::Ident(ident))
                if col == WorkerCol::WorkerStatus
                    && normalize_worker_status_query_val(&ident).is_some() =>
            {
                self.pos += 1;
                Ok(ident)
            }
            _ => Err(Status::invalid_argument(format!(
                "invalid value for {col_name}: expected quoted string"
            ))),
        }
    }

    fn parse_time_val(&mut self, col_name: &str) -> Result<i128, Status> {
        match self.peek().cloned() {
            Some(WTok::Str(s)) => {
                self.pos += 1;
                parse_worker_timestamp_nanos(&s)
            }
            Some(WTok::Num(n)) => {
                self.pos += 1;
                parse_worker_timestamp_nanos(&n)
            }
            _ => Err(Status::invalid_argument(format!(
                "invalid value for {col_name}: expected RFC3339 timestamp string"
            ))),
        }
    }
}

pub(crate) fn compile_worker_query(raw_query: &str) -> Result<Option<CompiledWorkerQuery>, Status> {
    let trimmed = raw_query.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("where ") || lower.starts_with("select ") {
        return Err(Status::invalid_argument(format!(
            "invalid filter: {trimmed}"
        )));
    }
    let toks = tokenize_worker_sql(trimmed)?;
    if toks.is_empty() {
        return Ok(None);
    }
    let mut parser = WorkerQueryParser {
        toks,
        pos: 0,
        depth: 0,
    };
    let expr = parser.parse_root()?;
    Ok(Some(CompiledWorkerQuery { expr }))
}

pub(crate) fn validate_worker_query(raw_query: &str) -> Result<(), Status> {
    compile_worker_query(raw_query).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flux_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
    use flux_proto::temporal::api::worker::v1::{
        environment_info::{
            platform::Variant, runtime::RuntimeType, Architecture, MacOsPlatform, Platform, Runtime,
        },
        EnvironmentInfo, PluginInfo, StorageDriverInfo, WorkerHostInfo,
    };

    fn sample_hb(key: &str, tq: &str, status: i32, hb_sec: i64) -> worker_v1::WorkerHeartbeat {
        worker_v1::WorkerHeartbeat {
            worker_instance_key: key.to_string(),
            worker_identity: format!("ident-{key}"),
            host_info: Some(WorkerHostInfo {
                host_name: format!("host-{key}"),
                worker_grouping_key: "group-shared".to_string(),
                process_id: "4242".to_string(),
                current_host_cpu_usage: 0.25,
                current_host_mem_usage: 0.5,
            }),
            task_queue: tq.to_string(),
            deployment_version: Some(WorkerDeploymentVersion {
                deployment_name: "orders-svc".to_string(),
                build_id: "v2.1.0".to_string(),
            }),
            sdk_name: "temporal-go".to_string(),
            sdk_version: "1.52.0".to_string(),
            status,
            start_time: Some(ProtoTimestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            heartbeat_time: Some(ProtoTimestamp {
                seconds: hb_sec,
                nanos: 0,
            }),
            plugins: vec![PluginInfo {
                name: "otel".to_string(),
                version: "1.0.0".to_string(),
            }],
            drivers: vec![StorageDriverInfo {
                r#type: "s3".to_string(),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn worker_registry_preserves_initial_environment_and_prevents_stale_status_regression() {
        let reg = WorkerHeartbeatRegistry::new();
        let mut first = sample_hb("w-1", "tq-a", WorkerStatus::Running as i32, 1_700_000_010);
        first.environment = Some(EnvironmentInfo {
            runtimes: vec![Runtime {
                r#type: RuntimeType::Go as i32,
                version: "go1.23".to_string(),
            }],
            hosting_environments: Vec::new(),
            platform: Some(Platform {
                variant: Some(Variant::Macos(MacOsPlatform {
                    version: "15.0".to_string(),
                    architecture: Architecture::Arm64 as i32,
                })),
            }),
        });
        reg.upsert_batch("default", &[first], 1_000);

        // Subsequent heartbeat omits `environment` (matching Go/Rust SDK behavior) and advances timestamp.
        let second = sample_hb("w-1", "tq-a", WorkerStatus::ShuttingDown as i32, 1_700_000_020);
        assert!(second.environment.is_none());
        reg.upsert_batch("default", &[second], 2_000);

        // Out-of-order delayed `RUNNING` heartbeat with older `heartbeat_time` must NOT overwrite `SHUTTING_DOWN`.
        let delayed_stale = sample_hb("w-1", "tq-a", WorkerStatus::Running as i32, 1_700_000_015);
        reg.upsert_batch("default", &[delayed_stale], 2_500);

        let stored = reg.get_worker("default", "w-1", 3_000).expect("worker present");
        assert_eq!(stored.status, WorkerStatus::ShuttingDown as i32);
        assert_eq!(stored.heartbeat_time.unwrap().seconds, 1_700_000_020);
        assert!(
            stored.environment.is_some(),
            "initial EnvironmentInfo must be preserved across subsequent heartbeats"
        );

        // TTL expiry after 10 minutes removes stale entry.
        assert!(
            reg.get_worker("default", "w-1", 2_500 + WORKER_HEARTBEAT_TTL_MS + 1)
                .is_none()
        );
    }

    #[test]
    fn worker_query_evaluator_covers_temporal_predicates_and_rejects_invalid_queries() {
        let hb_a = sample_hb("wik-a", "orders-tq", WorkerStatus::Running as i32, 1_700_000_100);
        let mut hb_b = sample_hb(
            "wik-b",
            "payments-tq",
            WorkerStatus::ShuttingDown as i32,
            1_700_000_200,
        );
        hb_b.deployment_version = None;

        let check = |q: &str, target: &worker_v1::WorkerHeartbeat| -> bool {
            let compiled = compile_worker_query(q).expect(q).expect("non-empty query");
            compiled.matches(target)
        };

        assert!(check("WorkerInstanceKey = \"wik-a\"", &hb_a));
        assert!(!check("WorkerInstanceKey = \"wik-b\"", &hb_a));
        assert!(check("TaskQueue = 'orders-tq' AND Status = 'Running'", &hb_a));
        assert!(check(
            "TaskQueue = 'payments-tq' AND WorkerStatus = 'WORKER_STATUS_SHUTTING_DOWN'",
            &hb_b
        ));
        assert!(check("`Status` IN ('Running', 'ShuttingDown')", &hb_b));
        assert!(!check("Status = 'NotRunning'", &hb_a));
        assert!(check("DeploymentName = 'orders-svc' AND BuildId = 'v2.1.0'", &hb_a));
        assert!(check("DeploymentName IS NULL", &hb_b));
        assert!(check("DeploymentName IS NOT NULL", &hb_a));
        assert!(check("TaskQueue STARTS_WITH 'ord'", &hb_a));
        assert!(check("TaskQueue NOT STARTS_WITH 'pay'", &hb_a));
        assert!(check("HostName != 'other-host' AND SdkName = 'temporal-go'", &hb_a));
        assert!(check(
            "StartTime >= '2023-11-14T22:13:20Z' AND HeartbeatTime BETWEEN '2023-11-14T22:14:00Z' AND '2023-11-14T22:16:00Z'",
            &hb_a
        ));

        for bad in [
            "UnknownField = 'x'",
            "UnknownField IS NULL",
            "TaskQueue = ''",
            "TaskQueue < 'z'",
            "TaskQueue IS TRUE",
            "SELECT * FROM workers",
            "WHERE TaskQueue = 'a'",
            "TaskQueue = 'a' LIMIT 5",
            "StartTime = 'not-a-timestamp'",
        ] {
            assert!(
                compile_worker_query(bad).is_err(),
                "expected invalid_argument for query: {bad}"
            );
        }
    }

    #[test]
    fn worker_pagination_sorts_deterministically_and_validates_tokens() {
        let entries: Vec<CandidateWorkerEntry> = ["w-c", "w-a", "w-b"]
            .into_iter()
            .map(|k| CandidateWorkerEntry {
                worker_instance_key: k.to_string(),
                heartbeat: sample_hb(k, "tq", 1, 100),
                is_real_heartbeat: true,
            })
            .collect();

        let (p1, tok1) = paginate_worker_entries(entries.clone(), 2, &[]).unwrap();
        assert_eq!(p1.len(), 2);
        assert_eq!(p1[0].worker_instance_key, "w-a");
        assert_eq!(p1[1].worker_instance_key, "w-b");
        assert!(!tok1.is_empty());

        let (p2, tok2) = paginate_worker_entries(entries, 2, &tok1).unwrap();
        assert_eq!(p2.len(), 1);
        assert_eq!(p2[0].worker_instance_key, "w-c");
        assert!(tok2.is_empty());

        assert!(paginate_worker_entries(Vec::new(), 10, b"not-json").is_err());
    }
}

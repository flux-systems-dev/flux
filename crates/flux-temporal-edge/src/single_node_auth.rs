//! Single-Node Bearer API Key & Web Console Session Authentication (`SingleNodeAuth`).
//!
//! Community single-node edition (`BUSL-1.1`):
//! - Zero multi-tenant SaaS tier caps, zero monthly action meters, zero control-plane SaaS headers.
//! - Supports open loopback local development or static `--api-key` constant-time bearer verification,
//!   plus `HttpOnly; SameSite=Strict` `flux_ui_session` browser cookies for `/ui/`.
//! - Plan-unlimited single-node `AuthScope` (`64 MiB` payloads + `256 KiB` gRPC framing headroom,
//!   up to `128` Copy-on-Write fork branches per call).

use crate::edge::tokens::ct_eq_bytes;
use crate::grpc_server::{decode_task_token, format_run_id, FluxTemporalClient};
use crate::temporal_proto::*;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tonic::codegen::http::HeaderMap;
use tonic::Status;
use xxhash_rust::xxh3::xxh3_64;

pub const UI_SESSION_COOKIE_NAME: &str = "flux_ui_session";
pub const UI_SESSION_TTL_MS: u64 = 12 * 3_600 * 1_000; // 12 hours
const MAX_ACTIVE_UI_SESSIONS: usize = 4_096;

#[inline]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[inline]
pub fn normalize_tenant_ns(ns: &str) -> String {
    if ns.is_empty() {
        "default".to_string()
    } else {
        ns.to_string()
    }
}

#[inline]
pub fn namespace_id_hash(ns: &str) -> u32 {
    let norm = normalize_tenant_ns(ns);
    (xxh3_64(norm.as_bytes()) as u32).max(1)
}

pub fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    let trimmed = hex.trim();
    if trimmed.len() != 64 || !trimmed.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&trimmed[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

pub fn encode_hex_32(bytes: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn generate_random_hex_token(prefix: &str) -> String {
    let mut seed = [0u8; 32];
    if getrandom::getrandom(&mut seed).is_err() {
        let fallback = now_ms().to_le_bytes();
        seed[..8].copy_from_slice(&fallback);
    }
    let digest = blake3::derive_key("fluxd.single_node.token.v1", &seed);
    format!("{prefix}{}", encode_hex_32(&digest))
}

pub fn extract_cookie_value<'a>(headers: &'a HeaderMap, cookie_name: &str) -> Option<&'a str> {
    for hdr in headers.get_all("cookie") {
        let Ok(raw) = hdr.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let Some((k, v)) = pair.trim().split_once('=') else {
                continue;
            };
            if k.trim() == cookie_name {
                let val = v.trim();
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
    }
    None
}

pub fn is_local_or_container_bridge_peer(peer_ip: IpAddr) -> bool {
    let canon = peer_ip.to_canonical();
    if canon.is_loopback() {
        return true;
    }
    static IN_CONTAINER: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let in_container = *IN_CONTAINER.get_or_init(|| {
        std::path::Path::new("/.dockerenv").exists()
            || std::path::Path::new("/run/.containerenv").exists()
            || std::env::var("FLUX_CONTAINER_DEV")
                .ok()
                .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"))
    });
    if !in_container {
        return false;
    }
    match canon {
        IpAddr::V4(v4) => v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xfe00) == 0xfc00 || v6.is_unicast_link_local(),
    }
}

#[derive(Clone, Debug)]
pub enum ActiveUiCredential {
    LoopbackDev,
    AdminKey,
    SessionHash([u8; 32]),
}

#[derive(Clone, Copy)]
struct UiSessionEntry {
    expires_at_ms: u64,
    created_at_ms: u64,
}

#[derive(Clone, Debug)]
pub enum AuthScope {
    Admin {
        bearer_token: Option<Arc<str>>,
    },
}

impl AuthScope {
    pub const MAX_BLOB_DATA_BYTES: usize = 64 * 1024 * 1024; // 64 MiB maximum user payload size
    pub const TENANT_PROTO_FRAMING_HEADROOM_BYTES: usize = 256 * 1024; // 256 KiB protobuf envelope headroom
    pub const MAX_ADMIN_PAYLOAD_BYTES: usize =
        Self::MAX_BLOB_DATA_BYTES + Self::TENANT_PROTO_FRAMING_HEADROOM_BYTES;
    pub const MAX_SINGLE_NODE_FORK_BRANCHES: u32 = 128;
    pub const GRPC_MESSAGE_TOO_LARGE_PREFIX: &'static str = "grpc: received message larger than max";

    #[inline]
    pub fn bearer_token(&self) -> Option<&str> {
        match self {
            AuthScope::Admin { bearer_token } => bearer_token.as_deref(),
        }
    }

    #[inline]
    pub fn tenant_namespace(&self) -> Option<Arc<str>> {
        None
    }

    pub fn telemetry_identity(&self) -> (String, String, String) {
        match self {
            AuthScope::Admin { bearer_token } => {
                let pfx = bearer_token
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        let p: String = s.chars().take(12).collect();
                        format!("{p}...")
                    })
                    .unwrap_or_else(|| "single-node".to_string());
                ("single-node".to_string(), "*".to_string(), pfx)
            }
        }
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_namespace(&self, _requested_ns: &str) -> Result<(), Status> {
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_task_token(&self, token: &[u8]) -> Result<(), Status> {
        let _ = decode_task_token(token)?;
        Ok(())
    }

    #[inline]
    pub fn max_payload_bytes(&self) -> usize {
        Self::MAX_BLOB_DATA_BYTES
    }

    #[allow(clippy::result_large_err)]
    pub fn message_too_large(byte_len: usize, limit_bytes: usize, limit_name: &str) -> Status {
        Status::resource_exhausted(format!(
            "{} ({byte_len} vs. {limit_bytes}): {limit_name}",
            Self::GRPC_MESSAGE_TOO_LARGE_PREFIX
        ))
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_blob_size(&self, blob_bytes: usize) -> Result<(), Status> {
        if blob_bytes <= Self::MAX_BLOB_DATA_BYTES {
            return Ok(());
        }
        Err(Status::invalid_argument(format!(
            "Blob data size ({blob_bytes} bytes) exceeds maximum limit (64 MiB)"
        )))
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_payload_size(&self, byte_len: usize) -> Result<(), Status> {
        if byte_len <= Self::MAX_ADMIN_PAYLOAD_BYTES {
            return Ok(());
        }
        Err(Self::message_too_large(
            byte_len,
            Self::MAX_ADMIN_PAYLOAD_BYTES,
            "64 MiB maximum payload limit",
        ))
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_fork_branches(&self, branch_count: u32) -> Result<(), Status> {
        if branch_count <= Self::MAX_SINGLE_NODE_FORK_BRANCHES {
            return Ok(());
        }
        Err(Status::resource_exhausted(format!(
            "fork({branch_count}) exceeds single-node maximum branch limit ({})",
            Self::MAX_SINGLE_NODE_FORK_BRANCHES
        )))
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_rate_limit(
        &self,
        _rpc_method_short: &str,
        _is_forwarded: bool,
    ) -> Result<(), Status> {
        Ok(())
    }

    #[inline]
    pub fn refund_billable_actions(&self, _count: u64) {}

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn charge_billable_actions(&self, _count: u64) -> Result<(), Status> {
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn charge_billable_actions_guarded(
        &self,
        _count: u64,
    ) -> Result<BillableActionGuard, Status> {
        Ok(BillableActionGuard::noop())
    }
}

pub struct BillableActionGuard;

impl BillableActionGuard {
    #[inline]
    pub fn noop() -> Self {
        Self
    }

    #[inline]
    pub fn commit(&mut self) {}
}

struct SingleNodeAuthInner {
    persist_dir: Option<PathBuf>,
    namespaces_file: Option<PathBuf>,
    namespaces: RwLock<HashSet<String>>,
    sessions: RwLock<HashMap<[u8; 32], UiSessionEntry>>,
    internal_loopback_key: Arc<str>,
}

#[derive(Clone)]
pub struct SingleNodeAuth {
    inner: Arc<SingleNodeAuthInner>,
}

impl std::fmt::Debug for SingleNodeAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SingleNodeAuth").finish()
    }
}

impl Default for SingleNodeAuth {
    fn default() -> Self {
        Self::new(None)
    }
}

impl SingleNodeAuth {
    pub fn new(persist_dir: Option<PathBuf>) -> Self {
        let mut ns_set = HashSet::from(["default".to_string()]);
        let ns_file = persist_dir.as_ref().map(|d| d.join("flux.namespaces.txt"));
        if let Some(ref p) = ns_file {
            if let Ok(raw) = std::fs::read_to_string(p) {
                for line in raw.lines() {
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        ns_set.insert(trimmed.to_string());
                    }
                }
            }
        }
        Self {
            inner: Arc::new(SingleNodeAuthInner {
                persist_dir,
                namespaces_file: ns_file,
                namespaces: RwLock::new(ns_set),
                sessions: RwLock::new(HashMap::new()),
                internal_loopback_key: Arc::from(
                    generate_random_hex_token("flx_internal_").as_str(),
                ),
            }),
        }
    }

    pub fn open_in_data_dir(data_dir: &Path) -> Self {
        let _ = std::fs::create_dir_all(data_dir);
        Self::new(Some(data_dir.to_path_buf()))
    }

    #[inline]
    pub fn persist_data_dir(&self) -> Option<PathBuf> {
        self.inner.persist_dir.clone()
    }

    #[inline]
    pub fn internal_loopback_key(&self) -> &str {
        &self.inner.internal_loopback_key
    }

    #[inline]
    pub fn requires_auth(&self) -> bool {
        false
    }

    pub fn save_to_disk(&self) -> std::io::Result<()> {
        let Some(ref path) = self.inner.namespaces_file else {
            return Ok(());
        };
        let mut names: Vec<String> = self
            .inner
            .namespaces
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        names.sort();
        let mut body = String::new();
        for n in names {
            body.push_str(&n);
            body.push('\n');
        }
        std::fs::write(path, body)
    }

    pub fn register_namespace(&self, ns: &str) -> std::io::Result<()> {
        let norm = normalize_tenant_ns(ns.trim());
        {
            let mut g = self
                .inner
                .namespaces
                .write()
                .unwrap_or_else(|e| e.into_inner());
            g.insert(norm);
        }
        self.save_to_disk()
    }

    pub fn list_namespaces(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .inner
            .namespaces
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        out.sort();
        out
    }

    pub fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
        if let Some(auth_val) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
            let trimmed = auth_val.trim();
            let tok = if trimmed.len() >= 7
                && trimmed.as_bytes()[..7].eq_ignore_ascii_case(b"bearer ")
            {
                trimmed[7..].trim()
            } else {
                trimmed
            };
            if !tok.is_empty() {
                return Some(tok);
            }
        }
        for hdr_name in &["temporal-api-key", "x-api-key", "x-flux-api-key"] {
            if let Some(val) = headers.get(*hdr_name).and_then(|v| v.to_str().ok()) {
                let tok = val.trim();
                if !tok.is_empty() {
                    return Some(tok);
                }
            }
        }
        None
    }

    #[allow(clippy::result_large_err)]
    pub fn authenticate_grpc(
        &self,
        headers: &HeaderMap,
        admin_api_key: Option<&str>,
    ) -> Result<(AuthScope, Option<String>), Status> {
        let expected_admin = admin_api_key.map(str::trim).filter(|s| !s.is_empty());
        if let Some(tok) = Self::extract_bearer_token(headers) {
            if ct_eq_bytes(tok.as_bytes(), self.inner.internal_loopback_key.as_bytes()) {
                return Ok((
                    AuthScope::Admin {
                        bearer_token: Some(Arc::from(tok)),
                    },
                    Some(tok.to_string()),
                ));
            }
            if let Some(expected) = expected_admin {
                if ct_eq_bytes(tok.as_bytes(), expected.as_bytes()) {
                    return Ok((
                        AuthScope::Admin {
                            bearer_token: Some(Arc::from(tok)),
                        },
                        Some(tok.to_string()),
                    ));
                }
                return Err(Status::unauthenticated(
                    "invalid API key (pass Authorization: Bearer <key>)",
                ));
            }
            return Ok((
                AuthScope::Admin {
                    bearer_token: Some(Arc::from(tok)),
                },
                Some(tok.to_string()),
            ));
        }
        if expected_admin.is_some() {
            return Err(Status::unauthenticated(
                "missing API key (pass Authorization: Bearer <key>)",
            ));
        }
        Ok((AuthScope::Admin { bearer_token: None }, None))
    }

    pub fn issue_ui_session(&self, _scope: &AuthScope) -> String {
        let raw_token = generate_random_hex_token("flxsess_");
        let sess_hash = *blake3::hash(raw_token.as_bytes()).as_bytes();
        let now = now_ms();
        let mut sessions = self
            .inner
            .sessions
            .write()
            .unwrap_or_else(|e| e.into_inner());
        sessions.retain(|_, v| v.expires_at_ms > now);
        if sessions.len() >= MAX_ACTIVE_UI_SESSIONS {
            if let Some(oldest_key) = sessions
                .iter()
                .min_by_key(|(_, v)| v.created_at_ms)
                .map(|(k, _)| *k)
            {
                sessions.remove(&oldest_key);
            }
        }
        sessions.insert(
            sess_hash,
            UiSessionEntry {
                expires_at_ms: now.saturating_add(UI_SESSION_TTL_MS),
                created_at_ms: now,
            },
        );
        raw_token
    }

    pub fn revoke_ui_session(&self, raw_token: &str) -> bool {
        let trimmed = raw_token.trim();
        if trimmed.is_empty() {
            return false;
        }
        let sess_hash = *blake3::hash(trimmed.as_bytes()).as_bytes();
        self.inner
            .sessions
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&sess_hash)
            .is_some()
    }

    #[allow(clippy::result_large_err)]
    pub fn authenticate_ui_http(
        &self,
        headers: &HeaderMap,
        admin_api_key: Option<&str>,
    ) -> Result<(AuthScope, ActiveUiCredential), Status> {
        if Self::extract_bearer_token(headers).is_none() {
            if let Some(cookie_tok) = extract_cookie_value(headers, UI_SESSION_COOKIE_NAME) {
                let sess_hash = *blake3::hash(cookie_tok.as_bytes()).as_bytes();
                let now = now_ms();
                let sess_opt = self
                    .inner
                    .sessions
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&sess_hash)
                    .copied();
                let Some(sess) = sess_opt else {
                    return Err(Status::unauthenticated(
                        "UI session expired or logged out; please sign in again",
                    ));
                };
                if sess.expires_at_ms <= now {
                    self.inner
                        .sessions
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&sess_hash);
                    return Err(Status::unauthenticated(
                        "UI session expired; please sign in again",
                    ));
                }
                return Ok((
                    AuthScope::Admin { bearer_token: None },
                    ActiveUiCredential::SessionHash(sess_hash),
                ));
            }
        }
        let (scope, verified_tok) = self.authenticate_grpc(headers, admin_api_key)?;
        let cred = if verified_tok.is_some() {
            ActiveUiCredential::AdminKey
        } else {
            ActiveUiCredential::LoopbackDev
        };
        Ok((scope, cred))
    }

    #[inline]
    pub fn is_ui_credential_valid(&self, cred: &ActiveUiCredential) -> bool {
        match cred {
            ActiveUiCredential::LoopbackDev | ActiveUiCredential::AdminKey => true,
            ActiveUiCredential::SessionHash(sess_hash) => {
                let now = now_ms();
                self.inner
                    .sessions
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(sess_hash)
                    .is_some_and(|s| s.expires_at_ms > now)
            }
        }
    }

    pub fn check_admin_bearer_headers(
        &self,
        headers: &HeaderMap,
        admin_api_key: Option<&str>,
    ) -> bool {
        if let Some(tok) = Self::extract_bearer_token(headers) {
            if let Some(expected) = admin_api_key.map(str::trim).filter(|s| !s.is_empty()) {
                if ct_eq_bytes(tok.as_bytes(), expected.as_bytes()) {
                    return true;
                }
            }
            if ct_eq_bytes(tok.as_bytes(), self.inner.internal_loopback_key.as_bytes()) {
                return true;
            }
        }
        false
    }

    pub fn check_control_plane_headers_with_admin(
        &self,
        headers: &HeaderMap,
        peer_ip: IpAddr,
        admin_api_key: Option<&str>,
    ) -> bool {
        if admin_api_key.is_some_and(|s| !s.trim().is_empty()) {
            return self.check_admin_bearer_headers(headers, admin_api_key);
        }
        is_local_or_container_bridge_peer(peer_ip)
    }

    pub fn check_http_observability_headers(
        &self,
        headers: &HeaderMap,
        peer_ip: IpAddr,
        admin_api_key: Option<&str>,
    ) -> bool {
        if self.check_control_plane_headers_with_admin(headers, peer_ip, admin_api_key) {
            return true;
        }
        self.check_admin_bearer_headers(headers, admin_api_key)
    }
}

fn json_esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

/// Runs a multi-step + `4 KiB` CAS + `ForkWorkflowExecution(8)` + `PruneWorkflowBranches(7)`
/// demo workflow over gRPC inside `namespace` for the built-in Web Console 1-click demo runner.
pub async fn run_cloud_demo_workflow(
    local_grpc_url: &str,
    admin_api_key: Option<&str>,
    namespace: &str,
) -> Result<String, String> {
    let ns = normalize_tenant_ns(namespace.trim());
    let fork_count = 8u32;
    let t0 = Instant::now();
    let endpoint =
        if local_grpc_url.starts_with("http://") || local_grpc_url.starts_with("https://") {
            local_grpc_url.replace("0.0.0.0", "127.0.0.1")
        } else {
            format!("http://{}", local_grpc_url.replace("0.0.0.0", "127.0.0.1"))
        };

    let mut client = FluxTemporalClient::connect(endpoint)
        .await
        .map_err(|e| format!("gRPC connect failed: {e}"))?
        .with_api_key(admin_api_key.map(|s| s.to_string()));

    let suffix = now_ms() % 1_000_000;
    let wf_id = format!("swe-agent-demo-{suffix}");
    let tq = format!("local-demo-tq-{suffix}");

    let repo_blob = format!(
        "{{\"repo\":\"payments-service\",\"namespace\":\"{}\",\"ast_snapshot\":\"{}\"}}",
        json_esc(&ns),
        "fn settle_invoice() -> Result<Receipt> { /* verified */ } ".repeat(80)
    )
    .into_bytes();

    let start_resp = client
        .start_workflow(StartWorkflowExecutionRequest {
            namespace: ns.clone(),
            workflow_id: wf_id.clone(),
            workflow_type: Some(WorkflowType {
                name: "SpeculativeSweAgent".to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: tq.clone(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            input: Some(Payloads::from_single_bytes(repo_blob.clone())),
            request_id: format!("req-{wf_id}"),
            ..Default::default()
        })
        .await
        .map_err(|e| format!("StartWorkflow failed: {}", e.message()))?;

    let trunk_run_id = start_resp.run_id.clone();

    let trunk_tools = ["index_repo_ast", "run_baseline_tests", "synthesize_patch_plan"];
    for (step_idx, tool_name) in trunk_tools.iter().enumerate() {
        let wft = client
            .poll_workflow_task(PollWorkflowTaskQueueRequest {
                namespace: ns.clone(),
                task_queue: Some(TaskQueue {
                    name: tq.clone(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "flux-demo-worker".to_string(),
                ..Default::default()
            })
            .await
            .map_err(|e| format!("PollWFT failed: {}", e.message()))?;

        let act_id = (step_idx + 1).to_string();
        client
            .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
                task_token: wft.task_token,
                commands: vec![Command {
                    command_type: COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                    attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
                        ScheduleActivityTaskCommandAttributes {
                            activity_id: act_id.clone(),
                            activity_type: Some(ActivityType {
                                name: (*tool_name).to_string(),
                            }),
                            task_queue: Some(TaskQueue {
                                name: tq.clone(),
                                kind: TASK_QUEUE_KIND_NORMAL,
                                ..Default::default()
                            }),
                            input: Some(Payloads::from_single_bytes(if step_idx == 0 {
                                repo_blob.clone()
                            } else {
                                format!("{{\"tool\":\"{tool_name}\",\"step\":{}}}", step_idx + 1)
                                    .into_bytes()
                            })),
                            schedule_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                            start_to_close_timeout: Some(ProtoDuration::from_millis(30_000)),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }],
                identity: "flux-demo-worker".to_string(),
                namespace: ns.clone(),
                ..Default::default()
            })
            .await
            .map_err(|e| format!("CompleteWFT failed: {}", e.message()))?;

        let act = client
            .poll_activity_task(PollActivityTaskQueueRequest {
                namespace: ns.clone(),
                task_queue: Some(TaskQueue {
                    name: tq.clone(),
                    kind: TASK_QUEUE_KIND_NORMAL,
                    ..Default::default()
                }),
                identity: "flux-demo-worker".to_string(),
                ..Default::default()
            })
            .await
            .map_err(|e| format!("PollActivity failed: {}", e.message()))?;

        client
            .respond_activity_task_completed(RespondActivityTaskCompletedRequest {
                task_token: act.task_token,
                result: Some(Payloads::from_single_bytes(
                    format!("{{\"ok\":true,\"tool\":\"{tool_name}\"}}").into_bytes(),
                )),
                identity: "flux-demo-worker".to_string(),
                namespace: ns.clone(),
                ..Default::default()
            })
            .await
            .map_err(|e| format!("CompleteActivity failed: {}", e.message()))?;
    }

    let fork_resp = client
        .fork_workflow_execution(ForkWorkflowExecutionRequest {
            namespace: ns.clone(),
            parent_execution: Some(WorkflowExecution {
                workflow_id: wf_id.clone(),
                run_id: trunk_run_id.clone(),
            }),
            branch_count: fork_count,
            request_id: format!("fork{fork_count}-{wf_id}"),
            wake_sleeping_timers: false,
        })
        .await
        .map_err(|e| format!("ForkWorkflow({fork_count}) failed: {}", e.message()))?;

    let winner_idx = 2usize;
    let winner_exec = fork_resp
        .child_executions
        .get(winner_idx)
        .cloned()
        .unwrap_or(WorkflowExecution {
            workflow_id: wf_id.clone(),
            run_id: format_run_id((winner_idx as u32) + 1),
        });

    let mut losers: Vec<WorkflowExecution> = fork_resp
        .child_executions
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != winner_idx)
        .map(|(_, e)| e.clone())
        .collect();
    losers.push(WorkflowExecution {
        workflow_id: wf_id.clone(),
        run_id: trunk_run_id.clone(),
    });

    let prune_resp = client
        .prune_workflow_branches(PruneWorkflowBranchesRequest {
            namespace: ns.clone(),
            executions_to_prune: losers,
        })
        .await
        .map_err(|e| format!("PruneBranches failed: {}", e.message()))?;

    let win_wft = client
        .poll_workflow_task(PollWorkflowTaskQueueRequest {
            namespace: ns.clone(),
            task_queue: Some(TaskQueue {
                name: tq.clone(),
                kind: TASK_QUEUE_KIND_NORMAL,
                ..Default::default()
            }),
            identity: "flux-demo-worker".to_string(),
            ..Default::default()
        })
        .await
        .map_err(|e| format!("Poll winner WFT failed: {}", e.message()))?;

    client
        .respond_workflow_task_completed(RespondWorkflowTaskCompletedRequest {
            task_token: win_wft.task_token,
            commands: vec![Command {
                command_type: COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(Payloads::from_single_bytes(
                                b"{\"winning_branch\":3,\"score\":100,\"tests_passed\":\"7/7\"}"
                                    .to_vec(),
                            )),
                        },
                    ),
                ),
                ..Default::default()
            }],
            identity: "flux-demo-worker".to_string(),
            namespace: ns.clone(),
            ..Default::default()
        })
        .await
        .map_err(|e| format!("Complete winner workflow failed: {}", e.message()))?;

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    Ok(format!(
        "{{\"ok\":true,\"namespace\":\"{}\",\"workflow_id\":\"{}\",\"trunk_run_id\":\"{}\",\"winner_run_id\":\"{}\",\"fork_latency_ns\":{},\"branches_forked\":{},\"branches_pruned\":{},\"total_ms\":{:.2}}}\n",
        json_esc(&ns),
        json_esc(&wf_id),
        json_esc(&trunk_run_id),
        json_esc(&winner_exec.run_id),
        fork_resp.fork_latency_ns,
        fork_count,
        prune_resp.pruned_count,
        elapsed_ms
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_node_auth_64mib_limits_128_fork_branches_and_session_lifecycle() {
        let tmp = std::env::temp_dir().join(format!("flux_sn_auth_test_{}", now_ms()));
        let _ = std::fs::remove_dir_all(&tmp);
        let auth = SingleNodeAuth::open_in_data_dir(&tmp);
        auth.register_namespace("analytics").unwrap();

        let reloaded = SingleNodeAuth::open_in_data_dir(&tmp);
        assert!(reloaded.list_namespaces().contains(&"analytics".to_string()));
        assert!(reloaded.list_namespaces().contains(&"default".to_string()));

        // Bearer API key verification
        let mut h = HeaderMap::new();
        assert!(auth.authenticate_grpc(&h, Some("secret-key-1")).is_err());
        h.insert("authorization", "Bearer wrong-key".parse().unwrap());
        assert!(auth.authenticate_grpc(&h, Some("secret-key-1")).is_err());
        h.insert("authorization", "Bearer secret-key-1".parse().unwrap());
        let (scope, _) = auth.authenticate_grpc(&h, Some("secret-key-1")).unwrap();

        // 64 MiB payload + 128 fork branches limits
        assert_eq!(scope.max_payload_bytes(), 64 * 1024 * 1024);
        assert!(scope.check_blob_size(64 * 1024 * 1024).is_ok());
        assert!(scope.check_blob_size(64 * 1024 * 1024 + 1).is_err());
        assert!(scope.check_payload_size(AuthScope::MAX_ADMIN_PAYLOAD_BYTES).is_ok());
        assert!(scope
            .check_payload_size(AuthScope::MAX_ADMIN_PAYLOAD_BYTES + 1)
            .is_err());
        assert!(scope.check_fork_branches(128).is_ok());
        assert!(scope.check_fork_branches(129).is_err());

        // UI session cookie issuance & revocation
        let sess_tok = auth.issue_ui_session(&scope);
        let mut ch = HeaderMap::new();
        ch.insert(
            "cookie",
            format!("{UI_SESSION_COOKIE_NAME}={sess_tok}").parse().unwrap(),
        );
        let (_, cred) = auth.authenticate_ui_http(&ch, Some("secret-key-1")).unwrap();
        assert!(auth.is_ui_credential_valid(&cred));
        assert!(auth.revoke_ui_session(&sess_tok));
        assert!(!auth.is_ui_credential_valid(&cred));
        assert!(auth.authenticate_ui_http(&ch, Some("secret-key-1")).is_err());

        let _ = std::fs::remove_dir_all(&tmp);
    }
}

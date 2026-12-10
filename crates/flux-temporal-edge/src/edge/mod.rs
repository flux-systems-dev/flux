//! Modularized single-node Flux Temporal Edge components (`tokens`, `visibility_filter`, `http_server`).

use flux_core::ReplicationMsg;
use tonic::Status;

pub mod http_server;
pub mod tokens;
pub mod visibility_filter;

#[inline]
pub(crate) fn json_escape_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// No-op single-node admission guard (Community BUSL-1.1 edition has zero license cryptography or expiration timebombs).
#[derive(Clone, Copy, Debug, Default)]
pub struct LicenseGuard;

impl LicenseGuard {
    #[inline]
    pub fn disabled() -> Self {
        Self
    }

    #[allow(clippy::result_large_err)]
    #[inline]
    pub fn check_new_workflow_admission(&self) -> Result<(), Status> {
        Ok(())
    }

    #[inline]
    pub fn format_status_json(&self) -> String {
        "{\"enforced\":false,\"edition\":\"community_single_node_busl_1_1\"}\n".to_string()
    }
}

/// No-op single-node peer handle stub (3-AZ VSR replica mesh is physically absent from the public repository).
#[derive(Clone, Copy, Debug, Default)]
pub struct PeerNetBroadcaster;

impl PeerNetBroadcaster {
    #[inline]
    pub fn local_grpc_addr(&self) -> &str {
        ""
    }

    #[inline]
    pub fn discovered_peer_grpc_addrs(&self) -> Vec<String> {
        Vec::new()
    }

    #[inline]
    pub fn broadcast(&self, _shard_id: u32, _msg: &ReplicationMsg) {}

    #[inline]
    pub fn send_to(&self, _target_replica: u8, _shard_id: u32, _msg: ReplicationMsg) {}
}

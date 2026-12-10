//! Domain-separated, consensus-term-fenced, namespace-MAC-authenticated task tokens
//! and cluster-wide cryptographic key derivation.
#![allow(clippy::result_large_err)]

use flux_core::ExecutionKey;
use std::sync::RwLock;
use tonic::Status;
use xxhash_rust::xxh3::xxh3_64;

pub const TOKEN_DOMAIN_WFT: u8 = 1;
pub const TOKEN_DOMAIN_ACTIVITY: u8 = 2;
pub const TOKEN_DOMAIN_QUERY: u8 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedWftToken {
    pub key: ExecutionKey,
    pub wft_epoch: u64,
    pub term: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedQueryToken {
    pub key: ExecutionKey,
    pub query_seq: u64,
}

#[inline]
pub(crate) fn normalize_ns(ns: &str) -> String {
    if ns.is_empty() {
        "default".to_string()
    } else {
        ns.to_string()
    }
}

/// `(task_token_mac_key, cluster_forward_secret_hex, derived_from_plaintext_roster)`
static CLUSTER_CRYPTO_KEYS: RwLock<Option<([u8; 32], String, bool)>> = RwLock::new(None);

#[cfg(not(test))]
fn generate_os_random_seed() -> [u8; 32] {
    let mut entropy = [0u8; 32];
    if getrandom::getrandom(&mut entropy).is_err() {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        use std::time::{SystemTime, UNIX_EPOCH};
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        for chunk in entropy.as_chunks_mut::<8>().0 {
            let mut h = RandomState::new().build_hasher();
            h.write_u64(now_ms);
            *chunk = h.finish().to_le_bytes();
        }
    }
    entropy
}

pub(crate) fn derive_crypto_pair_from_seed(seed: &[u8]) -> ([u8; 32], String) {
    use std::fmt::Write as _;
    let mac_key = blake3::derive_key("flux.task_token.mac.v1", seed);
    let fwd_raw = blake3::derive_key("flux.cluster.forward.secret.v1", seed);
    let mut fwd_hex = String::with_capacity(64);
    for b in &fwd_raw {
        let _ = write!(fwd_hex, "{b:02x}");
    }
    (mac_key, fwd_hex)
}

/// Initialize deterministic cluster-wide task-token MAC key & internal gRPC forwarding secret
/// from an authenticated secret (`FLUX_TASK_TOKEN_SECRET`, `--control-secret`, `--api-key`, or `flux.secret`).
pub fn init_cluster_crypto_secrets(seed: &[u8]) {
    let (mac_key, fwd_hex) = derive_crypto_pair_from_seed(seed);
    if let Ok(mut g) = CLUSTER_CRYPTO_KEYS.write() {
        *g = Some((mac_key, fwd_hex, false));
    }
}

/// Initialize deterministic cluster-wide secrets from a plaintext peer roster ONLY for open
/// single-tenant dev clusters (NEVER allowed to grant `AuthScope::Admin` when auth is enforced).
pub fn init_cluster_crypto_secrets_from_roster(seed: &[u8]) {
    let (mac_key, fwd_hex) = derive_crypto_pair_from_seed(seed);
    if let Ok(mut g) = CLUSTER_CRYPTO_KEYS.write() {
        *g = Some((mac_key, fwd_hex, true));
    }
}

#[inline]
pub(crate) fn current_task_token_mac_key() -> [u8; 32] {
    if let Ok(g) = CLUSTER_CRYPTO_KEYS.read() {
        if let Some((ref k, _, _)) = *g {
            return *k;
        }
    }
    let env_seed = std::env::var("FLUX_TASK_TOKEN_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let (k, fwd, is_roster) = if let Some(ref s) = env_seed {
        let (mk, fh) = derive_crypto_pair_from_seed(s.trim().as_bytes());
        (mk, fh, false)
    } else {
        #[cfg(test)]
        {
            let (mk, fh) = derive_crypto_pair_from_seed(b"track-b-shared-test-cluster-secret");
            (mk, fh, false)
        }
        #[cfg(not(test))]
        {
            let (mk, fh) = derive_crypto_pair_from_seed(&generate_os_random_seed());
            (mk, fh, false)
        }
    };
    if let Ok(mut g) = CLUSTER_CRYPTO_KEYS.write() {
        if let Some((ref existing, _, _)) = *g {
            return *existing;
        }
        *g = Some((k, fwd, is_roster));
    }
    k
}

#[inline]
pub fn current_cluster_forward_secret() -> String {
    let _ = current_task_token_mac_key();
    CLUSTER_CRYPTO_KEYS
        .read()
        .ok()
        .and_then(|g| g.as_ref().map(|(_, s, _)| s.clone()))
        .unwrap_or_default()
}

#[inline]
pub(crate) fn is_cluster_secret_from_plaintext_roster() -> bool {
    CLUSTER_CRYPTO_KEYS
        .read()
        .ok()
        .and_then(|g| g.as_ref().map(|(_, _, is_roster)| *is_roster))
        .unwrap_or(false)
}

#[inline]
pub(crate) fn ct_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[inline]
fn compute_task_token_ns_tag(mac_key: &[u8; 32], namespace: &str) -> [u8; 16] {
    let ns_norm = normalize_ns(namespace);
    let ns_key = blake3::derive_key("flux.task_token.ns.v1", mac_key);
    let h = blake3::keyed_hash(&ns_key, ns_norm.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&h.as_bytes()[0..16]);
    out
}

#[inline]
pub fn encode_task_token_for_ns(namespace: &str, key: ExecutionKey, aux_id: u32) -> Vec<u8> {
    let mut out = vec![0u8; 60];
    out[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
    out[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
    out[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
    out[24..28].copy_from_slice(&aux_id.to_le_bytes());
    let mac_key = current_task_token_mac_key();
    let ns_tag = compute_task_token_ns_tag(&mac_key, namespace);
    out[28..44].copy_from_slice(&ns_tag);
    let tag = blake3::keyed_hash(&mac_key, &out[0..44]);
    out[44..60].copy_from_slice(&tag.as_bytes()[0..16]);
    out
}

#[inline]
pub fn encode_task_token(key: ExecutionKey, aux_id: u32) -> Vec<u8> {
    encode_task_token_for_ns("default", key, aux_id)
}

/// Encode a 76-byte domain-separated, consensus-term-fenced token:
/// `[0..4] ns_id`, `[4..20] root_exec_id`, `[20..24] branch_id`, `[24..28] aux_lo`,
/// `[28] domain`, `[29..32] reserved`, `[32..40] fence_a (u64)`, `[40..44] fence_b (u32)`,
/// `[44..60] ns_tag`, `[60..76] blake3_mac`.
#[inline]
fn encode_domain_fenced_token_for_ns(
    namespace: &str,
    key: ExecutionKey,
    domain: u8,
    aux_lo: u32,
    fence_a: u64,
    fence_b: u32,
) -> Vec<u8> {
    let mut out = vec![0u8; 76];
    out[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
    out[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
    out[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
    out[24..28].copy_from_slice(&aux_lo.to_le_bytes());
    out[28] = domain;
    out[32..40].copy_from_slice(&fence_a.to_le_bytes());
    out[40..44].copy_from_slice(&fence_b.to_le_bytes());
    let mac_key = current_task_token_mac_key();
    let ns_tag = compute_task_token_ns_tag(&mac_key, namespace);
    out[44..60].copy_from_slice(&ns_tag);
    let tag = blake3::keyed_hash(&mac_key, &out[0..60]);
    out[60..76].copy_from_slice(&tag.as_bytes()[0..16]);
    out
}

#[inline]
pub fn encode_fenced_wft_token_for_ns(
    namespace: &str,
    key: ExecutionKey,
    lease_epoch: u32,
    wft_epoch: u64,
    term: u64,
) -> Vec<u8> {
    encode_domain_fenced_token_for_ns(
        namespace,
        key,
        TOKEN_DOMAIN_WFT,
        lease_epoch,
        term,
        wft_epoch as u32,
    )
}

#[inline]
pub fn encode_query_task_token_for_ns(
    namespace: &str,
    key: ExecutionKey,
    query_seq: u64,
) -> Vec<u8> {
    encode_domain_fenced_token_for_ns(
        namespace,
        key,
        TOKEN_DOMAIN_QUERY,
        query_seq as u32,
        query_seq,
        (query_seq >> 32) as u32,
    )
}

#[inline]
pub fn encode_activity_task_token_for_ns(
    namespace: &str,
    key: ExecutionKey,
    act_id: u32,
    term: u64,
    attempt: u32,
) -> Vec<u8> {
    let mut out = vec![0u8; 68];
    out[0..4].copy_from_slice(&key.namespace_id.to_le_bytes());
    out[4..20].copy_from_slice(&key.root_exec_id.to_le_bytes());
    out[20..24].copy_from_slice(&key.branch_id.to_le_bytes());
    out[24..28].copy_from_slice(&act_id.to_le_bytes());
    out[28..32].copy_from_slice(&(term as u32).to_le_bytes());
    out[32..36].copy_from_slice(&attempt.to_le_bytes());
    let mac_key = current_task_token_mac_key();
    let ns_tag = compute_task_token_ns_tag(&mac_key, namespace);
    out[36..52].copy_from_slice(&ns_tag);
    let tag = blake3::keyed_hash(&mac_key, &out[0..52]);
    out[52..68].copy_from_slice(&tag.as_bytes()[0..16]);
    out
}

#[inline]
pub fn encode_activity_task_token(
    key: ExecutionKey,
    act_id: u32,
    term: u64,
    attempt: u32,
) -> Vec<u8> {
    encode_activity_task_token_for_ns("default", key, act_id, term, attempt)
}

#[inline]
pub fn decode_task_token_verified_ns(
    raw: &[u8],
    required_ns: Option<&str>,
) -> Result<(ExecutionKey, u32), Status> {
    let body_len = match raw.len() {
        60 => 28usize,
        68 => 36usize,
        76 => 44usize,
        _ => {
            return Err(Status::invalid_argument(
                "invalid or unsigned task_token length (expected 60/68/76-byte namespace-MAC-signed token)",
            ));
        }
    };
    let mac_key = current_task_token_mac_key();
    let expected = blake3::keyed_hash(&mac_key, &raw[0..body_len + 16]);
    if !ct_eq_bytes(
        &raw[body_len + 16..body_len + 32],
        &expected.as_bytes()[0..16],
    ) {
        return Err(Status::invalid_argument(
            "invalid or tampered task_token MAC",
        ));
    }
    let key = ExecutionKey {
        namespace_id: u32::from_le_bytes(raw[0..4].try_into().unwrap()),
        root_exec_id: u128::from_le_bytes(raw[4..20].try_into().unwrap()),
        branch_id: u32::from_le_bytes(raw[20..24].try_into().unwrap()),
    };
    if let Some(req_ns) = required_ns {
        let ns_norm = normalize_ns(req_ns);
        let expected_ns_id = (xxh3_64(ns_norm.as_bytes()) as u32).max(1);
        let expected_ns_tag = compute_task_token_ns_tag(&mac_key, &ns_norm);
        if key.namespace_id != expected_ns_id
            || !ct_eq_bytes(&raw[body_len..body_len + 16], &expected_ns_tag)
        {
            return Err(Status::permission_denied(
                "task_token belongs to a different tenant namespace",
            ));
        }
    }
    let aux_id = u32::from_le_bytes(raw[24..28].try_into().unwrap());
    Ok((key, aux_id))
}

#[inline]
pub fn decode_task_token(raw: &[u8]) -> Result<(ExecutionKey, u32), Status> {
    decode_task_token_verified_ns(raw, None)
}

#[inline]
pub fn decode_fenced_wft_token(
    raw: &[u8],
    required_ns: Option<&str>,
) -> Result<DecodedWftToken, Status> {
    let (key, aux_lo) = decode_task_token_verified_ns(raw, required_ns)?;
    if raw.len() != 76 || raw[28] != TOKEN_DOMAIN_WFT {
        return Err(Status::invalid_argument(
            "task_token is not a valid workflow task token",
        ));
    }
    let term = u64::from_le_bytes(raw[32..40].try_into().unwrap());
    let wft_epoch = u32::from_le_bytes(raw[40..44].try_into().unwrap()) as u64;
    let _ = aux_lo;
    Ok(DecodedWftToken {
        key,
        wft_epoch,
        term,
    })
}

#[inline]
pub fn decode_query_task_token(
    raw: &[u8],
    required_ns: Option<&str>,
) -> Result<DecodedQueryToken, Status> {
    let (key, _) = decode_task_token_verified_ns(raw, required_ns)?;
    if raw.len() != 76 || raw[28] != TOKEN_DOMAIN_QUERY {
        return Err(Status::invalid_argument(
            "task_token is not a valid query task token",
        ));
    }
    let query_seq = u64::from_le_bytes(raw[32..40].try_into().unwrap());
    Ok(DecodedQueryToken { key, query_seq })
}

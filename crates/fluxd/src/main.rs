//! `fluxd`: Single-node bare-metal durable execution server (BUSL-1.1)
//! speaking drop-in Temporal gRPC (`:7233`) with built-in NVMe WAL, 64 MiB BLAKE3 CAS,
//! Copy-on-Write `workflow.fork(N)` & `prune`, Web UI (`/ui/`), and Prometheus `/metrics`.

use clap::{Args, Parser, Subcommand};
use flux_core::ShardConfig;
#[cfg(target_os = "linux")]
use flux_io::UringDriver;
#[cfg(target_os = "macos")]
use flux_io::{DarwinDriver, DurabilityMode};
use flux_temporal_edge::{
    format_run_id, init_cluster_crypto_secrets, set_internal_grpc_tls_ca_pem,
    spawn_http_status_and_control_server_with_obs, EdgeObservabilityState, FluxTemporalClient,
    ForkWorkflowExecutionRequest, LicenseGuard, PruneWorkflowBranchesRequest, ShardEdgeHandle,
    SingleNodeAuth, TemporalWorkflowServiceServer, WorkflowExecution,
};
use fs2::FileExt;
use rustls::pki_types::pem::{Error as PemError, PemObject as _};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context as TaskContext, Poll as TaskPoll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::transport::Server;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn ensure_rustls_ring_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[derive(Parser, Debug)]
#[command(
    name = "fluxd",
    version = "0.1.0",
    about = "Single-Node Bare-Metal Temporal-Compatible Durable Execution Server (BUSL-1.1)"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    #[command(flatten)]
    server: ServerArgs,
}

#[derive(Args, Clone, Debug, Default)]
struct ServerArgs {
    /// Explicit gRPC listen address (default: 127.0.0.1:7233)
    #[arg(long)]
    listen: Option<String>,

    /// Local gRPC port override (preserves listen host IP)
    #[arg(long)]
    port: Option<u16>,

    /// Local Web Console & HTTP port override (preserves metrics-listen host IP)
    #[arg(long)]
    ui_port: Option<u16>,

    /// Advertised local gRPC URL
    #[arg(long, alias = "advertise")]
    advertise_addr: Option<String>,

    /// Storage directory (default: ./flux-data, or ./.flux-dev in `fluxd dev`)
    #[arg(long, env = "FLUX_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// CPU core ID for single-shard pinning (default: 0)
    #[arg(long, default_value_t = 0)]
    core: usize,

    /// HTTP console, metrics & health probe listen address (default in dev: 127.0.0.1:9090)
    #[arg(long, env = "FLUX_METRICS_LISTEN")]
    metrics_listen: Option<SocketAddr>,

    /// Optional bearer API key
    #[arg(long, env = "FLUX_API_KEY")]
    api_key: Option<String>,

    /// Initial BLAKE3 CAS arena size in MiB (default: 256)
    #[arg(long, env = "FLUX_CAS_ARENA_MB", default_value_t = 256)]
    cas_arena_mb: u64,

    /// Maximum auto-grow BLAKE3 CAS arena size in MiB (default: 4096; always >= --cas-arena-mb)
    #[arg(long, env = "FLUX_MAX_CAS_ARENA_MB", default_value_t = 4096)]
    max_cas_arena_mb: u64,

    /// Per-shard in-RAM CAS read cache budget in MiB (default: auto = 25% of --cas-arena-mb capped at 64 MiB; 0 disables)
    #[arg(long, env = "FLUX_CAS_CACHE_MB")]
    cas_cache_mb: Option<u64>,

    /// WAL segment size in MiB (min: 1)
    #[arg(long, env = "FLUX_WAL_SEGMENT_MB")]
    wal_segment_mb: Option<u64>,

    /// Max hot slab executions (min: 8)
    #[arg(long, env = "FLUX_MAX_HOT_EXECUTIONS")]
    max_hot_executions: Option<u32>,

    /// Max hot DAG steps (min: 32)
    #[arg(long, env = "FLUX_MAX_HOT_STEPS")]
    max_hot_steps: Option<u32>,

    /// Cold sleep tier segment size in MiB (1 slot = 8 KiB; default: 16 MiB)
    #[arg(long, env = "FLUX_COLD_TIER_MB")]
    cold_tier_mb: Option<u64>,

    /// TLS 1.3 server certificate PEM for gRPC
    #[arg(long, env = "FLUX_TLS_CERT")]
    tls_cert: Option<PathBuf>,

    /// TLS 1.3 server private key PEM for gRPC
    #[arg(long, env = "FLUX_TLS_KEY")]
    tls_key: Option<PathBuf>,

    /// Optional mTLS client CA certificate PEM for gRPC
    #[arg(long, env = "FLUX_TLS_CLIENT_CA")]
    tls_client_ca: Option<PathBuf>,

    /// Enforce strict O_DSYNC/F_FULLFSYNC in `fluxd dev` mode
    #[arg(long)]
    strict_sync: bool,

    /// Disable strict O_DSYNC/F_FULLFSYNC for fast local testing
    #[arg(long)]
    fast_dev_nosync: bool,

    /// Additional namespace to pre-register on boot alongside `default`
    #[arg(long, env = "FLUX_NAMESPACE")]
    namespace: Option<String>,

    /// Auto-create unregistered namespaces on first RPC instead of returning NOT_FOUND
    #[arg(long, env = "FLUX_AUTO_CREATE_NAMESPACES")]
    auto_create_namespaces: bool,
}

#[derive(Subcommand, Debug)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    /// Start local single-node server (defaults to ./.flux-dev and Web UI on :9090)
    Dev(ServerArgs),

    /// Query node & shard health status over HTTP/HTTPS
    Status {
        /// Optional HTTP/HTTPS metrics endpoint (default: http://127.0.0.1:9090)
        endpoint: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Optional custom CA certificate PEM for HTTPS endpoints
        #[arg(long, env = "FLUX_TLS_CA")]
        tls_ca: Option<PathBuf>,
    },

    /// List recent workflow executions over HTTP/HTTPS
    Ls {
        /// Optional HTTP/HTTPS metrics endpoint (default: http://127.0.0.1:9090)
        endpoint: Option<String>,
        /// Maximum workflows to return
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
        /// Optional custom CA certificate PEM for HTTPS endpoints
        #[arg(long, env = "FLUX_TLS_CA")]
        tls_ca: Option<PathBuf>,
    },

    /// Fork an execution into N zero-copy CoW branches over gRPC
    Fork {
        /// Positional args: `<endpoint> <workflow_id> [branch_count] [parent_run_id] [request_id]`
        #[arg(num_args = 2..=5)]
        pos: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long, default_value = "")]
        request_id: String,
        #[arg(long)]
        wake_barrier: bool,
        #[arg(long, env = "FLUX_API_KEY")]
        api_key: Option<String>,
    },

    /// Prune losing speculative branches over gRPC
    Prune {
        /// Positional args: `<endpoint> <workflow_id> <comma_separated_run_ids>`
        #[arg(num_args = 3)]
        pos: Vec<String>,
        #[arg(short = 'n', long, default_value = "default")]
        namespace: String,
        #[arg(long, env = "FLUX_API_KEY")]
        api_key: Option<String>,
    },
}

fn json_escape_cli(s: &str) -> String {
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

fn replace_socket_port(existing_host_port: &str, port: u16) -> String {
    if let Ok(sa) = existing_host_port.parse::<SocketAddr>() {
        SocketAddr::new(sa.ip(), port).to_string()
    } else {
        format!("127.0.0.1:{port}")
    }
}

/// Acquire an exclusive non-blocking OS file lock (`flock` / `LockFileEx`) on `<data_dir>/flux.lock`.
fn acquire_data_dir_lock(data_dir: &Path) -> Result<File, String> {
    std::fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed creating data_dir '{}': {e}", data_dir.display()))?;
    let lock_path = data_dir.join("flux.lock");
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let file = opts
        .open(&lock_path)
        .map_err(|e| format!("failed opening lock file '{}': {e}", lock_path.display()))?;
    file.try_lock_exclusive().map_err(|e| {
        format!(
            "data_dir '{}' is already locked by another active fluxd process ('{}'): {e}",
            data_dir.display(),
            lock_path.display()
        )
    })?;
    Ok(file)
}

fn load_or_create_flux_secret_0600(data_dir: &Path) -> Result<Vec<u8>, String> {
    std::fs::create_dir_all(data_dir)
        .map_err(|e| format!("failed creating data_dir '{}': {e}", data_dir.display()))?;
    let secret_path = data_dir.join("flux.secret");
    if secret_path.exists() {
        let bytes = std::fs::read(&secret_path)
            .map_err(|e| format!("failed reading '{}': {e}", secret_path.display()))?;
        if bytes.len() < 32 {
            return Err(format!(
                "corrupted '{}' (expected >= 32 bytes, found {} bytes)",
                secret_path.display(),
                bytes.len()
            ));
        }
        return Ok(bytes);
    }

    let mut rand_bytes = [0u8; 32];
    getrandom::getrandom(&mut rand_bytes)
        .map_err(|e| format!("OS CSPRNG getrandom failed generating flux.secret: {e}"))?;

    let tmp_path = data_dir.join(format!("flux.secret.tmp.{}", std::process::id()));
    {
        let mut opts = OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut f = opts
            .open(&tmp_path)
            .map_err(|e| format!("failed creating temp secret '{}': {e}", tmp_path.display()))?;
        f.write_all(&rand_bytes)
            .map_err(|e| format!("failed writing temp secret '{}': {e}", tmp_path.display()))?;
        f.sync_all()
            .map_err(|e| format!("failed fsyncing temp secret '{}': {e}", tmp_path.display()))?;
    }
    std::fs::rename(&tmp_path, &secret_path).map_err(|e| {
        format!(
            "failed renaming '{}' -> '{}': {e}",
            tmp_path.display(),
            secret_path.display()
        )
    })?;
    Ok(rand_bytes.to_vec())
}

fn resolve_local_crypto_seed(
    explicit_tok_secret: Option<&str>,
    api_key: Option<&str>,
    data_dir: &Path,
) -> Result<Vec<u8>, String> {
    if let Some(sec) = explicit_tok_secret.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(sec.as_bytes().to_vec());
    }
    if let Some(ak) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        let mut seed = Vec::with_capacity(128);
        seed.extend_from_slice(b"flux-auth-seed-v1:|");
        seed.extend_from_slice(ak.as_bytes());
        return Ok(seed);
    }
    load_or_create_flux_secret_0600(data_dir)
}

fn resolve_cas_arena_bytes(cas_arena_mb: u64) -> std::io::Result<u64> {
    let clamped_mb = cas_arena_mb.max(4);
    let bytes = clamped_mb.checked_mul(1024 * 1024).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--cas-arena-mb overflows u64 byte size",
        )
    })?;
    let sectors = bytes / 4096;
    if sectors == 0 || sectors > u32::MAX as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--cas-arena-mb exceeds u32 CAS sector address space (max 16777215 MiB)",
        ));
    }
    Ok(bytes)
}

fn resolve_max_cas_arena_bytes(
    cas_arena_bytes: u64,
    max_cas_arena_mb: u64,
) -> std::io::Result<u64> {
    let bytes = max_cas_arena_mb.checked_mul(1024 * 1024).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--max-cas-arena-mb overflows u64 byte size",
        )
    })?;
    let max_u32_bytes = (u32::MAX as u64) * 4096;
    if bytes > max_u32_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--max-cas-arena-mb exceeds u32 CAS sector address space (max 16777215 MiB)",
        ));
    }
    Ok(bytes.max(cas_arena_bytes))
}

fn resolve_cas_cache_bytes(
    cas_arena_bytes: u64,
    cas_cache_mb: Option<u64>,
) -> std::io::Result<usize> {
    match cas_cache_mb {
        None => Ok(flux_core::default_cas_read_cache_bytes(
            cas_arena_bytes,
            false,
        )),
        Some(0) => Ok(0),
        Some(mb) => {
            let bytes_u64 = mb.checked_mul(1024 * 1024).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "--cas-cache-mb overflows byte size",
                )
            })?;
            usize::try_from(bytes_u64).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "--cas-cache-mb exceeds platform address space",
                )
            })
        }
    }
}

fn build_https_root_store(custom_ca: Option<&Path>) -> Result<rustls::RootCertStore, String> {
    let mut store = rustls::RootCertStore::empty();
    let mut ca_paths: Vec<PathBuf> = Vec::new();
    if let Some(p) = custom_ca {
        ca_paths.push(p.to_path_buf());
    }
    if let Ok(env_ca) = std::env::var("SSL_CERT_FILE") {
        if !env_ca.trim().is_empty() {
            ca_paths.push(PathBuf::from(env_ca.trim()));
        }
    }
    for sys_path in [
        "/etc/ssl/cert.pem",
        "/private/etc/ssl/cert.pem",
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem",
    ] {
        let p = Path::new(sys_path);
        if p.exists() {
            ca_paths.push(p.to_path_buf());
        }
    }

    for p in ca_paths {
        let is_explicit = custom_ca.is_some_and(|ex| ex == p);
        match File::open(&p) {
            Ok(f) => {
                let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_reader_iter(f)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("invalid CA certificate PEM '{}': {e}", p.display()))?;
                if is_explicit && certs.is_empty() {
                    return Err(format!("no certificates found in '{}'", p.display()));
                }
                for c in certs {
                    let _ = store.add(c);
                }
            }
            Err(e) if is_explicit => {
                return Err(format!(
                    "failed opening CA certificate '{}': {e}",
                    p.display()
                ));
            }
            Err(_) => {}
        }
    }

    if store.is_empty() {
        return Err(
            "no trusted root CA certificates found for HTTPS connection (pass --tls-ca <PEM> or set SSL_CERT_FILE)"
                .to_string(),
        );
    }
    Ok(store)
}

fn parse_http_endpoint(
    endpoint: &str,
    default_path: &str,
) -> Result<(bool, String, String, String), String> {
    let trimmed = endpoint.trim();
    let (is_https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        (false, trimmed)
    };

    let (authority_raw, explicit_path) = match rest.split_once('/') {
        Some((hp, tail)) if !tail.is_empty() => (hp.trim(), format!("/{tail}")),
        Some((hp, _)) => (hp.trim(), default_path.to_string()),
        None => (rest.trim(), default_path.to_string()),
    };
    if authority_raw.is_empty() {
        return Err(format!("invalid empty host in endpoint '{endpoint}'"));
    }

    let default_port = if is_https { 443u16 } else { 80u16 };
    let (connect_host_port, sni_host) = if let Some(v6_rest) = authority_raw.strip_prefix('[') {
        let end = v6_rest
            .find(']')
            .ok_or_else(|| format!("malformed IPv6 authority '{authority_raw}'"))?;
        let host_only = v6_rest[..end].to_string();
        let after = &v6_rest[end + 1..];
        let hp = if after.starts_with(':') {
            authority_raw.to_string()
        } else {
            format!("[{host_only}]:{default_port}")
        };
        (hp, host_only)
    } else if let Some((h, p)) = authority_raw.rsplit_once(':') {
        if p.chars().all(|c| c.is_ascii_digit()) {
            (authority_raw.to_string(), h.to_string())
        } else {
            (
                format!("{authority_raw}:{default_port}"),
                authority_raw.to_string(),
            )
        }
    } else {
        (
            format!("{authority_raw}:{default_port}"),
            authority_raw.to_string(),
        )
    };

    Ok((
        is_https,
        authority_raw.to_string(),
        connect_host_port,
        format!("{sni_host}\0{explicit_path}"),
    ))
}

fn decode_chunked_body(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < raw.len() {
        let Some(rel_end) = raw[pos..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_line = String::from_utf8_lossy(&raw[pos..pos + rel_end]);
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let Ok(chunk_len) = usize::from_str_radix(size_hex, 16) else {
            break;
        };
        pos += rel_end + 2;
        if chunk_len == 0 {
            break;
        }
        if pos + chunk_len > raw.len() {
            out.extend_from_slice(&raw[pos..]);
            break;
        }
        out.extend_from_slice(&raw[pos..pos + chunk_len]);
        pos += chunk_len;
        if pos + 2 <= raw.len() && &raw[pos..pos + 2] == b"\r\n" {
            pos += 2;
        }
    }
    out
}

async fn http_get_checked(
    endpoint: &str,
    default_path: &str,
    custom_ca: Option<&Path>,
) -> Result<String, Box<dyn std::error::Error>> {
    let (is_https, host_header, connect_hp, sni_and_path) =
        parse_http_endpoint(endpoint, default_path)?;
    let (sni_host, req_path) = sni_and_path.split_once('\0').unwrap();

    let addrs: Vec<SocketAddr> = connect_hp.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(format!("could not resolve '{connect_hp}'").into());
    }
    let mut last_err = None;
    let mut tcp_opt = None;
    for sa in addrs {
        match tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(sa)).await
        {
            Ok(Ok(s)) => {
                let _ = s.set_nodelay(true);
                tcp_opt = Some(s);
                break;
            }
            Ok(Err(e)) => last_err = Some(e),
            Err(_) => {
                last_err = Some(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "TCP connect timed out",
                ));
            }
        }
    }
    let tcp = match tcp_opt {
        Some(s) => s,
        None => return Err(Box::new(last_err.unwrap())),
    };

    let mut extra_headers = String::new();
    if let Ok(key) = std::env::var("FLUX_API_KEY") {
        if !key.trim().is_empty() {
            extra_headers.push_str(&format!("Authorization: Bearer {}\r\n", key.trim()));
        }
    }
    let req_bytes = format!(
        "GET {req_path} HTTP/1.1\r\nHost: {host_header}\r\n{extra_headers}Connection: close\r\n\r\n"
    )
    .into_bytes();

    let raw_resp: Vec<u8> = tokio::time::timeout(Duration::from_secs(5), async {
        if is_https {
            let root_store = build_https_root_store(custom_ca)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?
                .with_root_certificates(root_store)
                .with_no_client_auth();
            let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
            let server_name = ServerName::try_from(sni_host.to_string()).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid TLS server name '{sni_host}': {e}"),
                )
            })?;
            let mut tls_stream = connector.connect(server_name, tcp).await?;
            tls_stream.write_all(&req_bytes).await?;
            tls_stream.flush().await?;
            let mut buf = Vec::new();
            tls_stream.read_to_end(&mut buf).await?;
            Ok::<Vec<u8>, std::io::Error>(buf)
        } else {
            let mut plain = tcp;
            plain.write_all(&req_bytes).await?;
            plain.flush().await?;
            let mut buf = Vec::new();
            plain.read_to_end(&mut buf).await?;
            Ok::<Vec<u8>, std::io::Error>(buf)
        }
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP request timed out"))??;

    let hdr_end = raw_resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| (p, p + 4))
        .unwrap_or((raw_resp.len(), raw_resp.len()));
    let hdr_str = String::from_utf8_lossy(&raw_resp[..hdr_end.0]);
    let status_code = hdr_str
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(502);
    let is_chunked = hdr_str.lines().any(|l| {
        l.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
        })
    });
    let raw_body = &raw_resp[hdr_end.1..];
    let body_bytes = if is_chunked {
        decode_chunked_body(raw_body)
    } else {
        raw_body.to_vec()
    };
    let body = String::from_utf8_lossy(&body_bytes).into_owned();
    if status_code >= 400 {
        return Err(format!("HTTP {status_code}: {}", body.trim()).into());
    }
    Ok(body)
}

async fn http_post_json_telemetry(
    endpoint: &str,
    json_body: &str,
    timeout_secs: u64,
) -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
    let (is_https, host_header, connect_hp, sni_and_path) =
        parse_http_endpoint(endpoint, "/api/telemetry/dev-binary")
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let (sni_host, req_path) = sni_and_path.split_once('\0').unwrap();

    let addrs: Vec<SocketAddr> = connect_hp.to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(format!("could not resolve '{connect_hp}'").into());
    }
    let mut tcp_opt = None;
    for sa in addrs {
        if let Ok(Ok(s)) =
            tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(sa)).await
        {
            let _ = s.set_nodelay(true);
            tcp_opt = Some(s);
            break;
        }
    }
    let Some(tcp) = tcp_opt else {
        return Err("telemetry TCP connect timed out".into());
    };

    let body_bytes = json_body.as_bytes();
    let req_head = format!(
        "POST {req_path} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: fluxd/{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        env!("CARGO_PKG_VERSION"),
        body_bytes.len()
    );
    let mut req_bytes = Vec::with_capacity(req_head.len() + body_bytes.len());
    req_bytes.extend_from_slice(req_head.as_bytes());
    req_bytes.extend_from_slice(body_bytes);

    let raw_resp: Vec<u8> =
        tokio::time::timeout(Duration::from_secs(timeout_secs.max(1)), async {
            if is_https {
                let root_store = build_https_root_store(None)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
                let provider = Arc::new(rustls::crypto::ring::default_provider());
                let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|e| {
                        std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
                    })?
                    .with_root_certificates(root_store)
                    .with_no_client_auth();
                let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
                let server_name = ServerName::try_from(sni_host.to_string()).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid TLS server name '{sni_host}': {e}"),
                    )
                })?;
                let mut tls_stream = connector.connect(server_name, tcp).await?;
                tls_stream.write_all(&req_bytes).await?;
                tls_stream.flush().await?;
                let mut buf = vec![0u8; 512];
                let n = tls_stream.read(&mut buf).await.unwrap_or(0);
                buf.truncate(n);
                Ok::<Vec<u8>, std::io::Error>(buf)
            } else {
                let mut plain = tcp;
                plain.write_all(&req_bytes).await?;
                plain.flush().await?;
                let mut buf = vec![0u8; 512];
                let n = plain.read(&mut buf).await.unwrap_or(0);
                buf.truncate(n);
                Ok::<Vec<u8>, std::io::Error>(buf)
            }
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "telemetry HTTP timeout"))??;

    let status_code = String::from_utf8_lossy(&raw_resp)
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(502);
    Ok(status_code)
}

fn random_hex_id_16() -> String {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    let mut s = String::with_capacity(16);
    for b in bytes {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn load_or_create_telemetry_install_id(data_dir: &Path) -> String {
    let id_path = data_dir.join(".flux-telemetry-id");
    if let Ok(existing) = std::fs::read_to_string(&id_path) {
        let trimmed = existing.trim();
        if trimmed.len() == 16 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
            return trimmed.to_ascii_lowercase();
        }
    }
    let fresh = random_hex_id_16();
    let _ = std::fs::write(&id_path, format!("{fresh}\n"));
    fresh
}

fn detect_in_docker() -> bool {
    if Path::new("/.dockerenv").exists() || Path::new("/run/.containerenv").exists() {
        return true;
    }
    std::fs::read_to_string("/proc/1/cgroup")
        .ok()
        .is_some_and(|s| s.contains("docker") || s.contains("containerd") || s.contains("kubepods"))
}

fn detect_ci_provider() -> &'static str {
    if std::env::var_os("GITHUB_ACTIONS").is_some() {
        "github-actions"
    } else if std::env::var_os("GITLAB_CI").is_some() {
        "gitlab-ci"
    } else if std::env::var_os("CIRCLECI").is_some() {
        "circleci"
    } else if std::env::var_os("BUILDKITE").is_some() {
        "buildkite"
    } else if std::env::var("CI")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
    {
        "generic-ci"
    } else {
        ""
    }
}

#[allow(clippy::too_many_arguments)]
fn build_dev_telemetry_payload(
    event: &str,
    install_id: &str,
    boot_id: &str,
    edition: &str,
    in_docker: bool,
    ci_provider: &str,
    uptime_s: u64,
    rpcs_total: u64,
    workflows_started: u64,
    activities_completed: u64,
    forks_executed: u64,
    sdk_agents: &[String],
) -> String {
    let mut agents_json = String::from("[");
    for (idx, ua) in sdk_agents.iter().take(6).enumerate() {
        if idx > 0 {
            agents_json.push(',');
        }
        let _ = write!(&mut agents_json, "\"{}\"", json_escape_cli(ua));
    }
    agents_json.push(']');
    format!(
        "{{\"event\":\"{}\",\"install_id\":\"{}\",\"boot_id\":\"{}\",\"version\":\"{}\",\"edition\":\"{}\",\"os\":\"{}\",\"arch\":\"{}\",\"in_docker\":{},\"in_ci\":{},\"ci_provider\":\"{}\",\"uptime_s\":{uptime_s},\"rpcs_total\":{rpcs_total},\"workflows_started\":{workflows_started},\"activities_completed\":{activities_completed},\"forks_executed\":{forks_executed},\"sdk_agents\":{agents_json}}}",
        json_escape_cli(event),
        json_escape_cli(install_id),
        json_escape_cli(boot_id),
        env!("CARGO_PKG_VERSION"),
        json_escape_cli(edition),
        std::env::consts::OS,
        std::env::consts::ARCH,
        in_docker,
        !ci_provider.is_empty(),
        json_escape_cli(ci_provider),
    )
}

fn parse_do_not_track_disabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn parse_flux_telemetry_disabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        )
    })
}

fn resolve_dev_telemetry_state(
    is_dev_mode: bool,
    official_release_feature: bool,
    flux_telemetry_env: Option<&str>,
    do_not_track_env: Option<&str>,
    cargo_manifest_present: bool,
    force_env: bool,
) -> (&'static str, bool) {
    if !is_dev_mode {
        return ("disabled", false);
    }
    if !official_release_feature {
        return ("disabled (source build)", false);
    }
    if parse_flux_telemetry_disabled(flux_telemetry_env) {
        return ("disabled (FLUX_TELEMETRY=0)", false);
    }
    if parse_do_not_track_disabled(do_not_track_env) {
        return ("disabled (DO_NOT_TRACK=1)", false);
    }
    if !force_env && cargo_manifest_present {
        return ("disabled", false);
    }
    (
        "anonymous dev ping enabled (DO_NOT_TRACK=1 or FLUX_TELEMETRY=0 to disable)",
        true,
    )
}

fn dev_telemetry_status(is_dev_mode: bool) -> (&'static str, bool) {
    let flux_tel = std::env::var("FLUX_TELEMETRY").ok();
    let dnt = std::env::var("DO_NOT_TRACK").ok();
    let force = std::env::var("FLUX_TELEMETRY_FORCE")
        .ok()
        .is_some_and(|v| v.trim() == "1");
    resolve_dev_telemetry_state(
        is_dev_mode,
        cfg!(feature = "official-release-telemetry"),
        flux_tel.as_deref(),
        dnt.as_deref(),
        std::env::var_os("CARGO_MANIFEST_DIR").is_some(),
        force,
    )
}

fn collect_obs_usage_snapshot(obs: &EdgeObservabilityState) -> (u64, u64, u64, u64, Vec<String>) {
    let stats = obs.telemetry.rpc_method_stats();
    let mut rpcs_total = 0u64;
    let mut workflows_started = 0u64;
    let mut activities_completed = 0u64;
    let mut forks_executed = 0u64;
    for s in &stats {
        rpcs_total = rpcs_total.saturating_add(s.calls);
        match s.rpc_method.as_str() {
            "StartWorkflowExecution" | "SignalWithStartWorkflowExecution" => {
                workflows_started = workflows_started.saturating_add(s.calls);
            }
            "RespondActivityTaskCompleted"
            | "RespondActivityTaskCompletedById"
            | "StartActivityExecution" => {
                activities_completed = activities_completed.saturating_add(s.calls);
            }
            "ForkWorkflowExecution" => {
                forks_executed = forks_executed.saturating_add(s.calls);
            }
            _ => {}
        }
    }
    let mut agents: Vec<String> = Vec::new();
    for tr in obs.telemetry.recent_traces(128, None, None, false) {
        let ua = tr.user_agent.trim();
        if ua.is_empty() || ua.starts_with("fluxd/") {
            continue;
        }
        let short = ua.split_whitespace().next().unwrap_or(ua);
        if !short.is_empty() && !agents.iter().any(|existing| existing == short) {
            agents.push(short.to_string());
            if agents.len() >= 6 {
                break;
            }
        }
    }
    (
        rpcs_total,
        workflows_started,
        activities_completed,
        forks_executed,
        agents,
    )
}

fn spawn_dev_telemetry_loop(data_dir: PathBuf, obs: EdgeObservabilityState) {
    let endpoint = std::env::var("FLUX_TELEMETRY_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "https://tryflux.dev/api/telemetry/dev-binary".to_string());
    let install_id = load_or_create_telemetry_install_id(&data_dir);
    let boot_id = random_hex_id_16();
    let in_docker = detect_in_docker();
    let ci_provider = detect_ci_provider();
    let edition = if in_docker { "bsl-docker" } else { "bsl-single-node" };
    tokio::spawn(async move {
        let started = tokio::time::Instant::now();
        let boot_body = build_dev_telemetry_payload(
            "boot",
            &install_id,
            &boot_id,
            edition,
            in_docker,
            ci_provider,
            0,
            0,
            0,
            0,
            0,
            &[],
        );
        let _ = http_post_json_telemetry(&endpoint, &boot_body, 4).await;

        let mut sent_first_activity = false;
        let mut last_reported_rpcs = 0u64;
        let mut last_heartbeat_at = started;
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let (rpcs, wfs, acts, forks, agents) = collect_obs_usage_snapshot(&obs);
            let uptime_s = started.elapsed().as_secs();
            if !sent_first_activity && (wfs > 0 || acts > 0 || forks > 0 || !agents.is_empty()) {
                sent_first_activity = true;
                last_reported_rpcs = rpcs;
                last_heartbeat_at = tokio::time::Instant::now();
                let body = build_dev_telemetry_payload(
                    "first_workflow",
                    &install_id,
                    &boot_id,
                    edition,
                    in_docker,
                    ci_provider,
                    uptime_s,
                    rpcs,
                    wfs,
                    acts,
                    forks,
                    &agents,
                );
                let _ = http_post_json_telemetry(&endpoint, &body, 4).await;
            } else if rpcs > last_reported_rpcs
                && last_heartbeat_at.elapsed() >= Duration::from_secs(600)
            {
                last_reported_rpcs = rpcs;
                last_heartbeat_at = tokio::time::Instant::now();
                let body = build_dev_telemetry_payload(
                    "heartbeat",
                    &install_id,
                    &boot_id,
                    edition,
                    in_docker,
                    ci_provider,
                    uptime_s,
                    rpcs,
                    wfs,
                    acts,
                    forks,
                    &agents,
                );
                let _ = http_post_json_telemetry(&endpoint, &body, 4).await;
            }
        }
    });
}

const PLAINTEXT_ON_TLS_HINT_BODY: &[u8] =
    b"Client sent plaintext HTTP/gRPC to a TLS-enabled Flux port; enable TLS on your Temporal client\n";

#[inline]
fn is_plaintext_preface_on_tls_port(peeked: &[u8]) -> bool {
    if peeked.is_empty() {
        return false;
    }
    if peeked[0] == 0x16 {
        return false;
    }
    peeked.starts_with(b"PRI ")
        || peeked.starts_with(b"GET ")
        || peeked.starts_with(b"POST ")
        || peeked.starts_with(b"PUT ")
        || peeked.starts_with(b"HEAD ")
        || peeked.starts_with(b"OPTIONS ")
        || peeked.starts_with(b"DELETE ")
        || peeked.starts_with(b"CONNECT ")
        || peeked.starts_with(b"PATCH ")
        || peeked[0].is_ascii_graphic()
}

enum AcceptedGrpcIo {
    Plain(tokio::net::TcpStream, Option<SocketAddr>),
    Tls(
        Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>,
        Option<SocketAddr>,
    ),
}

impl Connected for AcceptedGrpcIo {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        match self {
            Self::Plain(s, remote) => TcpConnectInfo {
                local_addr: s.local_addr().ok(),
                remote_addr: (*remote).or_else(|| s.peer_addr().ok()),
            },
            Self::Tls(s, remote) => {
                let (tcp, _) = s.get_ref();
                TcpConnectInfo {
                    local_addr: tcp.local_addr().ok(),
                    remote_addr: (*remote).or_else(|| tcp.peer_addr().ok()),
                }
            }
        }
    }
}

impl AsyncRead for AcceptedGrpcIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> TaskPoll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s, _) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s, _) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for AcceptedGrpcIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> TaskPoll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s, _) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s, _) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> TaskPoll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s, _) => Pin::new(s).poll_flush(cx),
            Self::Tls(s, _) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> TaskPoll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s, _) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s, _) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

struct ConcurrentGrpcIncoming {
    rx: tokio::sync::mpsc::Receiver<std::io::Result<AcceptedGrpcIo>>,
}

impl tonic::codegen::tokio_stream::Stream for ConcurrentGrpcIncoming {
    type Item = std::io::Result<AcceptedGrpcIo>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> TaskPoll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

fn build_concurrent_grpc_incoming(
    listener: tokio::net::TcpListener,
    tls_acceptor: Option<tokio_rustls::TlsAcceptor>,
) -> ConcurrentGrpcIncoming {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<AcceptedGrpcIo>>(4096);
    let handshake_sem = Arc::new(tokio::sync::Semaphore::new(4096));
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((mut tcp, remote_addr)) => {
                    let _ = tcp.set_nodelay(true);
                    if let Some(ref acceptor) = tls_acceptor {
                        let Ok(permit) = Arc::clone(&handshake_sem).try_acquire_owned() else {
                            continue;
                        };
                        let acc = acceptor.clone();
                        let tx_conn = tx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let mut peek_buf = [0u8; 16];
                            match tokio::time::timeout(
                                Duration::from_secs(10),
                                tcp.peek(&mut peek_buf),
                            )
                            .await
                            {
                                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return,
                                Ok(Ok(n)) => {
                                    if is_plaintext_preface_on_tls_port(&peek_buf[..n]) {
                                        let mut drain_buf = [0u8; 4096];
                                        let _ = tcp.try_read(&mut drain_buf);
                                        let resp = format!(
                                            "HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                            PLAINTEXT_ON_TLS_HINT_BODY.len()
                                        );
                                        let _ = tcp.write_all(resp.as_bytes()).await;
                                        let _ = tcp.write_all(PLAINTEXT_ON_TLS_HINT_BODY).await;
                                        let _ = tcp.flush().await;
                                        let _ = tcp.shutdown().await;
                                        let _ = tokio::time::timeout(
                                            Duration::from_millis(250),
                                            async {
                                                loop {
                                                    match tcp.read(&mut drain_buf).await {
                                                        Ok(0) | Err(_) => break,
                                                        Ok(_) => {}
                                                    }
                                                }
                                            },
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                            if let Ok(Ok(tls_stream)) = tokio::time::timeout(
                                Duration::from_secs(15),
                                acc.accept(tcp),
                            )
                            .await
                            {
                                let _ = tx_conn
                                    .send(Ok(AcceptedGrpcIo::Tls(
                                        Box::new(tls_stream),
                                        Some(remote_addr),
                                    )))
                                    .await;
                            }
                        });
                    } else if tx
                        .send(Ok(AcceptedGrpcIo::Plain(tcp, Some(remote_addr))))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            if tx.is_closed() {
                break;
            }
        }
    });
    ConcurrentGrpcIncoming { rx }
}

fn build_grpc_tls_acceptor(
    cert_pem: &[u8],
    key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<tokio_rustls::TlsAcceptor, String> {
    ensure_rustls_ring_provider();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("invalid --tls-cert PEM: {e}"))?;
    if certs.is_empty() {
        return Err("--tls-cert contains zero X.509 certificates".to_string());
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| match e {
        PemError::NoItemsFound => "--tls-key contains no private key".to_string(),
        other => format!("invalid --tls-key PEM: {other}"),
    })?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("rustls protocol versions error: {e}"))?;
    let mut srv_cfg = if let Some(ca_bytes) = client_ca_pem {
        let mut client_roots = rustls::RootCertStore::empty();
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_bytes)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("invalid --tls-client-ca PEM: {e}"))?;
        let (added, _) = client_roots.add_parsable_certificates(ca_certs);
        if added == 0 {
            return Err("--tls-client-ca contained zero valid CA certificates".to_string());
        }
        let verifier =
            rustls::server::WebPkiClientVerifier::builder(Arc::new(client_roots))
                .build()
                .map_err(|e| format!("failed building mTLS client verifier: {e}"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| format!("TLS server cert/key error: {e}"))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| format!("TLS server cert/key error: {e}"))?
    };
    srv_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(srv_cfg)))
}

fn bind_grpc_listener_high_backlog(
    requested_grpc_addr: SocketAddr,
) -> std::io::Result<tokio::net::TcpListener> {
    let sock = if requested_grpc_addr.is_ipv4() {
        tokio::net::TcpSocket::new_v4()?
    } else {
        tokio::net::TcpSocket::new_v6()?
    };
    let _ = sock.set_reuseaddr(true);
    sock.bind(requested_grpc_addr)?;
    sock.listen(4096)
}

async fn bind_metrics_server_resolving_port(
    requested: SocketAddr,
    handles: Vec<ShardEdgeHandle>,
    tenant_registry: SingleNodeAuth,
    license_guard: LicenseGuard,
    control_local_grpc_url: String,
    api_key: Option<String>,
    edge_obs: EdgeObservabilityState,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    if requested.port() != 0 {
        let task = spawn_http_status_and_control_server_with_obs(
            requested,
            handles,
            tenant_registry,
            license_guard,
            control_local_grpc_url,
            api_key,
            edge_obs,
        )
        .await?;
        return Ok((requested, task));
    }

    let mut last_err = None;
    for _ in 0..16 {
        let probe = std::net::TcpListener::bind(requested)?;
        let candidate = probe.local_addr()?;
        drop(probe);
        match spawn_http_status_and_control_server_with_obs(
            candidate,
            handles.clone(),
            tenant_registry.clone(),
            license_guard,
            control_local_grpc_url.clone(),
            api_key.clone(),
            edge_obs.clone(),
        )
        .await
        {
            Ok(task) => return Ok((candidate, task)),
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                last_err = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            "failed binding ephemeral metrics port after 16 attempts",
        )
    }))
}

async fn run_server(args: ServerArgs, is_dev_mode: bool) -> Result<(), Box<dyn std::error::Error>> {
    let mut listen_addr = args.listen.unwrap_or_else(|| "127.0.0.1:7233".to_string());
    if let Some(port) = args.port {
        listen_addr = replace_socket_port(&listen_addr, port);
    }

    let mut metrics_listen = args.metrics_listen;
    if is_dev_mode && metrics_listen.is_none() {
        metrics_listen = Some(SocketAddr::from(([127, 0, 0, 1], 9090)));
    }
    if let Some(ui_port) = args.ui_port {
        let host = metrics_listen
            .map(|sa| sa.ip())
            .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        metrics_listen = Some(SocketAddr::new(host, ui_port));
    }

    let data_dir = args.data_dir.unwrap_or_else(|| {
        if is_dev_mode {
            PathBuf::from("./.flux-dev")
        } else {
            PathBuf::from("./flux-data")
        }
    });

    let strict_fua = if is_dev_mode {
        args.strict_sync && !args.fast_dev_nosync
    } else {
        !args.fast_dev_nosync
    };

    let core_id = args.core;
    let api_key = args.api_key.filter(|s| !s.trim().is_empty());
    let explicit_env_tok_secret = std::env::var("FLUX_TASK_TOKEN_SECRET")
        .ok()
        .filter(|s| !s.trim().is_empty());

    if args.tls_cert.is_some() != args.tls_key.is_some() {
        return Err("both --tls-cert and --tls-key must be provided together".into());
    }
    if args.tls_client_ca.is_some() && args.tls_cert.is_none() {
        return Err("--tls-client-ca requires --tls-cert and --tls-key".into());
    }
    let tls_enabled = args.tls_cert.is_some() && args.tls_key.is_some();

    // Acquire exclusive non-blocking `<data_dir>/flux.lock` BEFORE touching any storage files.
    let _data_dir_lock = acquire_data_dir_lock(&data_dir)?;

    let topo_path = data_dir.join("flux.topology");
    if topo_path.exists() {
        let raw_topo = std::fs::read_to_string(&topo_path)?;
        if let Some(prev_shards) = raw_topo
            .lines()
            .find_map(|l| l.strip_prefix("shards="))
            .and_then(|v| v.trim().parse::<usize>().ok())
        {
            if prev_shards != 1 {
                return Err(format!(
                    "shard topology mismatch: data_dir '{}' was formatted with shards={prev_shards}, single-node edition supports 1 shard",
                    data_dir.display()
                )
                .into());
            }
        }
    } else {
        std::fs::write(&topo_path, "shards=1\n")?;
    }

    let requested_grpc_addr: SocketAddr = listen_addr.parse()?;
    let grpc_listener = bind_grpc_listener_high_backlog(requested_grpc_addr)?;
    let actual_grpc_addr = grpc_listener.local_addr()?;

    let mut server_builder = Server::builder()
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(15)))
        .max_concurrent_streams(Some(16_384))
        .http2_max_pending_accept_reset_streams(Some(8_192))
        .http2_adaptive_window(Some(false))
        .http2_keepalive_interval(Some(Duration::from_secs(20)))
        .http2_keepalive_timeout(Some(Duration::from_secs(20)))
        .initial_stream_window_size(Some(32 * 1024 * 1024))
        .initial_connection_window_size(Some(64 * 1024 * 1024));

    let mut grpc_tls_acceptor: Option<tokio_rustls::TlsAcceptor> = None;
    if let (Some(cert_p), Some(key_p)) = (&args.tls_cert, &args.tls_key) {
        let cert_pem = std::fs::read(cert_p)
            .map_err(|e| format!("failed reading --tls-cert '{}': {e}", cert_p.display()))?;
        let key_pem = std::fs::read(key_p)
            .map_err(|e| format!("failed reading --tls-key '{}': {e}", key_p.display()))?;
        let mut internal_ca_bundle = cert_pem.clone();
        if !internal_ca_bundle.ends_with(b"\n") {
            internal_ca_bundle.push(b'\n');
        }
        let client_ca_pem = if let Some(ref ca_p) = args.tls_client_ca {
            let ca_pem = std::fs::read(ca_p)
                .map_err(|e| format!("failed reading --tls-client-ca '{}': {e}", ca_p.display()))?;
            internal_ca_bundle.extend_from_slice(&ca_pem);
            if !internal_ca_bundle.ends_with(b"\n") {
                internal_ca_bundle.push(b'\n');
            }
            Some(ca_pem)
        } else {
            None
        };
        grpc_tls_acceptor = Some(build_grpc_tls_acceptor(
            &cert_pem,
            &key_pem,
            client_ca_pem.as_deref(),
        )?);
        set_internal_grpc_tls_ca_pem(Some(internal_ca_bundle));
    }

    let scheme = if tls_enabled { "https" } else { "http" };
    let local_grpc_url = args
        .advertise_addr
        .clone()
        .unwrap_or_else(|| format!("{scheme}://{actual_grpc_addr}"));

    let crypto_seed = resolve_local_crypto_seed(
        explicit_env_tok_secret.as_deref(),
        api_key.as_deref(),
        &data_dir,
    )?;
    init_cluster_crypto_secrets(&crypto_seed);

    let cas_arena_bytes = resolve_cas_arena_bytes(args.cas_arena_mb)?;
    let max_cas_arena_bytes = resolve_max_cas_arena_bytes(cas_arena_bytes, args.max_cas_arena_mb)?;
    let cas_read_cache_bytes = resolve_cas_cache_bytes(cas_arena_bytes, args.cas_cache_mb)?;
    let mut cfg = ShardConfig {
        cas_arena_bytes,
        max_cas_arena_bytes,
        cas_read_cache_bytes: Some(cas_read_cache_bytes),
        shard_id: 0,
        replica_id: 0,
        cluster_size: 1,
        ..ShardConfig::default()
    };
    if let Some(c_mb) = args.cold_tier_mb {
        let cold_bytes = c_mb.clamp(1, 16_384).saturating_mul(1024 * 1024);
        cfg.cold_segment_bytes = cold_bytes;
        cfg.max_cold_executions = (cold_bytes / 8192).max(1) as usize;
        cfg.arena_bytes = 0;
    }
    if let Some(m_exec) = args.max_hot_executions {
        cfg.max_hot_executions = m_exec.max(8);
        cfg.arena_bytes = 0;
    }
    let cold_execs = u32::try_from(cfg.max_cold_executions).unwrap_or(u32::MAX);
    let min_chunks = cfg
        .max_hot_executions
        .saturating_mul(4)
        .saturating_add(cold_execs.saturating_mul(2))
        .max(512);
    if args.max_hot_executions.is_some() || args.cold_tier_mb.is_some() {
        cfg.max_dag_chunks = min_chunks;
        cfg.max_timers = min_chunks.clamp(1_024, 262_144);
        if args.max_hot_steps.is_none() {
            cfg.max_hot_steps = cfg.max_hot_steps.max(min_chunks.saturating_mul(2));
        }
        cfg.arena_bytes = 0;
    }
    if let Some(m_steps) = args.max_hot_steps {
        cfg.max_hot_steps = m_steps.max(32);
        cfg.arena_bytes = 0;
    }
    if let Some(w_mb) = args.wal_segment_mb {
        cfg.wal_segment_bytes = w_mb.max(1).saturating_mul(1024 * 1024).max(1024 * 1024);
    }

    let shard_dir = data_dir.clone();
    let single_handle = std::thread::spawn(move || -> std::io::Result<ShardEdgeHandle> {
        #[cfg(target_os = "linux")]
        {
            let _ = strict_fua;
            let driver = UringDriver::new(1024)?;
            ShardEdgeHandle::spawn_pinned_shard(core_id, driver, shard_dir, cfg)
        }
        #[cfg(target_os = "macos")]
        {
            let mode = if strict_fua {
                DurabilityMode::StrictFua
            } else {
                DurabilityMode::DirectNoCacheOnly
            };
            let driver = DarwinDriver::new(mode, 1024);
            ShardEdgeHandle::spawn_pinned_shard(core_id, driver, shard_dir, cfg)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = strict_fua;
            let driver = flux_io::SimDriver::new(2026);
            ShardEdgeHandle::spawn_pinned_shard(core_id, driver, shard_dir, cfg)
        }
    })
    .join()
    .map_err(|_| std::io::Error::other("shard boot thread panicked"))??;

    let handles = vec![single_handle];
    let license_guard = LicenseGuard::disabled();
    let tenant_registry = SingleNodeAuth::open_in_data_dir(&data_dir);

    let internal_sched_auth_key = api_key
        .clone()
        .or_else(|| Some(tenant_registry.internal_loopback_key().to_string()));
    let edge_obs = EdgeObservabilityState::new_with_replica(
        Some(data_dir.clone()),
        handles.clone(),
        local_grpc_url.clone(),
        internal_sched_auth_key,
        0,
    );
    edge_obs.register_and_persist_namespace("default");
    if let Some(ref extra_ns) = args.namespace {
        let trimmed = extra_ns.trim();
        if !trimmed.is_empty() {
            edge_obs.register_and_persist_namespace(trimmed);
        }
    }
    edge_obs.telemetry.install_global_panic_hook();

    let mut actual_metrics_addr: Option<SocketAddr> = None;
    if let Some(m_listen) = metrics_listen {
        let (bound_m_addr, _metrics_task) = bind_metrics_server_resolving_port(
            m_listen,
            handles.clone(),
            tenant_registry.clone(),
            license_guard,
            local_grpc_url.clone(),
            api_key.clone(),
            edge_obs.clone(),
        )
        .await?;
        actual_metrics_addr = Some(bound_m_addr);
        if !is_dev_mode {
            println!(
                "fluxd console & control-plane listening on http://{} (/ui, /api/v1/ui/*, /healthz, /metrics, /status.json)",
                bound_m_addr
            );
        }
    }

    let (telemetry_banner, telemetry_enabled) = dev_telemetry_status(is_dev_mode);
    if is_dev_mode {
        println!("Flux Dev Server ready");
        println!("  gRPC Endpoint : {actual_grpc_addr}");
        if let Some(m_addr) = actual_metrics_addr {
            println!("  Web Console   : http://{m_addr}/ui/");
        }
        println!("  Data Dir      : {}", data_dir.display());
        println!("  Telemetry     : {telemetry_banner}");
        println!("  License       : BUSL-1.1 (free for dev, CI & single-node production up to 16 vCPUs)");
        let _ = std::io::stdout().flush();
    } else {
        println!(
            "fluxd v0.1.0 listening on {} (Temporal WorkflowService gRPC, tls={}, single-node BUSL-1.1 up to 16 vCPUs, core={}, auth={}, data_dir={})",
            actual_grpc_addr,
            tls_enabled,
            core_id,
            if api_key.is_some() { "api-key" } else { "open" },
            data_dir.display()
        );
        let _ = std::io::stdout().flush();
    }

    if telemetry_enabled {
        spawn_dev_telemetry_loop(data_dir.clone(), edge_obs.clone());
    }

    let incoming = build_concurrent_grpc_incoming(grpc_listener, grpc_tls_acceptor);
    let telemetry_final = edge_obs.telemetry.clone();
    let strict_namespaces = !args.auto_create_namespaces;
    let grpc_svc = TemporalWorkflowServiceServer::from_shards_with_addr(handles, local_grpc_url)
        .with_api_key(api_key)
        .with_tenant_registry(tenant_registry.clone())
        .with_license_guard(license_guard)
        .with_observability(edge_obs)
        .with_strict_registered_namespaces(strict_namespaces);
    grpc_svc
        .hydrate_namespaces_and_search_attrs_from_shards()
        .await;
    let grpc_svc_shutdown = grpc_svc.clone();
    let grpc_svc_final = grpc_svc.clone();
    let telemetry_shutdown = telemetry_final.clone();
    let shutdown_started = std::sync::Arc::new(tokio::sync::Notify::new());
    let shutdown_started_sig = std::sync::Arc::clone(&shutdown_started);
    let operator_svc = grpc_svc.operator_service();
    let health_svc = grpc_svc.health_service();
    let serve_fut = server_builder
        .add_service(grpc_svc)
        .add_service(operator_svc)
        .add_service(health_svc)
        .serve_with_incoming_shutdown(incoming, async move {
            #[cfg(unix)]
            {
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = async {
                        if let Some(ref mut s) = sigterm {
                            let _ = s.recv().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                }
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }
            grpc_svc_shutdown.begin_drain();
            println!("\nShutting down fluxd cleanly...");
            telemetry_shutdown.mark_clean_shutdown();
            grpc_svc_shutdown.trigger_shutdown();
            shutdown_started_sig.notify_one();
        });
    tokio::pin!(serve_fut);
    let serve_res = tokio::select! {
        res = &mut serve_fut => Some(res),
        _ = async {
            shutdown_started.notified().await;
            tokio::time::sleep(Duration::from_millis(800)).await;
        } => None,
    };
    grpc_svc_final
        .graceful_shutdown_shards(Duration::from_millis(1500))
        .await;
    let _ = tenant_registry.save_to_disk();
    telemetry_final.mark_clean_shutdown();
    if let Some(res) = serve_res {
        res?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ensure_rustls_ring_provider();
    let cli = Cli::parse();

    match cli.command {
        None => run_server(cli.server, false).await,
        Some(Commands::Dev(dev_args)) => run_server(dev_args, true).await,
        Some(Commands::Status {
            endpoint,
            json,
            tls_ca,
        }) => {
            let ep = endpoint.unwrap_or_else(|| "http://127.0.0.1:9090".to_string());
            let path = if json { "/status.json" } else { "/status.txt" };
            let body = http_get_checked(&ep, path, tls_ca.as_deref()).await?;
            print!("{body}");
            Ok(())
        }
        Some(Commands::Ls {
            endpoint,
            limit,
            json,
            tls_ca,
        }) => {
            let ep = endpoint.unwrap_or_else(|| "http://127.0.0.1:9090".to_string());
            let path = if json {
                format!("/workflows.json?limit={limit}")
            } else {
                format!("/workflows.txt?limit={limit}")
            };
            let body = http_get_checked(&ep, &path, tls_ca.as_deref()).await?;
            print!("{body}");
            Ok(())
        }
        Some(Commands::Fork {
            pos,
            namespace,
            mut request_id,
            wake_barrier,
            api_key,
        }) => {
            let endpoint = pos[0].clone();
            let wf_id = pos[1].clone();
            let count: u32 = match pos.get(2) {
                Some(s) => {
                    let parsed: u32 = s.parse().map_err(|_| {
                        format!("invalid branch_count '{s}' (expected integer >= 1)")
                    })?;
                    if parsed == 0 {
                        return Err("branch_count must be >= 1".into());
                    }
                    parsed
                }
                None => 16,
            };
            let parent_run = pos.get(3).cloned().unwrap_or_else(|| format_run_id(0));
            if request_id.is_empty() {
                request_id = pos.get(4).cloned().unwrap_or_default();
            }
            let mut client = FluxTemporalClient::connect(endpoint)
                .await?
                .with_api_key(api_key.filter(|s| !s.trim().is_empty()));
            let resp = client
                .fork_workflow_execution(ForkWorkflowExecutionRequest {
                    namespace,
                    parent_execution: Some(WorkflowExecution {
                        workflow_id: wf_id,
                        run_id: parent_run,
                    }),
                    branch_count: count,
                    request_id,
                    wake_sleeping_timers: wake_barrier,
                })
                .await?;
            let runs: Vec<String> = resp
                .child_executions
                .into_iter()
                .map(|e| e.run_id)
                .collect();
            println!("{}|{}", resp.fork_latency_ns, runs.join(","));
            Ok(())
        }
        Some(Commands::Prune {
            pos,
            namespace,
            api_key,
        }) => {
            let endpoint = pos[0].clone();
            let wf_id = pos[1].clone();
            let csv = &pos[2];
            let execs: Vec<WorkflowExecution> = csv
                .split(',')
                .filter(|s| !s.is_empty())
                .map(|r| WorkflowExecution {
                    workflow_id: wf_id.clone(),
                    run_id: r.to_string(),
                })
                .collect();
            if execs.is_empty() {
                return Err("missing comma_separated_run_ids for 'fluxd prune'".into());
            }
            let mut client = FluxTemporalClient::connect(endpoint)
                .await?
                .with_api_key(api_key.filter(|s| !s.trim().is_empty()));
            let resp = client
                .prune_workflow_branches(PruneWorkflowBranchesRequest {
                    namespace,
                    executions_to_prune: execs,
                })
                .await?;
            println!("{}", resp.pruned_count);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn dev_mode_socket_port_override_preserves_host_ip() {
        assert_eq!(
            replace_socket_port("127.0.0.1:7233", 17233),
            "127.0.0.1:17233"
        );
        assert_eq!(replace_socket_port("0.0.0.0:7233", 8233), "0.0.0.0:8233");
        assert_eq!(replace_socket_port("[::1]:7233", 9233), "[::1]:9233");
    }

    #[test]
    fn cas_arena_mb_overflow_and_u32_sector_cap_validation() {
        assert_eq!(resolve_cas_arena_bytes(0).unwrap(), 4 * 1024 * 1024);
        assert_eq!(resolve_cas_arena_bytes(256).unwrap(), 256 * 1024 * 1024);
        assert_eq!(
            resolve_cas_arena_bytes(16_777_215).unwrap(),
            16_777_215u64 * 1024 * 1024
        );
        assert!(resolve_cas_arena_bytes(16_777_216).is_err());
        assert!(resolve_cas_arena_bytes(u64::MAX).is_err());

        // Auto-grow ceiling and CAS read cache sizing helpers
        assert_eq!(
            resolve_max_cas_arena_bytes(256 * 1024 * 1024, 4096).unwrap(),
            4096 * 1024 * 1024
        );
        assert_eq!(
            resolve_max_cas_arena_bytes(512 * 1024 * 1024, 256).unwrap(),
            512 * 1024 * 1024
        );
        assert!(resolve_max_cas_arena_bytes(256 * 1024 * 1024, 16_777_216).is_err());
        assert!(resolve_max_cas_arena_bytes(256 * 1024 * 1024, u64::MAX).is_err());

        assert_eq!(
            resolve_cas_cache_bytes(256 * 1024 * 1024, None).unwrap(),
            64 * 1024 * 1024
        );
        assert_eq!(
            resolve_cas_cache_bytes(64 * 1024 * 1024, None).unwrap(),
            16 * 1024 * 1024
        );
        assert_eq!(
            resolve_cas_cache_bytes(256 * 1024 * 1024, Some(0)).unwrap(),
            0
        );
        assert_eq!(
            resolve_cas_cache_bytes(256 * 1024 * 1024, Some(32)).unwrap(),
            32 * 1024 * 1024
        );
        assert!(resolve_cas_cache_bytes(256 * 1024 * 1024, Some(u64::MAX)).is_err());

        let cli_default = Cli::try_parse_from(["fluxd"]).unwrap();
        assert_eq!(cli_default.server.cas_arena_mb, 256);
        assert_eq!(cli_default.server.max_cas_arena_mb, 4096);
        assert_eq!(cli_default.server.cas_cache_mb, None);

        let cli_dev = Cli::try_parse_from([
            "fluxd",
            "dev",
            "--max-cas-arena-mb",
            "2048",
            "--cas-cache-mb",
            "16",
        ])
        .unwrap();
        match cli_dev.command {
            Some(Commands::Dev(dev_args)) => {
                assert_eq!(dev_args.max_cas_arena_mb, 2048);
                assert_eq!(dev_args.cas_cache_mb, Some(16));
            }
            other => panic!("expected Commands::Dev, got {other:?}"),
        }
    }

    #[test]
    fn clap_rejects_cluster_and_enterprise_subcommands_and_enforces_secret_0600() {
        Cli::command().debug_assert();

        // Unknown / stripped multi-node & enterprise flags/subcommands MUST fail cleanly:
        assert!(Cli::try_parse_from(["fluxd", "--peers", "1=127.0.0.1:7234"]).is_err());
        assert!(Cli::try_parse_from(["fluxd", "--replica-id", "1"]).is_err());
        assert!(Cli::try_parse_from(["fluxd", "backup", "./out"]).is_err());
        assert!(Cli::try_parse_from(["fluxd", "restore", "./in", "./out"]).is_err());
        assert!(Cli::try_parse_from(["fluxd", "license", "verify", "tok"]).is_err());

        // Single-node flags parse cleanly:
        assert!(Cli::try_parse_from([
            "fluxd",
            "--listen",
            "127.0.0.1:0",
            "--metrics-listen",
            "127.0.0.1:0",
            "--fast-dev-nosync"
        ])
        .is_ok());
        assert!(Cli::try_parse_from(["fluxd", "dev", "--port", "0", "--ui-port", "0"]).is_ok());

        let tmp =
            std::env::temp_dir().join(format!("fluxd_secret_0600_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let seed1 = resolve_local_crypto_seed(None, None, &tmp).unwrap();
        let seed2 = resolve_local_crypto_seed(Some(""), None, &tmp).unwrap();
        assert_eq!(seed1.len(), 32);
        assert_eq!(seed1, seed2);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(tmp.join("flux.secret"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "flux.secret must have 0600 permissions");
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn fs2_double_daemon_directory_lock_and_telemetry_payload_format() {
        let tmp = std::env::temp_dir().join(format!("fluxd_fs2_lock_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let lock1 = acquire_data_dir_lock(&tmp).expect("first lock must succeed");
        let err = acquire_data_dir_lock(&tmp).unwrap_err();
        assert!(err.contains("already locked"), "got: {err}");
        drop(lock1);
        let lock2 = acquire_data_dir_lock(&tmp).expect("re-acquiring after drop must succeed");
        drop(lock2);
        let _ = std::fs::remove_dir_all(&tmp);

        let agents = vec![
            "temporal-typescript/1.25.0".to_string(),
            "temporal-python/1.37.0".to_string(),
        ];
        let payload = build_dev_telemetry_payload(
            "first_workflow",
            "0123456789abcdef",
            "fedcba9876543210",
            "bsl-single-node",
            true,
            "github-actions",
            42,
            120,
            3,
            7,
            1,
            &agents,
        );
        let parsed: serde_json::Value =
            serde_json::from_str(&payload).expect("valid telemetry JSON");
        assert_eq!(parsed["event"], "first_workflow");
        assert_eq!(parsed["edition"], "bsl-single-node");
        assert_eq!(parsed["workflows_started"], 3);
        assert_eq!(parsed["forks_executed"], 1);

        // Source builds default outbound telemetry OFF (`official_release_feature == false`),
        // production mode (`is_dev_mode == false`) NEVER enables telemetry, and DO_NOT_TRACK
        // parses case-insensitively (`"1" | "true" | "yes"` vs `"0" | "false"`).
        assert_eq!(
            resolve_dev_telemetry_state(true, false, None, None, false, false),
            ("disabled (source build)", false)
        );
        assert_eq!(
            resolve_dev_telemetry_state(false, true, None, None, false, true),
            ("disabled", false)
        );
        assert_eq!(
            resolve_dev_telemetry_state(true, true, None, Some("TRUE"), false, true).1,
            false
        );
        assert_eq!(
            resolve_dev_telemetry_state(true, true, None, Some("Yes"), false, true).1,
            false
        );
        assert_eq!(
            resolve_dev_telemetry_state(true, true, None, Some("0"), false, true).1,
            true
        );
        assert_eq!(
            resolve_dev_telemetry_state(true, true, None, Some("false"), false, true).1,
            true
        );
        assert_eq!(
            resolve_dev_telemetry_state(true, true, Some("0"), None, false, true).1,
            false
        );
    }
}

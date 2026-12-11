use std::io::{BufRead as _, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

fn generate_test_tls_materials(
    dir: &Path,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let ca_key = dir.join("ca.key");
    let ca_crt = dir.join("ca.crt");
    let srv_key = dir.join("srv.key");
    let srv_csr = dir.join("srv.csr");
    let srv_crt = dir.join("srv.crt");
    let ext_cfg = dir.join("ext.cnf");

    std::fs::write(
        &ext_cfg,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n",
    )
    .unwrap();

    assert!(Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            &ca_key.to_string_lossy(),
            "-out",
            &ca_crt.to_string_lossy(),
            "-days",
            "365",
            "-subj",
            "/CN=FluxTestRootCA",
        ])
        .status()
        .unwrap()
        .success());

    assert!(Command::new("openssl")
        .args([
            "req",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            &srv_key.to_string_lossy(),
            "-out",
            &srv_csr.to_string_lossy(),
            "-subj",
            "/CN=localhost",
        ])
        .status()
        .unwrap()
        .success());

    assert!(Command::new("openssl")
        .args([
            "x509",
            "-req",
            "-in",
            &srv_csr.to_string_lossy(),
            "-CA",
            &ca_crt.to_string_lossy(),
            "-CAkey",
            &ca_key.to_string_lossy(),
            "-CAcreateserial",
            "-out",
            &srv_crt.to_string_lossy(),
            "-days",
            "365",
            "-extfile",
            &ext_cfg.to_string_lossy(),
        ])
        .status()
        .unwrap()
        .success());

    (ca_crt, srv_crt, srv_key)
}

#[test]
fn fluxd_ephemeral_ports_fs2_double_daemon_lock_and_single_node_cli_surface() {
    let bin = env!("CARGO_BIN_EXE_fluxd");
    let tmp = std::env::temp_dir().join(format!("fluxd_cli_integ_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    // 1. Unknown or enterprise-only flags/subcommands MUST exit non-zero:
    for disallowed in [
        &["--raft-addr", "0.0.0.0:7300"][..],
        &["--peers", "1=127.0.0.1:7234"][..],
        &["backup", "./out"][..],
        &["restore", "./in", "./out"][..],
        &["license", "keygen"][..],
    ] {
        let out = Command::new(bin)
            .args(disallowed)
            .output()
            .expect("run fluxd disallowed flag");
        assert!(!out.status.success(), "expected failure for {disallowed:?}");
    }

    // 2. Ephemeral `:0` ports bind BEFORE printing startup banner:
    let mut daemon1 = Command::new(bin)
        .env("FLUX_TELEMETRY", "0")
        .args([
            "dev",
            "--port",
            "0",
            "--ui-port",
            "0",
            "--data-dir",
            &tmp.to_string_lossy(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn fluxd dev");

    let stdout = daemon1.stdout.take().unwrap();
    let mut rdr = BufReader::new(stdout);
    let mut banner = String::new();
    let mut http_endpoint = String::new();
    for _ in 0..6 {
        let mut line = String::new();
        let n = rdr.read_line(&mut line).unwrap_or(0);
        if n == 0 {
            break;
        }
        if let Some(rest) = line.trim().strip_prefix("Web Console   : ") {
            http_endpoint = rest.trim_end_matches("/ui/").to_string();
        }
        banner.push_str(&line);
    }
    assert!(
        banner.contains("Flux Dev Server ready"),
        "unexpected startup banner: {banner}"
    );
    assert!(
        banner.contains("Telemetry     : disabled (source build)"),
        "source build must default telemetry OFF in banner, got:\n{banner}"
    );
    assert!(
        banner.contains("single-node production up to 16 vCPUs"),
        "startup banner must mention single-node production scope, got:\n{banner}"
    );
    assert!(
        !banner.contains(":0\n") && !banner.contains(":0/"),
        "startup banner must report OS-assigned ports, got:\n{banner}"
    );
    assert!(
        !http_endpoint.is_empty(),
        "missing Web Console URL in:\n{banner}"
    );

    // 3. `fluxd status --json` succeeds against the running single-node server:
    let status_out = Command::new(bin)
        .args(["status", &http_endpoint, "--json"])
        .output()
        .expect("run fluxd status");
    assert!(status_out.status.success());
    let status_json: serde_json::Value =
        serde_json::from_slice(&status_out.stdout).expect("parse status.json");
    assert_eq!(status_json["ok"], true);
    assert_eq!(status_json["shards_count"], 1);

    // 4. Second `fluxd` process against the same `--data-dir` MUST fail immediately via `fs2`:
    let daemon2 = Command::new(bin)
        .env("FLUX_TELEMETRY", "0")
        .args([
            "dev",
            "--port",
            "0",
            "--ui-port",
            "0",
            "--data-dir",
            &tmp.to_string_lossy(),
        ])
        .output()
        .expect("spawn second fluxd");
    assert!(
        !daemon2.status.success(),
        "second fluxd must be blocked by flux.lock"
    );
    let d2_stderr = String::from_utf8_lossy(&daemon2.stderr);
    assert!(
        d2_stderr.contains("already locked"),
        "expected lock error, got: {d2_stderr}"
    );

    let _ = daemon1.kill();
    let _ = daemon1.wait();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fluxd_native_rustls_grpc_server_and_namespace_enforcement() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let bin = env!("CARGO_BIN_EXE_fluxd");
    let tmp = std::env::temp_dir().join(format!("fluxd_native_tls_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let cert_dir = tmp.join("certs");
    std::fs::create_dir_all(&cert_dir).unwrap();
    let (ca_crt, srv_crt, srv_key) = generate_test_tls_materials(&cert_dir);
    let data_dir = tmp.join("data");

    let mut tls_daemon = Command::new(bin)
        .env("FLUX_TELEMETRY", "0")
        .args([
            "--listen",
            "127.0.0.1:0",
            "--metrics-listen",
            "127.0.0.1:0",
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--tls-cert",
            &srv_crt.to_string_lossy(),
            "--tls-key",
            &srv_key.to_string_lossy(),
            "--fast-dev-nosync",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn native TLS fluxd");

    let stdout = tls_daemon.stdout.take().unwrap();
    let mut rdr = BufReader::new(stdout);
    let mut metrics_addr = String::new();
    let mut grpc_addr = String::new();
    for _ in 0..4 {
        let mut line = String::new();
        let n = rdr.read_line(&mut line).unwrap_or(0);
        if n == 0 {
            break;
        }
        if let Some(after) = line.strip_prefix("fluxd console & control-plane listening on http://")
        {
            metrics_addr = after.split_whitespace().next().unwrap_or("").to_string();
        }
        if let Some(after) = line.strip_prefix("fluxd v0.1.0 listening on ") {
            grpc_addr = after.split_whitespace().next().unwrap_or("").to_string();
            break;
        }
    }
    assert!(!grpc_addr.is_empty() && !grpc_addr.ends_with(":0"));
    assert!(!metrics_addr.is_empty() && !metrics_addr.ends_with(":0"));

    let ca_pem = std::fs::read(&ca_crt).unwrap();

    // Plaintext HTTP/2 preface to TLS-enabled gRPC port receives helpful HTTP/1.1 400 Bad Request hint:
    {
        let mut plain_tcp = tokio::net::TcpStream::connect(&grpc_addr).await.unwrap();
        plain_tcp
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .unwrap();
        let mut hint_buf = Vec::new();
        plain_tcp.read_to_end(&mut hint_buf).await.unwrap();
        let hint_str = String::from_utf8_lossy(&hint_buf);
        assert!(hint_str.starts_with("HTTP/1.1 400 Bad Request"));
        assert!(hint_str.contains("Client sent plaintext HTTP/gRPC to a TLS-enabled Flux port"));
    }

    // Idle half-open TCP socket cannot head-of-line block concurrent TLS 1.3 handshakes:
    let _stalled_half_open = tokio::net::TcpStream::connect(&grpc_addr).await.unwrap();
    let mut join_set = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let ep = format!("https://{grpc_addr}");
        let ca = ca_pem.clone();
        join_set.spawn(async move {
            let ch = Channel::from_shared(ep)
                .unwrap()
                .tls_config(
                    ClientTlsConfig::new()
                        .domain_name("localhost")
                        .ca_certificate(Certificate::from_pem(ca)),
                )
                .unwrap()
                .connect()
                .await
                .expect("concurrent TLS 1.3 gRPC connect must succeed");
            drop(ch);
        });
    }
    while let Some(res) = join_set.join_next().await {
        res.expect("concurrent TLS task panicked");
    }

    let channel = Channel::from_shared(format!("https://{grpc_addr}"))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(ca_pem)),
        )
        .unwrap()
        .connect()
        .await
        .expect("native TLS 1.3 gRPC connect must succeed");

    {
        use flux_proto::temporal::api::workflowservice::v1::workflow_service_client::WorkflowServiceClient;
        use flux_proto::temporal::api::workflowservice::v1::DescribeNamespaceRequest;
        let mut ws_cli = WorkflowServiceClient::new(channel.clone());
        let ok_def = ws_cli
            .describe_namespace(DescribeNamespaceRequest {
                namespace: "default".to_string(),
                ..Default::default()
            })
            .await;
        assert!(ok_def.is_ok(), "default namespace must exist on boot");

        let unreg_st = ws_cli
            .list_workflow_executions(
                flux_proto::temporal::api::workflowservice::v1::ListWorkflowExecutionsRequest {
                    namespace: "never-registered-ns".to_string(),
                    page_size: 10,
                    ..Default::default()
                },
            )
            .await
            .expect_err("unregistered namespace must return NOT_FOUND by default");
        assert_eq!(unreg_st.code(), tonic::Code::NotFound);
    }
    drop(channel);

    let _ = tls_daemon.kill();
    let _ = tls_daemon.wait();
    let _ = std::fs::remove_dir_all(&tmp);
}

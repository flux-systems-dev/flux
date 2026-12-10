# Building & Developing Locally

## Prerequisites

* **Rust:** Stable toolchain `1.89+` ([rustup.rs](https://rustup.rs))
* **Protocol Buffers compiler (`protoc`):**
  * **macOS:** `brew install protobuf`
  * **Ubuntu / Debian:** `sudo apt-get update && sudo apt-get install -y protobuf-compiler pkg-config`

## Build `fluxd`

Clone the repository and build the optimized `--release` binary:

```bash
git clone https://github.com/flux-systems-dev/flux.git
cd flux
cargo build --release -p fluxd
```

## Run `fluxd`

Start the local development server (gRPC on `127.0.0.1:7233`, Web Console and metrics on `127.0.0.1:9090`):

```bash
./target/release/fluxd dev
```

For durable single-node execution backed by a dedicated directory (`O_DIRECT` / `io_uring` on Linux, `F_NOCACHE` / `F_FULLFSYNC` on macOS):

```bash
./target/release/fluxd \
  --listen 127.0.0.1:7233 \
  --metrics-listen 127.0.0.1:9090 \
  --data-dir ./flux-data
```

Optional bearer-token authentication for single-node deployments:

```bash
./target/release/fluxd \
  --listen 0.0.0.0:7233 \
  --metrics-listen 127.0.0.1:9090 \
  --data-dir ./flux-data \
  --api-key "your-secret-token"
```

## Run the test suite

```bash
cargo test --release --workspace
```

## Workspace layout

* [`crates/flux-proto`](../crates/flux-proto): Temporal gRPC API and Flux `fork`/`prune` protobuf definitions.
* [`crates/flux-io`](../crates/flux-io): Pre-allocated `HugeArena`, 4 KiB DMA buffer pool, Linux `io_uring` driver, macOS `F_FULLFSYNC` driver, and deterministic fault-injecting `SimDriver`.
* [`crates/flux-wal`](../crates/flux-wal): SuperBlock store, checksummed 4 KiB ping-pong write-ahead log, and `BLAKE3` content-addressed payload arena (`.flux.cas`).
* [`crates/flux-core`](../crates/flux-core): Single-threaded `ShardCore` execution state machine, Copy-on-Write `DagArena` for live branching, hierarchical timing wheel, and cold-sleep tier (`.flux.cold`).
* [`crates/flux-temporal-edge`](../crates/flux-temporal-edge): Temporal `WorkflowService` / `OperatorService` gRPC server, on-demand event history synthesizer, SQLite visibility index, Web Console (`/ui/`), and Prometheus metrics (`/metrics`).
* [`crates/fluxd`](../crates/fluxd): `fluxd` server and CLI entrypoint (`dev`, `status`, `ls`, `fork`, `prune`).
* [`crates/flux-bench`](../crates/flux-bench): Storage, branching, and gRPC microbenchmarks.
* [`sdk/`](../sdk): `Apache-2.0 OR MIT` client companion packages for Python, TypeScript, and Go.
* [`tests/sdk_compat/`](../tests/sdk_compat): `Apache-2.0 OR MIT` end-to-end compatibility suites for Java, Ruby, and PHP.

## Telemetry

* **Source builds (`cargo build`):** Outbound telemetry is **disabled by default** (`official-release-telemetry` Cargo feature is off). Source builds make zero outbound network requests.
* **Official prebuilt Docker images:** `fluxd dev` sends anonymous aggregate counters (`version`, `os`, `arch`, `in_docker`, `in_ci`, SDK family, and aggregate workflow/activity/fork counts; never workflow IDs, names, task queues, payloads, hostnames, or environment variables; see `build_dev_telemetry_payload` in [`crates/fluxd/src/main.rs`](../crates/fluxd/src/main.rs)). Set `FLUX_TELEMETRY=0` or `DO_NOT_TRACK=1` to disable. Production `fluxd` server mode never sends telemetry.

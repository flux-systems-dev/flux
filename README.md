[![CI](https://github.com/flux-systems-dev/flux/actions/workflows/ci.yml/badge.svg)](https://github.com/flux-systems-dev/flux/actions/workflows/ci.yml)
[![Documentation](https://img.shields.io/badge/docs-reference-256cf0)](https://tryflux.dev/docs)
[![Quickstart](https://img.shields.io/badge/quickstart-2_min-256cf0)](./docs/quickstart.md)
[![Benchmarks](https://img.shields.io/badge/benchmarks-DurableBench-256cf0)](https://tryflux.dev/benchmarks)
[![Follow @tryflux_dev](https://img.shields.io/badge/X-%40tryflux__dev-0c1126?logo=x)](https://x.com/tryflux_dev)

# Flux - Durable execution in a single Rust binary

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/overview-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="./docs/assets/overview-light.png">
    <img alt="Flux overview" src="./docs/assets/overview-light.png" width="100%">
  </picture>
</p>

[Flux](https://tryflux.dev) (`fluxd`) is a single-binary durable execution server written in Rust that speaks the native Temporal gRPC protocol with zero external databases and up to `64 MiB` native payloads.

## Try it in 30 seconds

Start the server (Temporal gRPC on `:7233`, embedded Web Console on `:9090/ui/`):

```bash
docker run --rm -p 7233:7233 -p 9090:9090 public.ecr.aws/q2q3q6n9/fluxd:latest
```

Point any existing Temporal worker or client at `localhost:7233`:

```diff
 from temporalio.client import Client

-client = await Client.connect("temporal.internal:7233", namespace="default")
+client = await Client.connect("localhost:7233", namespace="default")
 result = await client.execute_workflow(OrderWorkflow.run, "order-42", id="wf-42", task_queue="orders")
```

Open **`http://localhost:9090/ui/`** to inspect live histories, payloads, schedules, and task queues.

* Want a full walkthrough? Follow the [2-Minute Quickstart](./docs/quickstart.md).
* Want a 15-second interactive demo (`6 MiB` context + `8`-way live workflow fork)? Run `curl -sSL https://tryflux.dev/try.sh | sh`.

## Verified 7/7 Official Temporal SDKs

You do **not** install a proprietary SDK to run workflows on Flux. Install the unmodified official Temporal SDK for your language and connect to `localhost:7233`:

| Language | Official Package | Verification Status | Docs / Upstream |
| :--- | :--- | :--- | :--- |
| **Python** | `pip install temporalio` | Verified (end-to-end worker, client & agent suite) | [Guide](./docs/sdk-guides.md#python) · [`temporalio/sdk-python`](https://github.com/temporalio/sdk-python) |
| **TypeScript** | `npm install @temporalio/client @temporalio/worker` | Verified (end-to-end worker, client & agent suite) | [Guide](./docs/sdk-guides.md#typescript) · [`temporalio/sdk-typescript`](https://github.com/temporalio/sdk-typescript) |
| **Go** | `go get go.temporal.io/sdk` | Verified (end-to-end suite + `temporalio/omes`) | [Guide](./docs/sdk-guides.md#go) · [`temporalio/sdk-go`](https://github.com/temporalio/sdk-go) |
| **Java** | `io.temporal:temporal-sdk` | `12/12` passing ([`tests/sdk_compat/java`](./tests/sdk_compat/java)) | [Guide](./docs/sdk-guides.md#java) · [`temporalio/sdk-java`](https://github.com/temporalio/sdk-java) |
| **Ruby** | `gem install temporalio` | `12/12` passing ([`tests/sdk_compat/ruby`](./tests/sdk_compat/ruby)) | [Guide](./docs/sdk-guides.md#ruby) · [`temporalio/sdk-ruby`](https://github.com/temporalio/sdk-ruby) |
| **PHP** | `composer require temporal/sdk` | `12/12` passing ([`tests/sdk_compat/php`](./tests/sdk_compat/php)) | [Guide](./docs/sdk-guides.md#php) · [`temporalio/sdk-php`](https://github.com/temporalio/sdk-php) |
| **.NET** | `dotnet add package Temporalio` | `23/23` passing (`Temporalio` compatibility suite) | [`temporalio/sdk-dotnet`](https://github.com/temporalio/sdk-dotnet) |

Optional `Apache-2.0 OR MIT` add-on packages in [`sdk/`](./sdk) are only needed if you want Flux-specific extensions (`fork()` / `prune()` helpers and pre-configured `64 MiB` gRPC transport limits).

## Flux vs. Temporal OSS / `start-dev`

| Capability | Flux (`fluxd`) | `temporal server start-dev` | Temporal OSS (Self-Hosted) |
| :--- | :--- | :--- | :--- |
| **Containers / processes** | `1` static Rust binary | `1` Go dev binary | `4+` Go services + DB + UI (+ optional ES) |
| **External database** | None (embedded storage) | None (SQLite / in-memory dev only) | PostgreSQL, MySQL, or Cassandra |
| **Payload size cap** | `64 MiB` native (content-addressed dedup) | `2 MiB` blob / `4 MiB` gRPC | `2 MiB` blob / `4 MiB` gRPC |
| **Built-in Web UI** | Yes (`:9090/ui/`, embedded) | Yes (`:8233`) | Separate container (`temporalio/ui`) |
| **All 7 official SDKs** | Yes (Python, TS, Go, Java, Ruby, PHP, .NET) | Yes | Yes |
| **Live workflow `fork(N)`** | Yes (copy-on-write mid-flight branching) | No | No |
| **Disk durability** | Full fsynced write-ahead log (dev + single-node prod) | Ephemeral dev/CI server (not for production) | Full durability via external DB cluster |
| **License** | `BUSL-1.1` (server/UI; free for dev, CI & single-node <= `16 vCPUs`; `Apache-2.0` after 4 yrs); `Apache-2.0 OR MIT` (`sdk/`, `tests/`) | `MIT` | `MIT` |

## Benchmarks

Flux is benchmarked continuously against Temporal OSS (PostgreSQL 16), Restate, DBOS, and Hatchet on AWS Nitro NVMe hardware using the reproducible DurableBench suite (including unmodified `temporalio/omes` workloads).

* Full methodology, charts, and reproduction scripts: **[tryflux.dev/benchmarks](https://tryflux.dev/benchmarks)** · **[Download PDF Report](https://tryflux.dev/DurableBench_2026_Report.pdf)**

Measured on dedicated AWS Nitro NVMe hardware (`i4i.2xlarge` server + `c7i.4xlarge` load generator, synchronous disk commits on all engines, Flux `8e17ad5`):

| Workload | Flux (`8e17ad5`) | Temporal + PG16 | Temporal `start-dev` | Flux vs. Temporal + PG16 |
|---|---:|---:|---:|---|
| **`temporalio/omes` 60-Action Graph (`O3`)** | **`158.1 ms`** | `2,268.6 ms` | `1,208.9 ms` | **14.35× faster** |
| **`temporalio/omes` 64× Concurrency (`O2`)** | **`326.4 wf/s`** | `66.3 wf/s` | `40.7 wf/s` | **4.93× faster** |
| **`temporalio/omes` Sequential (`O1`)** | **`15.8 ms`** | `48.0 ms` | `105.7 ms` | **3.05× faster** |
| **10-Step Workflow `p50` / `p99` (`W1`)** | **`5.79 / 6.50 ms`** | `15.06 / 216.3 ms` | `12.60 / 16.5 ms` | **2.60× p50 · 33.3× lower p99** |
| **Noisy-Neighbor VIP `p99` (`W9`)** | **`135.8 ms` (#1)** | `504.4 ms` | `811.0 ms` | **3.72× lower tail latency** |
| **4–8 MiB AI Agent Context (`W4`)** | **`609 / 1,237 ms`** | **CRASH (`> 4 MiB`)** | **CRASH (`> 4 MiB`)** | **Up to 64 MiB native** |
| **Physical SSD Written (`384 MiB` shared, `W8E`)** | **`10.28 MiB`** | **CRASH (`> 4 MiB`)** | **CRASH (`> 4 MiB`)** | **130× less than Restate, 184× less than DBOS** |
| **Peak Server Memory (RSS)** | **`393 MiB`** | `1,319 MiB` | `164 MiB` | **3.36× less RAM** |

## Core capabilities

* **Drop-in Wire Compatibility:** Implements `WorkflowService` and `OperatorService` on `:7233`. Existing workflows, activities, signals, queries, updates, child workflows, and cron schedules run without rewriting worker code.
* **Zero External Databases:** Persists workflow state, task queues, timers, and visibility queries inside one Rust binary with checksummed write-ahead logs. No PostgreSQL, Cassandra, or Elasticsearch required.
* **Live Workflow Forking (`fork(N)`):** Split an in-flight workflow from its current checkpoint into parallel live branches, evaluate candidates concurrently, and keep the best result without re-running completed steps.
* **64 MiB Content-Addressed Payloads:** Pass multi-megabyte LLM prompts, tool outputs, and binary artifacts directly between workflow steps with automatic `BLAKE3` deduplication instead of maintaining S3 claim-check glue.
* **Durable Timers & Schedules:** Sub-second timers, long-running multi-week sleeps, cron schedules, and automatic dead-worker lease recovery survive process restarts.
* **Built-in Web Console & Metrics:** Inspect live workflow histories, payloads, schedules, health (`/healthz`), and Prometheus metrics (`/metrics`) out of the box on `:9090`.

## Install

### Docker (multi-arch `linux/amd64` & `linux/arm64`)

```bash
docker run --rm -p 7233:7233 -p 9090:9090 public.ecr.aws/q2q3q6n9/fluxd:latest
```

To persist state across restarts, mount `/var/lib/flux`:

```bash
docker run -d --name fluxd \
  -p 7233:7233 -p 9090:9090 \
  -v flux-data:/var/lib/flux \
  public.ecr.aws/q2q3q6n9/fluxd:latest
```

### Prebuilt binaries (macOS & Linux)

Download standalone `fluxd` archives (`aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`) and `SHA256SUMS.txt` from [GitHub Releases](https://github.com/flux-systems-dev/flux/releases/latest):

```bash
# Example (macOS arm64; replace target for Linux x86_64 / arm64 or macOS x86_64):
curl -fsSL https://github.com/flux-systems-dev/flux/releases/latest/download/fluxd-v0.1.0-aarch64-apple-darwin.tar.gz \
  | tar -xz --strip-components=1
./fluxd dev
```

### Build from source

See [Building & Developing Locally](./docs/local-development.md) for compiling `fluxd` with Cargo on macOS and Linux.

## Repository Layout

* [`crates/`](./crates): Rust workspace (`flux-proto`, `flux-io`, `flux-wal`, `flux-core`, `flux-temporal-edge`, `flux-bench`, `fluxd`).
* [`ui/`](./ui): React + TypeScript + Tailwind source for the embedded Web Console (`/ui/`). Pre-built assets are embedded in `fluxd`; to rebuild after editing `ui/`, run:

```bash
cd ui && npm install && npm run sync-ui
```

* [`sdk/`](./sdk): Optional `Apache-2.0 OR MIT` companion packages (`python`, `typescript`, `go`).
* [`tests/sdk_compat/`](./tests/sdk_compat): `Apache-2.0 OR MIT` end-to-end compatibility suites currently checked in for `java/`, `ruby/`, and `php/`.
* [`docs/`](./docs): Quickstart, SDK guides, and local development documentation.

## Telemetry

* **Source builds (`cargo build`):** Outbound telemetry is **disabled by default** (`official-release-telemetry` Cargo feature is off) and makes zero outbound network requests.
* **Official prebuilt Docker images:** `fluxd dev` reports anonymous aggregate counters only (never workflow IDs, names, payloads, hostnames, or environment variables; see `build_dev_telemetry_payload` in [`crates/fluxd/src/main.rs`](./crates/fluxd/src/main.rs)). Set `FLUX_TELEMETRY=0` or `DO_NOT_TRACK=1` to disable. Production `fluxd` server mode never sends telemetry.

## Community & Support

* [Documentation](https://tryflux.dev/docs): API reference, deployment, and configuration guides.
* [GitHub Discussions](https://github.com/flux-systems-dev/flux/discussions): Q&A, architecture questions, and deployment help.
* [GitHub Issues](https://github.com/flux-systems-dev/flux/issues): Bug reports and SDK compatibility edge cases.
* [@tryflux_dev on X](https://x.com/tryflux_dev): Release notes and engineering updates.
* [engineering@tryflux.dev](mailto:engineering@tryflux.dev): Direct engineering contact.

## Contributing & Local Development

Bug reports, SDK compatibility test cases, and pull requests are welcome. Read [Building & Developing Locally](./docs/local-development.md) to compile `fluxd` and run the workspace test suite.

## License

* **Server, Core Crates (`crates/*`) & Web Console (`ui/*`):** [`BUSL-1.1`](./LICENSE) (free for development, CI/CD, testing, and standalone single-node production up to `16 vCPUs`, converting automatically to `Apache-2.0` after 4 years; managed or embedded commercial orchestration services and multi-node clustering require a commercial license).
* **Client SDKs (`sdk/*`) & Compatibility Suites (`tests/*`):** Dual-licensed under `Apache-2.0 OR MIT` ([`sdk/LICENSE-APACHE`](./sdk/LICENSE-APACHE), [`sdk/LICENSE-MIT`](./sdk/LICENSE-MIT)).
* **Disclaimers & Third-Party Notices:** Provided `"AS IS"` without warranty or liability; see [`NOTICE`](./NOTICE) and [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md).

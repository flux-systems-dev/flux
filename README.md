[![CI](https://github.com/flux-systems-dev/flux/actions/workflows/ci.yml/badge.svg)](https://github.com/flux-systems-dev/flux/actions/workflows/ci.yml)
[![Documentation](https://img.shields.io/badge/docs-reference-256cf0)](https://tryflux.dev/docs)
[![Quickstart](https://img.shields.io/badge/quickstart-2_min-256cf0)](./docs/quickstart.md)
[![Follow @tryflux_dev](https://img.shields.io/badge/X-%40tryflux__dev-0c1126?logo=x)](https://x.com/tryflux_dev)

# Flux - Durable execution in a single Rust binary

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/overview-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="./docs/assets/overview-light.png">
    <img alt="Flux overview" src="./docs/assets/overview-light.png" width="100%">
  </picture>
</p>

[Flux](https://tryflux.dev) (`fluxd`) is a single-binary durable execution server written in Rust that speaks the native Temporal gRPC protocol.

Existing Temporal workers connect by changing one address string, with no external database or search cluster to deploy:

* [Durable AI Agents & Tool Loops](./docs/quickstart.md#3-fork-a-running-workflow)
* [Workflows-as-Code](./docs/quickstart.md#2-run-your-first-workflow)
* [Live Workflow Forking (`fork(N)` & Best-of-N)](./docs/quickstart.md#3-fork-a-running-workflow)
* [Timers, Retries, & Cron Schedules](https://tryflux.dev/docs#schedules-and-recovery)
* [Large Context State (up to 64 MiB)](https://tryflux.dev/docs#cas-and-e2ee)

## Get started

1. [Follow the 2-Minute Quickstart](./docs/quickstart.md) to boot `fluxd` locally and run your first workflow.
2. Or run the interactive 15-second demo (`6 MiB` context + `8`-way live workflow fork) with Docker:

```bash
curl -sSL https://tryflux.dev/try.sh | sh
```

## SDKs

You do **not** install a custom SDK to run workflows on Flux. Install the unmodified official Temporal SDK from your package manager and point `connect()` at `localhost:7233`:

* [Python](./docs/sdk-guides.md#python): official [`temporalio/sdk-python`](https://github.com/temporalio/sdk-python) (`pip install temporalio`)
* [TypeScript / JavaScript](./docs/sdk-guides.md#typescript): official [`temporalio/sdk-typescript`](https://github.com/temporalio/sdk-typescript) (`npm install @temporalio/client @temporalio/worker`)
* [Go](./docs/sdk-guides.md#go): official [`temporalio/sdk-go`](https://github.com/temporalio/sdk-go) (`go get go.temporal.io/sdk`)
* [Java](./docs/sdk-guides.md#java): official [`temporalio/sdk-java`](https://github.com/temporalio/sdk-java) (`io.temporal:temporal-sdk`)
* [Ruby](./docs/sdk-guides.md#ruby): official [`temporalio/sdk-ruby`](https://github.com/temporalio/sdk-ruby) (`gem install temporalio`)
* [PHP](./docs/sdk-guides.md#php): official [`temporalio/sdk-php`](https://github.com/temporalio/sdk-php) (`composer require temporal/sdk`)

Optional `Apache-2.0 OR MIT` add-on packages in [`sdk/`](./sdk) are only needed when using Flux extensions (`fork()` / `prune()` helpers and pre-configured `64 MiB` gRPC message limits).

## Install

### Run with Docker

```bash
docker run --rm -p 7233:7233 -p 9090:9090 public.ecr.aws/q2q3q6n9/fluxd:latest
```

* **Temporal gRPC Endpoint:** `localhost:7233` (namespace: `default`)
* **Built-in Web Console:** `http://localhost:9090/ui/`
* **Health & Metrics:** `http://localhost:9090/healthz` and `http://localhost:9090/metrics`

### Prebuilt binaries (macOS & Linux)

Download standalone `fluxd` archives (`aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`) and `SHA256SUMS.txt` from [GitHub Releases](https://github.com/flux-systems-dev/flux/releases/latest):

```bash
# Example (macOS Apple Silicon; replace target for Linux x86_64 / arm64 or macOS Intel):
curl -fsSL https://github.com/flux-systems-dev/flux/releases/latest/download/fluxd-v0.1.0-aarch64-apple-darwin.tar.gz \
  | tar -xz --strip-components=1
./fluxd dev
```

### Build from source

See [Building & Developing Locally](./docs/local-development.md) for building `fluxd` with Cargo on macOS and Linux.

## Core primitives

* **Drop-in Wire Compatibility:** Implements `WorkflowService` and `OperatorService` on `:7233`. Existing workflows, activities, signals, queries, updates, child workflows, and schedules run without code changes.
* **Embedded NVMe Storage:** Persists workflow state, task queues, timers, and visibility search inside a single binary with checksummed write-ahead logs. No PostgreSQL, Cassandra, or Elasticsearch required.
* **Live Workflow Forking:** Split a running workflow execution from its current checkpoint into parallel live branches (`fork(N)`), evaluate candidates concurrently, and keep the best result without re-running completed steps.
* **64 MiB Content-Addressed Payloads:** Pass multi-megabyte LLM prompts, tool outputs, and binary artifacts directly between steps with automatic `BLAKE3` deduplication.
* **Durable Timers & Schedules:** Sub-second timers, long-running 30-day sleeps, cron schedules, and automatic dead-worker lease recovery survive process restarts.
* **Built-in Web Console & Observability:** Inspect live workflow histories, payloads, schedules, and Prometheus metrics out of the box on `:9090/ui/`.

## Community & Support

* [Read the Documentation](https://tryflux.dev/docs) for full API and configuration guides.
* [Join GitHub Discussions](https://github.com/flux-systems-dev/flux/discussions) for Q&A, architecture discussions, and deployment help.
* [Open a GitHub Issue](https://github.com/flux-systems-dev/flux/issues) to report a bug or request a feature.
* [Follow @tryflux_dev on X](https://x.com/tryflux_dev) for release updates.
* Email [engineering@tryflux.dev](mailto:engineering@tryflux.dev) for questions or support.

## Repository Layout

* [`crates/`](./crates): Rust workspace (`flux-proto`, `flux-io`, `flux-wal`, `flux-core`, `flux-temporal-edge`, `flux-bench`, `fluxd`).
* [`ui/`](./ui): React + TypeScript + Tailwind source for the embedded Web Console (`/ui/`). Pre-built assets are embedded in `fluxd`; to rebuild them after editing `ui/`, run:

```bash
cd ui && npm install && npm run sync-ui
```

* [`sdk/`](./sdk): Optional `Apache-2.0 OR MIT` client companion packages (`python`, `typescript`, `go`).
* [`tests/sdk_compat/`](./tests/sdk_compat): `Apache-2.0 OR MIT` compatibility test suites for Java, Ruby, and PHP.
* [`docs/`](./docs): Quickstart, SDK guides, and local development documentation.

## Telemetry

* **Source builds (`cargo build`):** Outbound telemetry is **disabled by default** (`official-release-telemetry` Cargo feature is off) and makes zero outbound network requests.
* **Official prebuilt Docker images:** `fluxd dev` reports anonymous aggregate counters only (never workflow IDs, names, payloads, hostnames, or environment variables; see `build_dev_telemetry_payload` in [`crates/fluxd/src/main.rs`](./crates/fluxd/src/main.rs)). Set `FLUX_TELEMETRY=0` or `DO_NOT_TRACK=1` to disable. Production `fluxd` server mode never sends telemetry.

## Contributing & Local Development

Bug reports, compatibility test cases, and pull requests are welcome. Read [Building & Developing Locally](./docs/local-development.md) to compile `fluxd` and run the workspace test suite.

## License

* **Server, Core Crates (`crates/*`) & Web Console (`ui/*`):** [`BUSL-1.1`](./LICENSE) (free for development, CI/CD, testing, and standalone single-node production up to `16 vCPUs`, converting automatically to `Apache-2.0` after 4 years; managed or embedded commercial orchestration services and multi-node clustering require a commercial license).
* **Client SDKs (`sdk/*`) & Compatibility Suites (`tests/*`):** Dual-licensed under `Apache-2.0 OR MIT` ([`sdk/LICENSE-APACHE`](./sdk/LICENSE-APACHE), [`sdk/LICENSE-MIT`](./sdk/LICENSE-MIT)).
* **Disclaimers & Third-Party Notices:** Provided `"AS IS"` without warranty or liability; see [`NOTICE`](./NOTICE) and [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md).

# syntax=docker/dockerfile:1
# Flux Single-Node Community Edition (`fluxd`, BUSL-1.1)
#
# Quickstart (Temporal gRPC :7233 + Web Console :9090/ui/):
#   docker run --rm -p 7233:7233 -p 9090:9090 public.ecr.aws/q2q3q6n9/fluxd:latest
#
# Build locally from source:
#   docker build -t fluxd:local .

FROM --platform=$BUILDPLATFORM rust:1.88-bookworm AS builder
ARG TARGETARCH
ARG FLUX_CARGO_FEATURES=""

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        protobuf-compiler \
        binutils \
        gcc-x86-64-linux-gnu \
        libc6-dev-amd64-cross \
        gcc-aarch64-linux-gnu \
        libc6-dev-arm64-cross \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN set -eux; \
    case "${TARGETARCH}" in \
        amd64) \
            RUST_TARGET="x86_64-unknown-linux-gnu"; \
            STRIP_BIN="x86_64-linux-gnu-strip"; \
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="x86_64-linux-gnu-gcc"; \
            export CC_x86_64_unknown_linux_gnu="x86_64-linux-gnu-gcc"; \
            export AR_x86_64_unknown_linux_gnu="x86_64-linux-gnu-ar"; \
            ;; \
        arm64) \
            RUST_TARGET="aarch64-unknown-linux-gnu"; \
            STRIP_BIN="aarch64-linux-gnu-strip"; \
            export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER="aarch64-linux-gnu-gcc"; \
            export CC_aarch64_unknown_linux_gnu="aarch64-linux-gnu-gcc"; \
            export AR_aarch64_unknown_linux_gnu="aarch64-linux-gnu-ar"; \
            ;; \
        *) echo "Unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    if [ -n "${FLUX_CARGO_FEATURES}" ]; then \
        cargo build --release --locked --target "${RUST_TARGET}" -p fluxd --features "${FLUX_CARGO_FEATURES}"; \
    else \
        cargo build --release --locked --target "${RUST_TARGET}" -p fluxd; \
    fi; \
    mkdir -p /out; \
    cp "/src/target/${RUST_TARGET}/release/fluxd" /out/fluxd; \
    "${STRIP_BIN}" --strip-all /out/fluxd

FROM debian:bookworm-slim AS runtime
LABEL org.opencontainers.image.title="Flux (fluxd)" \
      org.opencontainers.image.description="Single-binary Temporal-compatible durable execution server in Rust (BUSL-1.1)" \
      org.opencontainers.image.url="https://tryflux.dev" \
      org.opencontainers.image.source="https://github.com/flux-systems-dev/flux" \
      org.opencontainers.image.documentation="https://tryflux.dev/docs" \
      org.opencontainers.image.licenses="BUSL-1.1" \
      org.opencontainers.image.vendor="Flux Systems"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -r flux && useradd -r -g flux -d /var/lib/flux -s /sbin/nologin flux \
    && mkdir -p /var/lib/flux && chown -R flux:flux /var/lib/flux

COPY --from=builder /out/fluxd /usr/local/bin/fluxd
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /usr/share/licenses/fluxd/
COPY crates/flux-proto/proto/LICENSE-temporal-api /usr/share/licenses/fluxd/LICENSE-temporal-api

USER flux
ENV FLUX_CONTAINER_DEV=1
VOLUME ["/var/lib/flux"]

# 7233: Drop-in Temporal WorkflowService & OperatorService gRPC
# 9090: Web Console (/ui/), /healthz, /readyz, /status.json, and Prometheus /metrics
EXPOSE 7233 9090

HEALTHCHECK --interval=10s --timeout=2s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:9090/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/fluxd"]
CMD ["dev", "--listen", "0.0.0.0:7233", "--metrics-listen", "0.0.0.0:9090", "--data-dir", "/var/lib/flux"]

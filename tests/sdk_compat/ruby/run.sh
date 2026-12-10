#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTAINER_NAME="${FLUXD_CONTAINER_NAME:-fluxd-compat-ruby}"
FLUXD_IMAGE="${FLUXD_IMAGE:-public.ecr.aws/q2q3q6n9/fluxd:latest}"
RUBY_IMAGE="${RUBY_IMAGE:-ruby:3.3-bookworm}"
BUNDLE_VOLUME="${BUNDLE_VOLUME:-flux-ruby-bundle-cache}"
GRPC_PORT="${FLUXD_HOST_GRPC_PORT:-17332}"
METRICS_PORT="${FLUXD_HOST_METRICS_PORT:-19332}"

STARTED_FLUXD=0

cleanup() {
  if [[ "${STARTED_FLUXD}" == "1" && "${KEEP_FLUXD:-0}" != "1" ]]; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if ! docker ps --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  echo "[run.sh] Starting ${CONTAINER_NAME} (${FLUXD_IMAGE})..."
  docker run -d \
    --name "${CONTAINER_NAME}" \
    -e FLUX_TELEMETRY=0 \
    -e DO_NOT_TRACK=1 \
    -p "127.0.0.1:${GRPC_PORT}:7233" \
    -p "127.0.0.1:${METRICS_PORT}:9090" \
    "${FLUXD_IMAGE}" >/dev/null
  STARTED_FLUXD=1

  for _ in $(seq 1 40); do
    if curl -fsS "http://127.0.0.1:${METRICS_PORT}/healthz" >/dev/null 2>&1; then
      break
    fi
    sleep 0.25
  done
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/healthz" >/dev/null
fi

docker volume create "${BUNDLE_VOLUME}" >/dev/null

echo "[run.sh] Executing Temporal Ruby SDK compatibility suite in ${RUBY_IMAGE}..."
docker run --rm \
  --network "container:${CONTAINER_NAME}" \
  -v "${SCRIPT_DIR}:/workspace" \
  -v "${BUNDLE_VOLUME}:/usr/local/bundle" \
  -w /workspace \
  -e FLUX_TARGET_HOST="${FLUX_TARGET_HOST:-127.0.0.1:7233}" \
  -e FLUX_NAMESPACE="${FLUX_NAMESPACE:-default}" \
  "${RUBY_IMAGE}" \
  bash -lc 'bundle check >/dev/null 2>&1 || bundle install --quiet; exec bundle exec ruby compat_suite.rb "$@"' -- "$@"

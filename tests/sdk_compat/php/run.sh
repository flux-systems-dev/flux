#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FLUXD_CONTAINER="${FLUXD_CONTAINER:-fluxd-compat-php}"
FLUXD_IMAGE="${FLUXD_IMAGE:-public.ecr.aws/q2q3q6n9/fluxd:latest}"
PHP_TEST_IMAGE="${PHP_TEST_IMAGE:-flux-php-temporal-test}"
GRPC_PORT="${GRPC_PORT:-17333}"
METRICS_PORT="${METRICS_PORT:-19333}"
KEEP_FLUXD="${KEEP_FLUXD:-0}"

STARTED_CONTAINER=0

cleanup() {
    local code=$?
    if [[ "${code}" -ne 0 ]] && docker ps -a --format '{{.Names}}' | grep -qx "${FLUXD_CONTAINER}"; then
        echo "=== fluxd (${FLUXD_CONTAINER}) recent server logs ===" >&2
        docker logs --tail 80 "${FLUXD_CONTAINER}" >&2 || true
    fi
    if [[ "${STARTED_CONTAINER}" -eq 1 && "${KEEP_FLUXD}" != "1" ]]; then
        docker rm -f "${FLUXD_CONTAINER}" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

echo "[1/3] Building cached ${PHP_TEST_IMAGE} image..."
docker build -t "${PHP_TEST_IMAGE}" "${SCRIPT_DIR}"

if ! docker ps --format '{{.Names}}' | grep -qx "${FLUXD_CONTAINER}"; then
    docker rm -f "${FLUXD_CONTAINER}" >/dev/null 2>&1 || true
    echo "[2/3] Starting ${FLUXD_CONTAINER} (${FLUXD_IMAGE}) on 127.0.0.1:${GRPC_PORT}:7233 & 127.0.0.1:${METRICS_PORT}:9090..."
    docker run -d \
        --name "${FLUXD_CONTAINER}" \
        -e FLUX_TELEMETRY=0 \
        -e DO_NOT_TRACK=1 \
        -p "127.0.0.1:${GRPC_PORT}:7233" \
        -p "127.0.0.1:${METRICS_PORT}:9090" \
        "${FLUXD_IMAGE}" >/dev/null
    STARTED_CONTAINER=1

    echo "Waiting for ${FLUXD_CONTAINER} readiness..."
    for _ in $(seq 1 60); do
        if curl -fsS "http://127.0.0.1:${METRICS_PORT}/metrics" >/dev/null 2>&1; then
            break
        fi
        sleep 0.25
    done
else
    echo "[2/3] Reusing running ${FLUXD_CONTAINER} container..."
fi

echo "[3/3] Running Official Temporal PHP SDK + Spiral RoadRunner 12-test suite..."
docker run --rm \
    --network "container:${FLUXD_CONTAINER}" \
    -e TEMPORAL_ADDRESS="127.0.0.1:7233" \
    -e TEMPORAL_NAMESPACE="${TEMPORAL_NAMESPACE:-default}" \
    -e TEST_FILTER="${TEST_FILTER:-}" \
    "${PHP_TEST_IMAGE}" \
    php /app/compat_suite.php "$@"

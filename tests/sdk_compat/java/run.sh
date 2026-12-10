#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTAINER_NAME="${FLUXD_CONTAINER_NAME:-fluxd-compat-java}"
FLUXD_IMAGE="${FLUXD_IMAGE:-public.ecr.aws/q2q3q6n9/fluxd:latest}"
MAVEN_IMAGE="${MAVEN_IMAGE:-maven:3.9-eclipse-temurin-21}"
MAVEN_CACHE_VOLUME="${MAVEN_CACHE_VOLUME:-flux-maven-cache}"
HOST_GRPC_PORT="${FLUXD_HOST_GRPC_PORT:-17331}"
HOST_METRICS_PORT="${FLUXD_HOST_METRICS_PORT:-19331}"
KEEP_FLUXD="${KEEP_FLUXD:-0}"

STARTED_CONTAINER=0

cleanup() {
    local exit_code=$?
    if [[ "${STARTED_CONTAINER}" == "1" && "${KEEP_FLUXD}" != "1" ]]; then
        if [[ "${exit_code}" != "0" ]]; then
            echo "=== fluxd server logs (${CONTAINER_NAME}) ===" >&2
            docker logs --tail 200 "${CONTAINER_NAME}" >&2 || true
        fi
        docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
    fi
    exit "${exit_code}"
}
trap cleanup EXIT

docker volume create "${MAVEN_CACHE_VOLUME}" >/dev/null

if ! docker ps --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
    echo "Starting ${CONTAINER_NAME} (${FLUXD_IMAGE}) on 127.0.0.1:${HOST_GRPC_PORT}->7233, 127.0.0.1:${HOST_METRICS_PORT}->9090..."
    docker run -d \
        --name "${CONTAINER_NAME}" \
        -e FLUX_TELEMETRY=0 \
        -e DO_NOT_TRACK=1 \
        -p "127.0.0.1:${HOST_GRPC_PORT}:7233" \
        -p "127.0.0.1:${HOST_METRICS_PORT}:9090" \
        "${FLUXD_IMAGE}" >/dev/null
    STARTED_CONTAINER=1
fi

echo "Waiting for ${CONTAINER_NAME} readiness on 127.0.0.1:${HOST_METRICS_PORT}/readyz..."
READY=0
for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${HOST_METRICS_PORT}/readyz" >/dev/null 2>&1 || \
       curl -fsS "http://127.0.0.1:${HOST_METRICS_PORT}/metrics" >/dev/null 2>&1; then
        READY=1
        break
    fi
    sleep 0.25
done

if [[ "${READY}" != "1" ]]; then
    echo "ERROR: ${CONTAINER_NAME} did not become ready within 15s" >&2
    docker logs "${CONTAINER_NAME}" >&2 || true
    exit 1
fi

echo "Running Official Temporal Java SDK E2E Compatibility Suite..."
docker run --rm \
    --network "container:${CONTAINER_NAME}" \
    -v "${MAVEN_CACHE_VOLUME}:/root/.m2" \
    -v "${SCRIPT_DIR}:/workspace" \
    -w /workspace \
    -e TEMPORAL_ADDRESS="127.0.0.1:7233" \
    -e TEMPORAL_NAMESPACE="${TEMPORAL_NAMESPACE:-default}" \
    "${MAVEN_IMAGE}" \
    mvn -B test "$@"

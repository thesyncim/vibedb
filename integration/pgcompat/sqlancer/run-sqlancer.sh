#!/usr/bin/env bash
# Zero-patch upstream SQLancer runner against vibedb-pgtest-server.
#
# Usage:
#   ./run-sqlancer.sh [--oracle NoREC|PQS|TLP] [--seconds 60] [--queries 1000]
#
# Environment variables:
#   SQLANCER_IMAGE   Docker image tag (default: vibedb-sqlancer:upstream)
#   SQLANCER_BUILD   Set to 1 to force docker build before running
#   VIBEDB_PORT      Loopback port for vibedb-pgtest-server (default: 15439)
#   LOG_DIR          Output directory for server/sqlancer logs (default: /tmp/vibedb-sqlancer-logs)
set -euo pipefail

ORACLE="NoREC"
TIMEOUT_SECONDS="60"
NUM_QUERIES="1000"
SQLANCER_IMAGE="${SQLANCER_IMAGE:-vibedb-sqlancer:upstream}"
SQLANCER_BUILD="${SQLANCER_BUILD:-0}"
VIBEDB_PORT="${VIBEDB_PORT:-15439}"
LOG_DIR="${LOG_DIR:-/tmp/vibedb-sqlancer-logs}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --oracle) ORACLE="$2"; shift 2 ;;
    --seconds) TIMEOUT_SECONDS="$2"; shift 2 ;;
    --queries) NUM_QUERIES="$2"; shift 2 ;;
    --image) SQLANCER_IMAGE="$2"; shift 2 ;;
    --build) SQLANCER_BUILD=1; shift ;;
    -h|--help)
      sed -n '2,12p' "$0"
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PGCOMPAT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
mkdir -p "${LOG_DIR}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/vibedb-sqlancer.XXXXXX")"
SERVER_PID=""
cleanup() {
  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker is required to run unmodified upstream SQLancer (Java is not installed)" >&2
  exit 1
fi

if [[ "${SQLANCER_BUILD}" == "1" ]] || ! docker image inspect "${SQLANCER_IMAGE}" >/dev/null 2>&1; then
  echo "building zero-patch upstream SQLancer image: ${SQLANCER_IMAGE}"
  docker build -t "${SQLANCER_IMAGE}" "${SCRIPT_DIR}"
fi

echo "building vibedb-pgtest-server..."
SERVER_BIN="${WORK_DIR}/vibedb-pgtest-server"
go -C "${PGCOMPAT_DIR}" build -o "${SERVER_BIN}" ./cmd/vibedb-pgtest-server

READY_FILE="${WORK_DIR}/ready.addr"
CATALOG_PATH="${WORK_DIR}/sqlancer.vdb"
SERVER_LOG="${LOG_DIR}/vibedb-pgtest-server.log"

echo "starting vibedb-pgtest-server on 127.0.0.1:${VIBEDB_PORT}..."
"${SERVER_BIN}" \
  -listen "127.0.0.1:${VIBEDB_PORT}" \
  -catalog "${CATALOG_PATH}" \
  -ready-file "${READY_FILE}" \
  >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 100); do
  if [[ -s "${READY_FILE}" ]]; then
    break
  fi
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    echo "error: vibedb-pgtest-server exited early:" >&2
    cat "${SERVER_LOG}" >&2
    exit 1
  fi
  sleep 0.1
done

ADDR="$(cat "${READY_FILE}")"
HOST="${ADDR%:*}"
PORT="${ADDR##*:}"
echo "vibedb-pgtest-server ready at ${ADDR}"

# Note: on Linux use --network host so container reaches 127.0.0.1; on macOS/Windows
# Docker Desktop routes host.docker.internal to the host (note vibedb-pgtest-server
# intentionally binds loopback only, so Linux --network host is recommended for live runs).
DOCKER_NET_ARGS=(--network host)
JDBC_HOST="${HOST}"
if [[ "$(uname -s)" == "Darwin" ]]; then
  echo "warning: vibedb-pgtest-server enforces loopback-only bind; on macOS Docker Desktop, run inside a Linux VM/container or attach a loopback forwarder" >&2
  DOCKER_NET_ARGS=()
  JDBC_HOST="host.docker.internal"
fi

SQLANCER_LOG="${LOG_DIR}/sqlancer-${ORACLE}.log"
echo "running unmodified upstream SQLancer (oracle=${ORACLE}, seconds=${TIMEOUT_SECONDS}, queries=${NUM_QUERIES})..."
set +e
docker run --rm "${DOCKER_NET_ARGS[@]}" "${SQLANCER_IMAGE}" \
  --num-threads 1 \
  --timeout-seconds "${TIMEOUT_SECONDS}" \
  --num-queries "${NUM_QUERIES}" \
  --username postgres \
  --password "" \
  postgres \
  --connection-url "jdbc:postgresql://${JDBC_HOST}:${PORT}/test" \
  --oracle "${ORACLE}" \
  2>&1 | tee "${SQLANCER_LOG}"
EXIT_CODE="${PIPESTATUS[0]}"
set -e

echo "SQLancer finished with exit code ${EXIT_CODE} (logs: ${LOG_DIR})"
exit "${EXIT_CODE}"

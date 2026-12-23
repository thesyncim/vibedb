#!/usr/bin/env bash
set -euo pipefail

# Reproducible Linux amd64 SIMD (AVX2/AVX-512) + io_uring + NVMe benchmark runner.
# Runs VibeDB storage, WAL group-commit, columnar scan, and query benchmarks using
# the standard Go build cache (`go env GOCACHE`), saving raw logs and host info.

OUT_DIR="./bench-results-$(date -u +%Y%m%dT%H%M%SZ)"
BENCHTIME="1s"
COUNT="1"
DATA_DIR=""
SKIP_EXTERNAL="0"

usage() {
  cat <<'EOF'
Usage: bench/linux_nvme_simd_run.sh [options]

Options:
  --out-dir DIR       Output directory for logs and summary (default: ./bench-results-<ts>)
  --benchtime DUR     Go -benchtime value (default: 1s)
  --count N           Go -count value (default: 1)
  --data-dir DIR      Optional NVMe scratch directory for TMPDIR
  --skip-external     Skip optional DuckDB / ClickHouse CLI comparisons
  -h, --help          Show this help text
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --benchtime) BENCHTIME="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    --data-dir) DATA_DIR="$2"; shift 2 ;;
    --skip-external) SKIP_EXTERNAL="1"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

mkdir -p "$OUT_DIR"
if [[ -n "$DATA_DIR" ]]; then
  mkdir -p "$DATA_DIR"
  export TMPDIR="$DATA_DIR"
fi

export GOEXPERIMENT=simd
SUMMARY="$OUT_DIR/summary.txt"

{
  echo "=== Host Environment ==="
  date -u
  uname -a
  go version
  echo "GOEXPERIMENT=${GOEXPERIMENT}"
  echo "GOCACHE=$(go env GOCACHE)"
  if [[ -r /proc/cpuinfo ]]; then
    grep -m1 'model name' /proc/cpuinfo || true
    grep -m1 'flags' /proc/cpuinfo | tr ' ' '\n' | grep -E '^(avx2|avx512f|avx512bw|avx512dq|avx512vl|pclmulqdq|sse4_2)$' | sort -u | tr '\n' ' '; echo
  fi
  if command -v lsblk >/dev/null 2>&1; then
    lsblk -d -o NAME,MODEL,SIZE,ROTA,TRAN || true
  fi
  df -hT "${TMPDIR:-/tmp}" || true
} | tee "$SUMMARY"

run_bench() {
  local name="$1"
  local pkg="$2"
  local pattern="$3"
  local log="$OUT_DIR/${name}.log"
  echo "=== Running ${name} (${pkg} -bench=${pattern}) ===" | tee -a "$SUMMARY"
  go test -run '^$' -bench "$pattern" -benchmem -benchtime="$BENCHTIME" -count="$COUNT" "$pkg" | tee "$log"
  grep -E '^(Benchmark|ok )' "$log" >> "$SUMMARY" || true
}

echo "=== Go Vet (GOEXPERIMENT=simd) ===" | tee -a "$SUMMARY"
go vet ./internal/storeio/... ./store/durable/... ./query/... ./pgwire/...

run_bench "storeio_vcc" "./internal/storeio" "^(BenchmarkVCC1|BenchmarkVCC2)$"
run_bench "storeio_lazy_delete" "./internal/storeio" "^BenchmarkLazyDelete1M6Indexes$"
run_bench "durable_delta_wal" "./store/durable" "^BenchmarkDeltaWAL"
run_bench "durable_group_commit" "./store/durable" "^BenchmarkGroupCommit"
run_bench "query_bsi_vcc1" "./query" "^BenchmarkFileBSI"
run_bench "query_cbo_vcc2" "./query" "^BenchmarkVCC2CBOBridgeAndSelectivity$"

if [[ "$SKIP_EXTERNAL" == "0" ]]; then
  if command -v duckdb >/dev/null 2>&1; then
    echo "=== DuckDB detected: $(duckdb --version) ===" | tee -a "$SUMMARY"
  else
    echo "=== DuckDB not installed; skipping external DuckDB comparison ===" | tee -a "$SUMMARY"
  fi
  if command -v clickhouse-local >/dev/null 2>&1; then
    echo "=== ClickHouse detected: $(clickhouse-local --version) ===" | tee -a "$SUMMARY"
  else
    echo "=== clickhouse-local not installed; skipping external ClickHouse comparison ===" | tee -a "$SUMMARY"
  fi
fi

echo "=== Done. Results saved to $OUT_DIR ===" | tee -a "$SUMMARY"

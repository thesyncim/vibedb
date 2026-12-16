#!/usr/bin/env bash
# Four loopback TCP shards and the coordinator share a single cgroup.
# Allow 32,784 bytes per node for both edge directions and the row index,
# plus 32.125 bytes per node for the coordinator and extra disk headroom.
set -euo pipefail

cd "$(dirname "$0")/../.."
nodes=${VIBEDB_DISK_GRAPH_NODES:-32768}
memory=${GRAPH_MEMORY:-128m}
image=${GRAPH_BENCH_IMAGE:-busybox:1.37}
work=$(mktemp -d)
trap 'rm -f "$work/graph.test"; rmdir "$work"' EXIT

case "$(docker info --format '{{.Architecture}}')" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo "Use a 64-bit ARM or x86 Linux Docker engine." >&2; exit 1 ;;
esac
build=(go test)
if [[ -x "$HOME/.codex/bin/project-env" ]]; then
    build=("$HOME/.codex/bin/project-env" go test)
fi
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 GOEXPERIMENT=simd \
    "${build[@]}" -c ./graph -o "$work/graph.test"

docker run --rm --network none --memory "$memory" --memory-swap "$memory" \
    --env GOMAXPROCS=4 --env VIBEDB_DISK_GRAPH_NODES="$nodes" \
    --mount "type=bind,src=$work/graph.test,dst=/bench,readonly" \
    --entrypoint /bench "$image" -test.run '^$' -test.bench '^BenchmarkDiskGraph$' \
    -test.benchtime=1x -test.benchmem -test.v -test.timeout=30m

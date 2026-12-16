#!/usr/bin/env bash
# Four shard processes and one coordinator on an isolated Docker network.
set -euo pipefail
cd "$(dirname "$0")/../.."
nodes=${VIBEDB_CLUSTER_NODES:-65536}
memory=${GRAPH_MEMORY:-128m}
image=${GRAPH_BENCH_IMAGE:-busybox:1.37}
mode=${GRAPH_PAGE_MODE:-scan}
if [[ "$mode" != scan && "$mode" != bulk ]]; then
    echo "Expected GRAPH_PAGE_MODE=scan or bulk." >&2
    exit 1
fi
if ! [[ "$nodes" =~ ^[1-9][0-9]{0,9}$ ]] || (( nodes < 4096 || nodes > 2147483647 || nodes % 2048 )); then
    echo "Expected a multiple of 2048 in [4096, 2147483647]." >&2
    exit 1
fi
case "$(docker info --format '{{.Architecture}}')" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo "Use a 64-bit ARM or x86 Linux Docker engine." >&2; exit 1 ;;
esac
work=$(mktemp -d)
network=""
containers=()
cleanup() {
    for id in "${containers[@]:-}"; do
        if [[ -n "$id" ]]; then docker rm -f "$id" >/dev/null || true; fi
    done
    if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null || true; fi
    rm -f "$work/graph.test"
    rmdir "$work"
}
trap cleanup EXIT
build=(go test)
if [[ -x "$HOME/.codex/bin/project-env" ]]; then
    build=("$HOME/.codex/bin/project-env" go test)
fi
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 GOEXPERIMENT=simd \
    "${build[@]}" -c ./graph -o "$work/graph.test"
network=$(docker network create --internal "vibedb-graph-${work##*/}")
args=(--network "$network" --memory "$memory" --memory-swap "$memory"
      --env GOMAXPROCS=2 --env VIBEDB_CLUSTER_NODES="$nodes"
      --mount "type=bind,src=$work/graph.test,dst=/bench,readonly" --entrypoint /bench)
for i in 0 1 2 3; do
    id=$(docker run -d "${args[@]}" --network-alias "shard$i" --env VIBEDB_CLUSTER_SHARD="$i" \
        "$image" -test.run '^TestGraphShardNode$' -test.v -test.timeout=90m)
    containers+=("$id")
    until docker logs "$id" 2>&1 | grep -q 'ready shard='; do
        if [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then
            docker inspect -f '{{.State.ExitCode}} oom={{.State.OOMKilled}}' "$id"
            docker logs "$id"
            exit 1
        fi
        sleep 2
    done
done
docker run --rm "${args[@]}" --env VIBEDB_CLUSTER_CLIENT=1 --env GRAPH_PAGE_MODE="$mode" "$image" \
    -test.run '^$' -test.bench '^BenchmarkGraphCluster$' -test.benchtime=1x -test.benchmem -test.v -test.timeout=60m
for id in "${containers[@]}"; do
    status=$(docker wait "$id")
    docker logs "$id"
    if [[ "$status" != 0 ]]; then exit 1; fi
done

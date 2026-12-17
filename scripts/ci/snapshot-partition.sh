#!/usr/bin/env bash
# Pass a static Linux snapshot.test built for the Docker host's architecture.
set -euo pipefail
binary=${1:?snapshot.test path required}
test -x "$binary"
mode=${2:-snapshot}
progress=/tmp/repo/CURRENT
if [[ $mode == wal ]]; then progress=/tmp/progress; fi
work=$(mktemp -d)
network="vdb-snap-$$-${RANDOM}"
image=debian:bookworm-slim
cleanup() {
  result=$?
  for node in one two publisher ledger; do
    if [[ $result != 0 ]]; then docker logs --tail 15 "$network-$node" || true; fi
    docker rm -f "$network-$node" >/dev/null 2>&1 || true
  done
  docker network rm "$network" >/dev/null || true
  rm -f "$work/test.key" "$work/test.crt"
  rmdir "$work"
}
docker network create --internal "$network" >/dev/null
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=publisher \
  -addext subjectAltName=DNS:publisher -out "$work/test.crt" -keyout "$work/test.key" 2>/dev/null
start() {
  local name=$1 role=$2
  shift 2
  docker run -d --user "$(id -u):$(id -g)" --name "$network-$name" --network "$network" --network-alias "$name" \
    --cap-drop=ALL --security-opt=no-new-privileges -v "$binary:/snapshot.test:ro" \
    -v "$work/test.crt:/test.crt:ro" -e SSL_CERT_FILE=/test.crt \
    -e VIBEDB_WAL_TEST="$mode" -e VIBEDB_SNAPSHOT_TEST_NODE="$role" "$@" "$image" \
    /snapshot.test -test.run '^TestSnapshotNetworkNode$' -test.v -test.timeout=3m >/dev/null
}
current() { docker exec "$network-$1" cat "$progress" 2>/dev/null || true; }
wait_for() {
  local node=$1 expected=$2
  for ((i=0;i<100;i++)); do
    if [[ $(current "$node") == "$expected" ]]; then return 0; fi
    sleep .2
  done
  echo "Timed out waiting for $node" >&2
  return 1
}
advance() {
  local prev=$1 id
  if [[ -n $prev ]]; then docker exec "$network-publisher" touch /tmp/advance; fi
  for ((i=0;i<100;i++)); do
    id=$(current publisher)
    if [[ $id =~ ^[0-9a-f]{64}(\.[0-9a-f]+\.[0-9a-f]{64})?$ && $id != "$prev" ]]; then echo "$id";return 0;fi
    sleep .2
  done
  return 1
}
start ledger ledger
start publisher publisher -v "$work/test.key:/test.key:ro"
first=$(advance "")
echo "first published version $first"
start one mirror
wait_for one "$first"
start two mirror
wait_for two "$first"
docker network disconnect "$network" "$network-one"
second=$(advance "$first")
wait_for two "$second"
echo "second worker published $second during partition"
test "$(current one)" = "$first"
docker network connect "$network" "$network-one"
wait_for one "$second"
docker kill "$network-two" >/dev/null
third=$(advance "$second")
wait_for one "$third"
echo "first worker published $third after second exited"
if [[ $mode == wal ]]; then
  [[ $third == "$first".* && $second == "$first".* ]]
  docker exec "$network-one" touch /tmp/claim
  docker exec "$network-publisher" touch /tmp/release
  for ((i=0;i<100;i++)); do
    if docker exec "$network-publisher" test -f /tmp/released; then break; fi
    sleep .2
  done
  docker exec "$network-publisher" test -f /tmp/released
  docker kill "$network-publisher" >/dev/null
  for ((i=0;i<100;i++)); do
    if docker exec "$network-one" test -f /tmp/active/data.vdb; then break; fi
    sleep .2
  done
fi
docker exec -e VIBEDB_SNAPSHOT_TEST_NODE=verify "$network-one" /snapshot.test -test.run '^TestSnapshotNetworkNode$' -test.v

#!/usr/bin/env bash
# Three Linux network namespaces, three private disks. Only launcher
# stdin/stdout pass through the FIFOs. No container gets the Docker socket.
set -euo pipefail
test_binary=${1:?path to Linux cmd/vibedb.test}
cli=${2:?path to Linux vibedb}
shard=${3:?path to Linux vibedb-shard}
for binary in "$test_binary" "$cli" "$shard"; do test -x "$binary"; done
fault=${4:-active}
delayed=0
if [[ $fault == delayed-checkpoint ]]; then fault=checkpoint; delayed=1; fi
if [[ $fault == delayed ]]; then fault=released; delayed=1; fi
partition=0
if [[ $fault == partition ]]; then fault=checkpoint; partition=1; fi
stalled=0
if [[ $fault == stalled ]]; then fault=checkpoint; stalled=1; fi
restart=0
if [[ $fault == restart ]]; then fault=checkpoint; restart=1; fi
if [[ $fault == restart-partition ]]; then fault=checkpoint; restart=1; partition=1; fi
net="vdb-promote-$$-$RANDOM"
tmp=$(mktemp -d)
image=debian:bookworm-slim
cleanup() {
  rc=$?
  for i in 1 2 3 control; do
    if (( rc )); then docker logs --tail 30 "$net-$i" || true; fi
    docker rm -f "$net-$i" >/dev/null 2>&1 || true
  done
  for i in 2 3; do docker volume rm "$net-$i" >/dev/null 2>&1 || true; done
  docker network rm "$net" >/dev/null || true
  rm -rf -- "$tmp"
}
docker network create --internal "$net" >/dev/null
trap cleanup EXIT
cat >"$tmp/launch" <<'LAUNCH'
#!/bin/bash
set -eu
case "$1" in 2|3) ;; *) exit 2 ;; esac
cd "/pipe$1"
printf '%s\n' "$2" >root
exec 3<&0
cat <&3 >request &
sender=$!
echo "$sender" >sender
trap 'kill "$sender" 2>/dev/null || true' EXIT
if test -f drop-ack; then
  exec 4<response
  # Forward S, I and P. Capture the activation acknowledgement locally
  # without allowing the supervisor to observe it or reach its serving gate.
  dd bs=1 count=3 status=none <&4
  test "$(dd bs=1 count=1 status=none <&4)" = A
  touch acknowledged
  cat <&4
else
  cat <response
fi
read -r status <status
exit "$status"
LAUNCH
chmod 755 "$tmp/launch"
common=(-e VIBEDB_DELAY_RELEASE="$delayed" -e VIBEDB_TEST_VOTER_FAULT="$fault" -e VIBEDB_STALLED="$stalled" --network "$net" --cap-drop=ALL --security-opt=no-new-privileges -v "$shard:/shard:ro")
if [[ $fault == claimed || $fault == released || $fault == checkpoint ]]; then
  if [[ $fault == checkpoint ]]; then common+=(-e VIBEDB_TEST_PRECLAIM=1 -e VIBEDB_TEST_CHECKPOINT=1); fi
  if [[ $fault == released ]]; then common+=(-e VIBEDB_TEST_PRECLAIM=1); fi
  mkdir "$tmp/tls"
  cat >"$tmp/tls/openssl.cnf" <<'CONF'
[req]
distinguished_name=subject
prompt=no
x509_extensions=ext
[subject]
CN=control
[ext]
subjectAltName=DNS:control
basicConstraints=CA:TRUE
extendedKeyUsage=serverAuth,clientAuth
CONF
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$tmp/tls/openssl.cnf" -keyout "$tmp/tls/key" -out "$tmp/tls/cert" 2>/dev/null
  # With all capabilities dropped, container root cannot read the
  # runner's 0600 key. Grant only the runner group read access inside
  # the private temporary directory and keep the bind mount read-only.
  gid=$(id -g)
  chgrp "$gid" "$tmp/tls" "$tmp/tls/cert" "$tmp/tls/key"
  chmod 750 "$tmp/tls"
  chmod 640 "$tmp/tls/cert" "$tmp/tls/key"
  common+=(--group-add "$gid" -v "$tmp/tls:/tls:ro" -e SSL_CERT_FILE=/tls/cert -e VIBEDB_LEDGER_CERT=/tls/cert -e VIBEDB_LEDGER_KEY=/tls/key -e VIBEDB_TEST_LEDGER=control:8443)
  docker run -d --name "$net-control" --network-alias control "${common[@]}" -v "$test_binary:/test:ro" -e VIBEDB_TEST_CONTROL=1 "$image" /test -test.run '^TestPromotionControlServer$' -test.timeout=5m >/dev/null
  for ((attempt=0;attempt<50;attempt++)); do
    if docker exec "$net-control" test -f /tmp/listening; then break; fi
    sleep .1
  done
  docker exec "$net-control" test -f /tmp/listening
fi
for i in 2 3; do
  docker volume create "$net-$i" >/dev/null
  docker run -d --name "$net-$i" "${common[@]}" -v "$net-$i:/pipe" -v "$cli:/vibedb:ro" -v "$test_binary:/test:ro" "$image" bash -c '
    set -eu
    cd /pipe
    mkfifo root request response status
    read -r root <root
    printf "%s\n" "$root" >retained
    rc=0
    args=()
    if [[ -n ${VIBEDB_TEST_LEDGER:-} ]]; then args=(--ledger "$VIBEDB_TEST_LEDGER" --handoff voters); fi
    if [[ ${VIBEDB_TEST_PRECLAIM:-} == 1 ]]; then args+=(--standby); fi
    # Hold a writer independently of the launcher. Removing the candidate
    # now delivers neither data nor EOF to the blocked standby.
    if [[ $VIBEDB_STALLED == 1 ]]; then exec 7<>request; fi
    /vibedb cluster promote --receive-voter "$1" --serve --root "$root" --shard-binary /shard "${args[@]}" <request >response || rc=$?
    if [[ -f restart ]]; then
      touch stopped
      until [[ -f recover ]]; do sleep .05; done
      exec /vibedb cluster promote --resume-voter "$1" --serve --root "$root" --shard-binary /shard "${args[@]}" </dev/null
    fi
    echo "$rc" >status
    exit "$rc"
  ' -- "$i" >/dev/null
done
docker run -d --name "$net-1" "${common[@]}" -v "$net-2:/pipe2" -v "$net-3:/pipe3" \
  -v "$tmp/launch:/launch:ro" -v "$test_binary:/test:ro" "$image" sleep 600 >/dev/null
address() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$net-$1"; }
for i in 2 3; do
  for ((attempt=0;attempt<50;attempt++)); do
    if docker exec "$net-$i" test -p /pipe/status; then break; fi
    sleep .1
  done
  docker exec "$net-$i" test -p /pipe/status
  if [[ $fault == lost-ack ]]; then docker exec "$net-$i" touch /pipe/drop-ack; fi
done
docker exec -e VIBEDB_PHYSICAL_TEST_SHARD_BINARY=/shard -e VIBEDB_PROMOTION_LAUNCHER=/launch \
  -e "VIBEDB_PROMOTION_VOTERS=$(address 1):21000,$(address 2):22000,$(address 3):23000" \
  "$net-1" /test -test.run '^TestPromotionRemoteVoters$' -test.v -test.timeout=4m >"$tmp/results" 2>&1 &
runner=$!
lost=0
if (( delayed )); then
  # The test embeds the publisher and coordinator in one process. Stop
  # delivery to both voters while the source still owns its writer lease.
  for ((attempt=0;attempt<240;attempt++)); do
    if docker exec "$net-1" test -f /tmp/await-release; then break; fi
    if ! kill -0 "$runner" 2>/dev/null; then cat "$tmp/results"; exit 1; fi
    sleep .5
  done
  docker exec "$net-1" test -f /tmp/await-release
  for i in 2 3; do
    docker exec "$net-1" bash -ec 'kill -KILL "$(cat /pipe"$1"/sender)"' -- "$i"
  done
  for i in 2 3; do
    docker exec -e VIBEDB_VERIFY_NODE="$i" "$net-$i" /test -test.run '^TestRemoteVoterFenced$' -test.v -test.timeout=10s | tee "$tmp/blocked-$i"
    grep -q '^--- PASS: TestRemoteVoterFenced ' "$tmp/blocked-$i"
  done
  for i in 2 3; do
    docker exec -e VIBEDB_VERIFY_NODE="$i" "$net-$i" /test -test.run '^TestRemoteVoterFirstRead$' -test.v -test.timeout=40s >"$tmp/read-$i" 2>&1 &
    sampler[$i]=$!
    for ((attempt=0;attempt<50;attempt++)); do
      if docker exec "$net-$i" test -f /tmp/sampling; then break; fi
      sleep .1
    done
    docker exec "$net-$i" test -f /tmp/sampling
  done
  docker exec "$net-1" touch /tmp/allow-release
fi
if [[ $fault == claimed || $fault == released || $fault == checkpoint ]]; then
  lost=1
  for ((attempt=0;attempt<240;attempt++)); do
    if docker exec "$net-1" test -f "/tmp/$fault"; then break; fi
    if ! kill -0 "$runner" 2>/dev/null; then cat "$tmp/results"; exit 1; fi
    sleep .5
  done
  docker exec "$net-1" test -f "/tmp/$fault"
elif [[ $fault == lost-ack ]]; then
  lost=1
  for i in 2 3; do
    for ((attempt=0;attempt<240;attempt++)); do
      if docker exec "$net-$i" test -f /pipe/acknowledged; then break; fi
      if ! kill -0 "$runner" 2>/dev/null; then cat "$tmp/results"; exit 1; fi
      sleep .25
    done
    docker exec "$net-$i" test -f /pipe/acknowledged
  done
  docker exec "$net-1" test ! -f /tmp/voter-ready
else
  for ((i=0;i<240;i++)); do
    if docker exec "$net-1" test -f /tmp/voter-ready; then break; fi
    if ! kill -0 "$runner" 2>/dev/null; then cat "$tmp/results"; exit 1; fi
    sleep .5
  done
  docker exec "$net-1" test -f /tmp/voter-ready || { cat "$tmp/results"; exit 1; }
  for i in 2 3; do
    docker exec -e VIBEDB_VERIFY_NODE="$i" "$net-$i" /test -test.run '^TestCheckRemoteVoterSQL$' -test.v -test.timeout=30s | tee "$tmp/node-$i"
    grep -q '^--- PASS: TestCheckRemoteVoterSQL ' "$tmp/node-$i"
  done
fi
if (( restart )); then
  digest=$(docker exec "$net-1" cat /tmp/checkpoint)
  test "${#digest}" = 64
  for i in 2 3; do
    docker exec "$net-$i" bash -ec '
      file="$(cat /pipe/retained)/.promotion/receiver"
      for ((n=0;n<200;n++)); do
        for offset in 8 4104; do
          if [[ $(od -An -v -tx1 -j "$offset" -N32 "$file" | tr -d " \n") == "$1" ]]; then
            touch /pipe/restart
            for proc in /proc/[0-9]*/comm; do
              if read -r name <"$proc" && [[ $name == vibedb || $name == shard ]]; then
                pid=${proc#/proc/}
                kill -KILL "${pid%/comm}"
              fi
            done
            exit 0
          fi
        done
        sleep .05
      done
      exit 1
    ' -- "$digest"
    for ((attempt=0;attempt<50;attempt++)); do
      if docker exec "$net-$i" test -f /pipe/stopped; then break; fi
      sleep .1
    done
    docker exec "$net-$i" test -f /pipe/stopped
  done
fi
# Lose the candidate while it is serving. No graceful shutdown, shared
# workspace, publisher, or ledger survives on the other two hosts.
if (( partition )); then
  docker network disconnect "$net" "$net-control"
fi
docker kill "$net-1" >/dev/null
if wait "$runner"; then
  echo "candidate exited before the fault" >&2
  exit 1
fi
cat "$tmp/results"
docker rm "$net-1" >/dev/null
if (( delayed )); then
  start=$(awk '/release-start-ns/ {print $NF}' "$tmp/results")
  [[ $start =~ ^[0-9]+$ ]]
  for i in 2 3; do
    if ! wait "${sampler[$i]}"; then cat "$tmp/read-$i"; exit 1; fi
    end=$(awk '/first-read-ns/ {print $NF}' "$tmp/read-$i")
    [[ $end =~ ^[0-9]+$ && $end -gt $start ]]
    echo "voter $i release to first verified SQL read: $(((end-start)/1000)) us"
  done
fi
if (( restart )); then
  for i in 2 3; do docker exec "$net-$i" touch /pipe/recover; done
fi
if (( partition )); then
  # The first five refused dials span 1.5 seconds. Keep the same receiver
  # processes alive through a longer outage, then restore the ledger.
  probes=()
  for i in 2 3; do
    docker exec -e VIBEDB_VERIFY_NODE="$i" "$net-$i" /test -test.run '^TestRemoteVoterFenced$' -test.v -test.timeout=10s >"$tmp/fence-$i" 2>&1 &
    probes+=("$!")
  done
  failed=0
  for pid in "${probes[@]}"; do wait "$pid" || failed=1; done
  cat "$tmp/fence-2" "$tmp/fence-3"
  (( failed == 0 ))
  for i in 2 3; do grep -q '^--- PASS: TestRemoteVoterFenced ' "$tmp/fence-$i"; done
  for i in 2 3; do
    docker exec "$net-$i" bash -ec 'for proc in /proc/[0-9]*/comm; do
      if read -r name <"$proc" && [[ $name == vibedb ]]; then exit 0; fi
    done; exit 1'
  done
  docker network connect --alias control "$net" "$net-control"
fi
for i in 2 3; do
  docker exec -e VIBEDB_LOST_ACK="$lost" -e VIBEDB_VERIFY_SURVIVORS=1 -e VIBEDB_VERIFY_NODE="$i" "$net-$i" /test -test.run '^TestCheckRemoteVoterSQL$' -test.v -test.timeout=45s | tee "$tmp/survivor-$i"
  grep -q '^--- PASS: TestCheckRemoteVoterSQL ' "$tmp/survivor-$i"
done

#!/usr/bin/env bash
# Run only on a fresh isolated Ubuntu CI runner. The existing RF3 helper
# supplies the kernel, modules, BusyBox and the first three private taps.
set -euo pipefail
umask 077
binary=$(realpath "${1:?static Linux snapshot.test required}")
evidence=${2:?evidence directory required}
test -x "$binary"
mkdir -p "$evidence"
evidence=$(realpath "$evidence")
base=$(dirname "$(realpath "$0")")
work=$(mktemp -d)
vm=$work/rf3-vm.sh
declare -A pid input output boots
cleanup() {
  for id in "${!pid[@]}"; do
    kill "${pid[$id]}" 2>/dev/null || true
    wait "${pid[$id]}" 2>/dev/null || true
  done
  rm -rf -- "$work"
}
trap cleanup EXIT
install -m 0755 "$base/rf3-vm.sh" "$vm"
"$vm" setup
# No host IP, forwarding uplink, port mapping or guest default route.
sudo ip addr del 192.0.2.1/24 dev rf3br
sudo ip tuntap add dev rf3tap4 mode tap user "$(id -un)"
sudo ip link set rf3tap4 master rf3br up
"$vm" prepare
bash "$base/snapshot-certs.sh" "$work"
install -m 0755 "$base/snapshot-guest.sh" "$work/root/init"
install -m 0755 "$binary" "$work/root/test"
mkdir "$work/root/etc"
printf '127.0.0.1 localhost\n192.0.2.2 publisher\n192.0.2.5 ledger\n' >"$work/root/etc/hosts"
boot() {
  local id=$1 role=$2 dir="$work/guest-$1" rx tx
  mkdir "$dir"
  cp -a "$work/root" "$dir/root"
  cp -a "$work/$role" "$dir/root/auth"
  printf 'id=%s\nrole=%s\n' "$id" "$role" >"$dir/root/node"
  (cd "$dir/root" && find . -print0 | cpio --null -o -H newc --quiet) >"$dir/initrd"
  truncate -s 1G "$dir/disk"
  mkfs.ext4 -q -F "$dir/disk"
  mkfifo "$dir/in" "$dir/out"
  exec {tx}<>"$dir/in" {rx}<>"$dir/out"
  input[$id]=$tx
  output[$id]=$rx
  qemu-system-x86_64 -accel kvm -accel tcg -cpu max -smp 1 -m 896 -display none -no-reboot \
    -kernel "$work/kernel" -initrd "$dir/initrd" -append 'quiet panic=1 net.ifnames=0 console=ttyS1' \
    -serial stdio -serial "file:$evidence/guest-$id.log" -monitor none \
    -drive "file=$dir/disk,if=virtio,format=raw" -netdev "tap,id=n,ifname=rf3tap$id,script=no,downscript=no" \
    -device "virtio-net-pci,netdev=n,mac=52:54:00:ab:cd:0$id" <"$dir/in" >"$dir/out" &
  pid[$id]=$!
}
stop_guest() {
  kill -KILL "${pid[$1]}"
  wait "${pid[$1]}" 2>/dev/null || true
  unset "pid[$1]"
}
receive() {
  if ! IFS= read -r -t 120 -u "${output[$1]}" reply; then
    echo "No serial response from guest $1" >&2
    exit 1
  fi
  if [[ $reply == exited || $reply == failed || $reply == invalid ]]; then
    echo "Guest $1 reported $reply" >&2
    exit 1
  fi
}
# Exactly one byte per request, followed by a full response before sending
# the next command. Never retry a potentially accepted state transition.
declare -A commands=([progress]=p [release]=r [claim]=c [advance]=a
                     [released]=R [promoted]=P [probe]=b [verify]=v)
ask() {
  kill -0 "${pid[$1]}"
  printf '%s' "${commands[$2]}" >&"${input[$1]}"
  receive "$1"
}
expect() {
  ask "$1" "$2"
  if [[ $reply != "$3" ]]; then
    echo "Guest $1 $2 returned $reply, wanted $3" >&2
    exit 1
  fi
}
await_value() {
  local until=$((SECONDS+120))
  while (( SECONDS < until )); do
    ask "$1" "$2"
    if [[ $reply =~ $3 && $reply != "${4:-}" ]]; then return; fi
    sleep .25
  done
  echo "Timed out waiting for $1 $2, last response $reply" >&2
  exit 1
}
boot 1 publisher
boot 2 mirror
boot 3 mirror
boot 4 ledger
for id in 1 2 3 4; do
  receive "$id"
  [[ $reply =~ ^ready\ ([0-9a-f-]{36})$ ]]
  boots[${BASH_REMATCH[1]}]=1
  echo "guest $id $reply"
done
test "${#boots[@]}" -eq 4
await_value 1 progress '^[0-9a-f]{64}$'
first=$reply
for id in 2 3; do await_value "$id" progress "^$first$"; done
echo "both mirrors at $first"
expect 1 probe connected
expect 2 probe connected
"$vm" cut 2
expect 1 probe blocked
expect 2 probe blocked
expect 1 advance ok
position="^$first[.][0-9a-f]+[.][0-9a-f]{64}$"
await_value 1 progress "$position"
second=$reply
await_value 3 progress "^${second//./[.]}$"
expect 2 progress "$first"
expect 2 promoted pending
grep -F "retried interrupted frame on original seed" "$evidence/guest-1.log"
echo "healthy mirror reached $second while guest 2 stayed at base"
"$vm" heal
await_value 2 progress "^${second//./[.]}$"
echo "guest 2 caught up"
stop_guest 3
expect 1 advance ok
await_value 1 progress "$position" "$second"
third=$reply
await_value 2 progress "^${third//./[.]}$"
echo "surviving mirror reached $third"
expect 2 claim ok
expect 1 release ok
await_value 1 released '^ok$'
stop_guest 1
await_value 2 promoted '^ok$'
expect 2 verify ok
grep -q '^--- PASS: TestSnapshotNetworkNode' "$evidence/guest-2.log"
grep -F "verified rotated journals and post-handoff write" "$evidence/guest-2.log"
echo "verified ledger handoff, replay and a new write after publisher exit"

#!/usr/bin/env bash
# Isolated Ubuntu runner only. One fresh voter of each group per guest.
set -euo pipefail
umask 077
binary=$(realpath "${1:?static gateway.test required}")
logs=${2:?evidence directory required}
mode=${3:?authority flag required}
workload=${4:-Changing}
[[ $workload == Changing || $workload == Search || $workload == Repeated ]]
if [[ $workload == Repeated ]]; then workload=; fi
[[ $mode == 0 || $mode == 1 ]]
mkdir -p "$logs"
work=$(mktemp -d)
pids=()
cleanup() {
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  rm -rf -- "$work"
}
trap cleanup EXIT
install -m 755 "$(dirname "$0")/rf3-vm.sh" "$work/vm"
"$work/vm" setup
sudo ip addr del 192.0.2.1/24 dev rf3br
"$work/vm" prepare
mkdir "$work/root/keys"
VIBEDB_GRAPH_KEYS="$work/root/keys" "$binary" -test.run '^TestGraphGuestCredentials$'
install -m 755 "$binary" "$work/root/test"
cat > "$work/root/init" <<'INIT'
#!/bin/sh
set -eu
/bin/busybox --install -s /bin
export PATH=/bin
mount -t devtmpfs devtmpfs /dev
mount -t proc proc /proc
mount -t sysfs sysfs /sys
exec >/dev/ttyS0 2>&1
. /load
. /node
ip link set lo up
ip link set eth0 up
ip addr add "192.0.2.$((id+1))/24" dev eth0
mount -t ext4 /dev/vda /tmp
echo "voter $id boot $(cat /proc/sys/kernel/random/boot_id)"
export GOMAXPROCS=2 VIBEDB_GRAPH_GUEST="$id" VIBEDB_GRAPH_AUTHORITY="$mode" VIBEDB_RF3_QUORUM_QUALIFICATION=1
if [ "$id" = 1 ]; then
  bench=BenchmarkLiveRF3Route${workload}
  if [ "$mode" = 1 ]; then bench=${bench}Authority; fi
  /test -test.run '^$' -test.bench "^$bench$" -test.benchtime=1000x -test.benchmem -test.v -test.timeout=5m
else
  /test -test.run '^TestGraphGuestVoter$' -test.v -test.timeout=5m
fi
echo graph-complete
poweroff -f
INIT
chmod +x "$work/root/init"
for id in 1 2 3; do
  echo "id=$id mode=$mode workload=$workload" >"$work/root/node"
  (cd "$work/root" && find . -print0 | cpio --null -o -H newc --quiet) >"$work/rd$id"
  truncate -s 4G "$work/disk$id"
  mkfs.ext4 -q -F "$work/disk$id"
  timeout 420 qemu-system-x86_64 -accel kvm -accel tcg -cpu max -smp 2 -m 1408 -display none -no-reboot \
    -kernel "$work/kernel" -initrd "$work/rd$id" -append 'quiet panic=1 net.ifnames=0 console=ttyS0' \
    -serial "file:$logs/guest-$id.log" -monitor none -drive "file=$work/disk$id,if=virtio,format=raw" \
    -netdev "tap,id=n,ifname=rf3tap$id,script=no,downscript=no" \
    -device "virtio-net-pci,netdev=n,mac=52:54:00:ab:cd:0$id" &
  pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
pids=()
cat "$logs"/*.log
for id in 1 2 3; do grep -q '^graph-complete' "$logs/guest-$id.log"; done
test "$(grep -h '^voter .* boot ' "$logs"/*.log | awk '{print $4}' | sort -u | wc -l)" -eq 3
grep -E "BenchmarkLiveRF3Route${workload}.*ns/op.*B/op.*allocs/op" "$logs/guest-1.log"
grep 'authority hits=' "$logs/guest-1.log"

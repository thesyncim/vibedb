#!/bin/sh
# PID 1. Only a fixed control vocabulary is accepted on the virtual serial port.
set -eu
/bin/busybox --install -s /bin
export PATH=/bin
mount -t devtmpfs devtmpfs /dev
mount -t proc proc /proc
mount -t sysfs sysfs /sys
exec >/dev/ttyS1 2>&1
stty raw -echo </dev/ttyS0
. /load
. /node
ip link set lo up
ip link set eth0 up
ip addr add "192.0.2.$((id+1))/24" dev eth0
mount -t ext4 /dev/vda /tmp
export SSL_CERT_FILE=/auth/publisher.crt VIBEDB_WAL_TEST=wal VIBEDB_SNAPSHOT_TEST_NODE="$role"
export GOMAXPROCS=1
/test -test.run '^TestSnapshotNetworkNode$' -test.v -test.timeout=12m </dev/null &
node=$!
echo "ready $(cat /proc/sys/kernel/random/boot_id)" >/dev/ttyS0
while IFS= read -r op; do
  reply=ok
  if ! kill -0 "$node" 2>/dev/null; then
    reply=exited
  else
    case "$op" in
      progress) reply=$(cat /tmp/progress 2>/dev/null || echo pending) ;;
      release|claim|advance) touch "/tmp/$op" ;;
      released|promoted) test -f "/tmp/$op" || reply=pending ;;
      probe)
        peer=192.0.2.3
        if [ "$id" = 2 ]; then peer=192.0.2.2; fi
        ping -c 1 -W 1 "$peer" >/dev/null && reply=connected || reply=blocked
        ;;
      verify)
        VIBEDB_SNAPSHOT_TEST_NODE=verify /test -test.run '^TestSnapshotNetworkNode$' -test.v -test.timeout=1m </dev/null || reply=failed
        ;;
      *) reply=invalid ;;
    esac
  fi
  echo "$reply" >/dev/ttyS0
done </dev/ttyS0

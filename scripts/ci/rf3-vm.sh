#!/bin/bash
# Called only by the isolated Ubuntu CI job. The coordinator stays on the
# bridge. Filtering the forward hook cannot disconnect its client sockets.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
base=$(dirname "$0")
case "${1:-}" in
  cut)
    [[ $2 =~ ^[123]$ ]]
    sudo nft -f - <<EOF
table bridge rf3 {
 chain isolate {
  type filter hook forward priority -200; policy accept;
  iifname "rf3tap$2" counter drop
  oifname "rf3tap$2" counter drop
 }
}
EOF
    ;;
  heal)
    counters=$(sudo nft list table bridge rf3)
    sudo nft delete table bridge rf3
    echo "$counters"
    # Both directions must have dropped traffic.
    test "$(grep -cE 'counter packets [1-9][0-9]* bytes' <<<"$counters")" -eq 2
    ;;
  setup)
    sudo apt-get update -qq
    sudo apt-get install -y --no-install-recommends acl qemu-system-x86 linux-image-virtual busybox-static cpio nftables zstd
    sudo ip link add rf3br type bridge
    sudo ip addr add 192.0.2.1/24 dev rf3br
    sudo ip link set rf3br up
    for id in 1 2 3; do
      sudo ip tuntap add dev "rf3tap$id" mode tap user "$(id -un)"
      sudo ip link set "rf3tap$id" master rf3br up
    done
    # Keep bridge forwarding independent of Docker's routed IP rules.
    sudo nft add table bridge rf3check
    sudo nft delete table bridge rf3check
    if [[ -e /proc/sys/net/bridge/bridge-nf-call-iptables ]]; then
      sudo sysctl -w net.bridge.bridge-nf-call-iptables=0
    fi
    cd "$base"
    kernel=$(ls /boot/vmlinuz-*-generic | sort -V | tail -1)
    sudo install -m 0644 "$kernel" kernel
    mkdir -p root/{bin,dev,sys,proc,tmp,wal}
    cp /bin/busybox root/bin/
    ln -s busybox root/bin/sh
    modprobe -S "${kernel#/boot/vmlinuz-}" --show-depends virtio_pci >modules
    for mod in virtio_net virtio_blk ext4; do
      modprobe -S "${kernel#/boot/vmlinuz-}" --show-depends "$mod" >>modules
    done
    touch root/load
    awk '$1=="insmod" && !seen[$2]++ {print $2}' modules | while read -r path; do
      name=$(basename "$path" | sed 's/\.ko.*/.ko/')
      case "$path" in
        *.zst) zstd -dc "$path" ;;
        *.xz) xz -dc "$path" ;;
        *) cat "$path" ;;
      esac >"root/$name"
      echo "insmod /$name" >>root/load
    done
    ;;
  prepare)
    # Grant access once, after all device setup and immediately before the
    # parallel boots. Never change device ACLs while another VM is opening it.
    if [[ -e /dev/kvm ]]; then
      sudo udevadm settle
      sudo setfacl -m "u:$(id -un):rw" /dev/kvm
    fi
    ;;
  boot)
    # The Go parent passes the control and status pipes as fd 3 and 4.
    id=$VIBEDB_RF3_PROCESS_MEMBER
    dir=$base/voter-$id
    mkdir -p "$dir"
    cd "$dir"
    cp -a "$base/root" root
    cp "$2" root/test
    cp "$VIBEDB_RF3_PROCESS_CA" root/ca
    cp "$VIBEDB_RF3_PROCESS_CERT" root/cert
    cp "$VIBEDB_RF3_PROCESS_CERT_KEY" root/key
    export VIBEDB_RF3_PROCESS_CA=/ca VIBEDB_RF3_PROCESS_CERT=/cert VIBEDB_RF3_PROCESS_CERT_KEY=/key
    export VIBEDB_RF3_PROCESS_ROOT=/wal VIBEDB_RF3_GUEST=1
    for key in ${!VIBEDB_RF3_@}; do printf 'export %s=%q\n' "$key" "${!key}"; done >root/env
    cat >root/init <<'INIT'
#!/bin/sh
set -e
/bin/busybox --install -s /bin
export PATH=/bin
mount -t devtmpfs devtmpfs /dev
mount -t proc proc /proc
mount -t sysfs sysfs /sys
exec >/dev/ttyS1 2>&1
stty raw -echo </dev/ttyS0
. /load
. /env
ip link set lo up
ip link set eth0 up
ip addr add "192.0.2.$((1+VIBEDB_RF3_PROCESS_MEMBER))/24" dev eth0
mount -t ext4 /dev/vda /wal
echo "voter $VIBEDB_RF3_PROCESS_MEMBER boot $(cat /proc/sys/kernel/random/boot_id)"
grep -m1 'model name' /proc/cpuinfo
/test -test.run='^TestRF3NativeServingProcessHelper$' -test.v 5</dev/ttyS0 6>/dev/ttyS0
poweroff -f
INIT
    chmod +x root/init
    (cd root && find . -print0 | cpio --null -o -H newc --quiet) >initrd
    truncate -s 4G disk
    mkfs.ext4 -q -F disk
    # Hosted runners vary in nested virtualization support. Both backends
    # boot real, independent kernels and use the same bridge fault injection.
    exec qemu-system-x86_64 -accel kvm -accel tcg -cpu max -smp 2 -m 1536 -display none -no-reboot \
      -kernel "$base/kernel" -initrd initrd -append 'quiet panic=1 net.ifnames=0 console=ttyS1' \
      -serial stdio -serial file:guest.log -monitor none \
      -drive file=disk,if=virtio,format=raw -netdev "tap,id=n,ifname=rf3tap$id,script=no,downscript=no" \
      -device "virtio-net-pci,netdev=n,mac=52:54:00:ab:cd:0$id" <&3 >&4
    ;;
  *) exit 2 ;;
esac

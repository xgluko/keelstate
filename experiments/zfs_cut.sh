#!/bin/bash
# Run only on a disposable Ubuntu VM from the box-side driver.
set -eu
id=${3:-12}
d=/dev/nbd$id
port=$((${BASE:-19861}+id))
pool=kscut$id
m=/var/tmp/kscut$id
attach() {
    if [[ $1 == persist ]]; then
        nbd-client -L -persist -b 4096 -t 5 127.0.0.1 $port "$d"
    else
        nbd-client -b 4096 -t 30 127.0.0.1 $port "$d"
    fi
}
case "$1" in
start)
    test ! -e /sys/block/nbd$id/pid
    ! zpool list "$pool" >/dev/null 2>&1 || exit 1
    attach "$2"
    zpool create -o cachefile=none -o failmode=wait -o ashift=12 -m "$m" "$pool" "$d"
    dd if=/dev/urandom of="$m/base" bs=128K count=2 conv=fsync status=none
    sha256sum "$m/base" >/tmp/ksbase$id
    zfs snapshot "$pool"@before
    zpool sync "$pool"
    ;;
write)
    dd if=/dev/urandom of=/tmp/ksinput$id bs=512K count=2 status=none
    dd if=/tmp/ksinput$id of="$m/live" bs=512K conv=fsync status=none
    echo writer-ok
    ;;
early)
    zpool clear "$pool" || echo early-clear-failed
    ;;
recover)
    if [[ $2 != persist ]]; then
        nbd-client -d "$d" || true
        for i in {1..100}; do [[ ! -e /sys/block/nbd$id/pid ]] && break; sleep .1; done
        if [[ $2 == early ]]; then zpool clear "$pool" || echo early-clear-failed; fi
    fi
    if [[ $2 == persist ]]; then
        for i in {1..40}; do
            [[ $(cat /sys/block/nbd$id/size) != 0 ]] && break
            sleep .2
        done
    fi
    if [[ $2 != persist || ! -e /sys/block/nbd$id/pid ]]; then attach manual; fi
    zpool status -v "$pool"
    if [[ $2 == export ]]; then
        timeout 6 zpool export "$pool" && zpool import -d "$d" "$pool" && exit 0
    fi
    zpool clear "$pool"
    zpool status -v "$pool"
    ;;
check)
    zpool sync "$pool"
    zpool export "$pool"
    zpool import -d "$d" "$pool"
    sha256sum -c /tmp/ksbase$id || echo base-failed
    cmp "$m/base" "$m/.zfs/snapshot/before/base" || echo snapshot-failed
    cmp "$m/live" /tmp/ksinput$id || echo live-failed
    zpool scrub -w "$pool"
    zpool status -v "$pool"
    zpool export "$pool"
    nbd-client -d "$d"
    ;;
esac

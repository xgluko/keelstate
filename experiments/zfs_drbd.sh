#!/bin/bash
# Root, disposable VM only. Two DRBD 8.4 resources on loopback.
set -eu
D=/usr/lib/drbd/drbdsetup-84
cd /var/tmp
connect() {
    "$D" connect ksA 127.0.0.1:17991 127.0.0.1:17992 --protocol=C
    "$D" connect ksB 127.0.0.1:17992 127.0.0.1:17991 --protocol=C
}
case "$1" in
setup)
    for i in 20 21; do
        r=ksA; if [[ $i == 21 ]]; then r=ksB; fi
        test ! -e ksdr$i
        truncate -s 192M ksdr$i
        l=$(losetup --find --show ksdr$i)
        echo "$l" >ksloop$i
        drbdmeta --force /dev/drbd$i v08 "$l" internal create-md
        "$D" new-resource "$r" --on-no-data-accessible=suspend-io
        "$D" new-minor "$r" "$i" 0
        "$D" attach "$i" "$l" "$l" internal --resync-rate=102400
    done
    connect
    sleep 3
    "$D" primary 20 --force
    ;;
status) cat /proc/drbd; "$D" status --verbose ;;
cut) "$D" disconnect 127.0.0.1:17992 127.0.0.1:17991 ;;
join) "$D" connect ksB 127.0.0.1:17992 127.0.0.1:17991 --protocol=C ;;
fence) "$D" disk-options 20 --fencing=resource-and-stonith ;;
clean)
    "$D" secondary 20
    "$D" down ksA
    "$D" down ksB
    for i in 20 21; do
        losetup -d "$(cat ksloop$i)"
        rm ksloop$i ksdr$i
    done
    ;;
esac

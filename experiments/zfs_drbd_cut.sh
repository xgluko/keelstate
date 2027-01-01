#!/bin/bash
# Run as VM root after both endpoints are UpToDate and fence policy enabled.
set -eu
D=/usr/lib/drbd/drbdsetup-84
cd /var/tmp/kslogs/data
python3 -u - <<'PY' &
import os,time
with open("testcut","wb",buffering=0) as f:
    f.write(os.urandom(4096))
    os.fsync(f.fileno())
    print("primed")
    while not os.path.exists('/tmp/ksgo'):
        time.sleep(.01)
    t=time.monotonic()
    print("start")
    f.write(os.urandom(4096))
    os.fsync(f.fileno())
    print("ack",time.monotonic()-t)
PY
w=$!
sleep 1
ss -K dst 127.0.0.1 dport = :17992
sleep .12
"$D" disconnect 127.0.0.1:17992 127.0.0.1:17991 || true
cat /proc/drbd
touch /tmp/ksgo
sleep 4
if kill -0 $w; then echo pending; fi
cat /proc/drbd
dmesg | grep -E 'ksA.*(susp|fenc)' | tail -10
"$D" connect ksB 127.0.0.1:17992 127.0.0.1:17991 --protocol=C
wait $w
rm /tmp/ksgo testcut

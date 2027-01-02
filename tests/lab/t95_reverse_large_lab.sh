#!/bin/bash
# Large synthetic round trip: ~1 GiB, ~20k files. S3 -> ZFS -> new ZFS writes -> S3 (retained ring, old volume with *.tmp) -> promote.
set -u
R=/tmp/ks-t95b
W=$(mktemp -d /tmp/ks-t95bw-XXXX)
POOL="ks_t95b_$$"
ZBIN=$HOME/rel012/bin/zerofs
NFILES=20000
BIGMB=1000
echo "pool $POOL; files $NFILES; big MiB $BIGMB; $(zfs version | head -1); $($ZBIN --version)"
mkdir -p $W/s3/kb $W/mnt-a $W/live $W/zmnt
PORT=$((20000 + RANDOM % 20000))
$HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret > $W/rclone.log 2>&1 &
SP=$!
K="$R/bin/keelstate"
cleanup(){ timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; sudo -n zpool destroy -f $POOL 2>/dev/null; kill $SP 2>/dev/null; sudo -n rm -rf $W; }
trap cleanup EXIT
sleep 1.5
sudo -n truncate -s 6G $W/pool.img
sudo -n zpool create -f $POOL $W/pool.img
sudo -n zfs create -o canmount=off -o mountpoint=none $POOL/bots
export GRAIL_R2_ENDPOINT=http://127.0.0.1:$PORT GRAIL_R2_BUCKET=kb GRAIL_R2_PREFIX=p AWS_ACCESS_KEY_ID=demodemoaccess AWS_SECRET_ACCESS_KEY=demodemosecret
export GRAIL_ALLOW_HTTP=1 ZEROFS_PASSWORD=lab-only-password GRAIL_ZEROFS_BIN=$ZBIN GRAIL_MASTER_KEY=lab-synthetic-master
cat > $W/cfg-s3.json <<CFG
{"schema_version":1,"host_id":"host-a","registry_dir":"$W/state-a","runtime_dir":"$W/rt-a","mount_root":"$W/mnt-a","zerofs_bin":"$ZBIN","ks_backend_guard":true,
 "r2":{"endpoint":"http://127.0.0.1:$PORT","bucket":"kb","prefix":"p","region":"auto","allow_http":true}}
CFG
cat > $W/cfg-zfs.json <<CFG
{"schema_version":1,"host_id":"host-a","registry_dir":"$W/state-z","runtime_dir":"$W/rt-z","mount_root":"$W/zmnt","backend":"zfs","zerofs_bin":"$ZBIN","ks_backend_guard":true,
 "zfs":{"pool":"$POOL","parent_dataset":"bots","use_sudo":true},
 "r2":{"endpoint":"http://127.0.0.1:$PORT","bucket":"kb","prefix":"p","region":"auto","allow_http":true}}
CFG
PE="--preserve-env=AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,GRAIL_R2_ENDPOINT,GRAIL_R2_BUCKET,GRAIL_R2_PREFIX,GRAIL_ALLOW_HTTP,ZEROFS_PASSWORD,GRAIL_ZEROFS_BIN"
mig(){ timeout 1800 sudo -n $PE env GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY GRAIL_CONFIG=$W/cfg-zfs.json python3 $R/lib/grailctl_cli.py zfs-migrate "$@"; }
digest_root(){ sudo -n python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
digest_user(){ python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
owner(){ sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; r=json.load(sys.stdin); print("owner=%s epoch=%s backend=%s" % (r.get("owner"), r.get("epoch"), r.get("ks_backend")))'; }
gen(){ python3 - "$1" "$NFILES" "$BIGMB" <<'PY'
import os, sys, random
root, n, big = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(95)
for i in range(n):
    d = os.path.join(root, "d%03d" % (i % 200), "s%d" % ((i // 200) % 10))
    os.makedirs(d, exist_ok=True)
    size = rnd.choice([64, 512, 4096, 16384, 65536])
    with open(os.path.join(d, "f%05d.dat" % i), "wb") as f:
        f.write(rnd.randbytes(size) if i % 3 else (b"compressible-" * (size // 13 + 1))[:size])
    if i % 500 == 0:
        os.symlink("f%05d.dat" % i, os.path.join(d, "l%05d" % i))
with open(os.path.join(root, "big.bin"), "wb") as f:
    for _ in range(big):
        f.write(rnd.randbytes(1 << 20))
import sqlite3
c = sqlite3.connect(os.path.join(root, "app.db")); c.execute("create table if not exists t(x)")
c.executemany("insert into t values(?)", [(i,) for i in range(10000)]); c.commit(); c.close()
PY
}
stats(){ echo "$1: files=$(find -L $2 -type f | wc -l) bytes=$(du -sbL $2 | cut -f1)"; }
echo "== S3 promote + synthetic data + 2 PITR snapshots + un-snapshotted write incl. *.tmp + flush + unmount"
timeout 180 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>$W/p1.err; echo promote_rc=$?
M=$W/mnt-a/d1
gen $M; stats s3-live $M
timeout 600 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null 2>$W/s.err; echo snap1_rc=$?
sleep 1.2; echo v2 > $M/marker.txt
timeout 600 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null 2>$W/s2.err; echo snap2_rc=$?
echo 'acked-after-last-snapshot' > $M/late-write.txt
echo 'tmp-not-in-pitr' > $M/scratch.tmp
timeout 600 $K flush --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>$W/f.err; echo flush_rc=$?
cp -a $M/. $W/live/
timeout 300 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>$W/u.err; echo unmount_rc=$?
echo "== S3->ZFS"; t0=$(date +%s)
mig --dataset d1 --to zfs --live-src $W/live --work-dir $W/w1 --execute --experimental --source-quiesced > $W/m1.json 2>$W/m1.err; echo m1_rc=$? secs=$(( $(date +%s)-t0 )); tail -2 $W/m1.err
owner
ZDS=$POOL/bots/d1; ZM=$(sudo -n zfs get -H -o value mountpoint $ZDS)
echo "ZFS has late-write: $(sudo -n cat $ZM/late-write.txt 2>&1); scratch.tmp: $(sudo -n cat $ZM/scratch.tmp 2>&1)"
echo "== writes on ZFS"; echo zfs-new | sudo -n tee $ZM/from-zfs.txt >/dev/null; sudo -n chown $(id -u) $ZM/from-zfs.txt
sudo -n rm -f $ZM/d001/s0/f00001.dat 2>/dev/null
sudo -n zfs set readonly=on $ZDS
ZDIG=$(digest_root $ZM); stats zfs-live $ZM
(cd $W/s3 && sudo -n find . -type f | sort) > $W/kb.txt
echo "== ZFS->S3"; t0=$(date +%s)
mig --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w2 --execute --experimental --source-quiesced --target-owner host-a > $W/m2.json 2>$W/m2.err; echo m2_rc=$? secs=$(( $(date +%s)-t0 )); tail -3 $W/m2.err
python3 -c "import json; d=json.load(open('$W/m2.json')); print({k:d.get(k) for k in ('ok','phase','points','retained_points','owner_after','warnings')}); print('verification', d.get('verification'))"
owner
(cd $W/s3 && sudo -n find . -type f | sort) > $W/ka.txt
echo "keys missing: $(comm -23 $W/kb.txt $W/ka.txt | wc -l)"
comm -23 $W/kb.txt $W/ka.txt | cut -d/ -f3-5 | sort | uniq -c | head -20
comm -23 $W/kb.txt $W/ka.txt | head -6
echo "sidecar objects: $(find $W/s3 -path '*migration-sidecar*' -type f | wc -l)"
echo "== normal promote"
t0=$(date +%s); timeout 600 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>$W/p2.err; echo promote_rc=$? secs=$(( $(date +%s)-t0 )); tail -2 $W/p2.err
PDIG=$(digest_user $M); stats promoted $M
[ "$PDIG" = "$ZDIG" ] && echo DIGEST_MATCH=yes || echo "DIGEST_MATCH=no $ZDIG $PDIG"
echo "from-zfs=$(cat $M/from-zfs.txt) late-write=$(cat $M/late-write.txt 2>&1) scratch.tmp=$(cat $M/scratch.tmp 2>&1)"
python3 -c "import sqlite3; c=sqlite3.connect('file:$M/app.db?mode=ro', uri=True); print('sqlite', c.execute('pragma integrity_check').fetchone()[0], c.execute('select count(*) from t').fetchone())"
timeout 300 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --json | python3 -c "import json,sys; d=json.load(sys.stdin); e=d.get('entries') or d.get('history') or d; print('history', [(x.get('txg'), x.get('epoch'), x.get('timestamp')) for x in e])"
SC=$(find $W/s3 -path '*migration-sidecar*' -type f | head -1); [ -n "$SC" ] && echo "sidecar size $(stat -c %s $SC)"
df -h / | tail -1

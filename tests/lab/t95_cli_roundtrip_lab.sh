#!/bin/bash
# CLI round trip as a user: keelstate zfs-migrate --to zfs --execute, then back to s3_zerofs; then PITR ops and orphan sweeper with a sidecar present.
set -u
R=/tmp/ks-rt95
W=$(mktemp -d /tmp/ks-rtw-XXXX)
POOL="ks_rt_$$"
ZBIN=$HOME/rel012/bin/zerofs
echo "pool $POOL; $($ZBIN --version); $(zfs version | head -1)"
mkdir -p $W/s3/kb $W/mnt-a $W/zmnt
PORT=$((20000 + RANDOM % 20000))
$HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret > $W/rclone.log 2>&1 &
SP=$!
K="$R/bin/keelstate"
zm(){ pgrep -fc "zerofs mount.*ks-rtw|zerofs mount.*ksmz" ; }
cleanup(){ timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; sudo -n zpool destroy -f $POOL 2>/dev/null; kill $SP 2>/dev/null; }
trap cleanup EXIT
sleep 1.5
sudo -n truncate -s 2G $W/pool.img
sudo -n zpool create -f $POOL $W/pool.img
sudo -n zfs create -o canmount=off -o mountpoint=none $POOL/bots
export GRAIL_R2_ENDPOINT=http://127.0.0.1:$PORT GRAIL_R2_BUCKET=kb GRAIL_R2_PREFIX=p AWS_ACCESS_KEY_ID=demodemoaccess AWS_SECRET_ACCESS_KEY=demodemosecret
export PYTHONPATH=/tmp/ks-rt-py
export GRAIL_ALLOW_HTTP=1 ZEROFS_PASSWORD=lab-only-password GRAIL_ZEROFS_BIN=$ZBIN GRAIL_MASTER_KEY=lab-synthetic-master
cat > $W/cfg-s3.json <<CFG
{"schema_version":1,"host_id":"host-a","registry_dir":"$W/state-a","runtime_dir":"$W/rt-a","mount_root":"$W/mnt-a","zerofs_bin":"$ZBIN","ks_backend_guard":true,
 "datasets":{"d1":{"pitr_enabled":true}},
 "r2":{"endpoint":"http://127.0.0.1:$PORT","bucket":"kb","prefix":"p","region":"auto","allow_http":true}}
CFG
cat > $W/cfg-zfs.json <<CFG
{"schema_version":1,"host_id":"host-a","registry_dir":"$W/state-z","runtime_dir":"$W/rt-z","mount_root":"$W/zmnt","backend":"zfs","zerofs_bin":"$ZBIN","ks_backend_guard":true,
 "zfs":{"pool":"$POOL","parent_dataset":"bots","use_sudo":true},
 "r2":{"endpoint":"http://127.0.0.1:$PORT","bucket":"kb","prefix":"p","region":"auto","allow_http":true}}
CFG
PE="--preserve-env=PYTHONPATH,GRAIL_CONFIG,AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,GRAIL_R2_ENDPOINT,GRAIL_R2_BUCKET,GRAIL_R2_PREFIX,GRAIL_ALLOW_HTTP,ZEROFS_PASSWORD,GRAIL_ZEROFS_BIN"
mig(){ timeout 900 sudo -n $PE env GRAIL_CONFIG=$GRAIL_CONFIG GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY $K zfs-migrate "$@"; }
owner(){ sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; r=json.load(sys.stdin); print("owner=%s epoch=%s backend=%s" % (r.get("owner"), r.get("epoch"), r.get("ks_backend")))'; }
digest_root(){ sudo -n python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
digest_user(){ python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }

special(){ python3 - "$1" <<'PY'
import os, sys, stat
r = sys.argv[1]
def l(p):
    p = os.path.join(r, p)
    return os.readlink(p) if os.path.islink(p) else "MISSING"
hl = os.stat(os.path.join(r, "hard-a")).st_nlink if os.path.exists(os.path.join(r, "hard-a")) else 0
same = os.path.exists(os.path.join(r, "hard-b")) and os.stat(os.path.join(r, "hard-a")).st_ino == os.stat(os.path.join(r, "hard-b")).st_ino
ed = os.path.isdir(os.path.join(r, "empty-dir")) and not os.path.islink(os.path.join(r, "empty-dir"))
ro = oct(stat.S_IMODE(os.stat(os.path.join(r, "ro-dir")).st_mode)) if os.path.isdir(os.path.join(r, "ro-dir")) else "MISSING"
print("link=%s abs=%s out=%s dirlink=%s hard_nlink=%s same_inode=%s empty_dir=%s ro_dir_mode=%s ro_file=%s" % (
    l("link"), l("abs-link"), l("out-link"), l("dir-link"), hl, same, ed, ro, os.path.exists(os.path.join(r, "ro-dir/f.txt"))))
PY
}
ZM_BEFORE=$(pgrep -fc "zerofs mount" || true)
echo "zerofs mount procs before: $ZM_BEFORE"
echo "== S3 promote, data, 2 snapshots, late write + scratch.tmp, flush, unmount"
timeout 180 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>$W/p1.err; echo promote_rc=$?
M=$W/mnt-a/d1
echo v1 > $M/marker.txt; mkdir -p $M/sub; echo keep > $M/sub/keep.txt; ln -s marker.txt $M/link
ln -s /etc/hostname $M/abs-link; ln -s ../../outside-target $M/out-link; ln -s sub $M/dir-link
echo hard > $M/hard-a; ln $M/hard-a $M/hard-b; mkdir -p $M/empty-dir $M/ro-dir; echo ro > $M/ro-dir/f.txt; chmod 555 $M/ro-dir
python3 -c "import sqlite3; c=sqlite3.connect('$M/app.db'); c.execute('create table t(x)'); c.executemany('insert into t values(?)',[(i,) for i in range(300)]); c.commit()"
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null 2>&1; echo snap1_rc=$?
sleep 1.2; echo v2 > $M/marker.txt
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null 2>&1; echo snap2_rc=$?
echo late > $M/late-write.txt; echo tmpdata > $M/scratch.tmp
timeout 120 $K flush --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; echo flush_rc=$?
mkdir -p $W/live; cp -a $M/. $W/live/
S3DIG=$(digest_user $M)
echo "S3 special: $(special $M)"
timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; echo unmount_rc=$?
owner
echo "== keelstate zfs-migrate --to zfs --execute"
GRAIL_CONFIG=$W/cfg-zfs.json mig --dataset d1 --to zfs --live-src $W/live --work-dir $W/w1 --execute --experimental --source-quiesced > $W/m1.json 2>$W/m1.err; echo m1_rc=$?; tail -3 $W/m1.err
python3 -c "import json; d=json.load(open('$W/m1.json')); print({k:d.get(k) for k in ('ok','phase','points','owner_after')})"
owner
ZDS=$POOL/bots/d1; ZM=$(sudo -n zfs get -H -o value mountpoint $ZDS)
echo "ZFS digest == saved S3 live view: $([ "$(digest_root $ZM)" = "$S3DIG" ] && echo yes || echo no)"
echo "ZFS special: $(special $ZM | sed s/^//)"
echo "== writes on ZFS"
echo zfs-new | sudo -n tee $ZM/from-zfs.txt >/dev/null; sudo -n chown $(id -u) $ZM/from-zfs.txt
sudo -n zfs set readonly=on $ZDS
ZDIG=$(digest_root $ZM)
(cd $W/s3 && sudo -n find . -type f | sort) > $W/kb.txt
echo "== keelstate zfs-migrate --to s3_zerofs --execute"
GRAIL_CONFIG=$W/cfg-zfs.json mig --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w2 --execute --experimental --source-quiesced --target-owner host-a > $W/m2.json 2>$W/m2.err; echo m2_rc=$?; tail -3 $W/m2.err
python3 -c "import json; d=json.load(open('$W/m2.json')); print({k:d.get(k) for k in ('ok','phase','points','retained_points','owner_after','warnings')})"
owner
echo "sidecar objects: $(find $W/s3 -path '*migration-sidecar*' -type f | wc -l)"
sleep 2
echo "zerofs mount procs after migrations: $(pgrep -fc 'zerofs mount' || true) (before $ZM_BEFORE)"
pgrep -fa "zerofs mount" | grep -v pgrep | cut -c1-150
echo "== normal promote"
timeout 180 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>$W/p2.err; echo promote_rc=$?
[ "$(digest_user $M)" = "$ZDIG" ] && echo DIGEST_MATCH=yes || echo DIGEST_MATCH=no
echo "S3 special after: $(special $M)"
echo "scratch.tmp=$(cat $M/scratch.tmp 2>&1) from-zfs=$(cat $M/from-zfs.txt 2>&1) late=$(cat $M/late-write.txt 2>&1)"
SC0=$(cd $W/s3 && sudo -n find . -path '*migration-sidecar*' -type f -exec sha256sum {} \; | sort)
echo "== PITR list/verify, pitr-check, prune, sweeper"
timeout 120 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --verify --json > $W/hl.json 2>$W/hl.err; echo list_verify_rc=$?; tail -2 $W/hl.err
timeout 120 $K pitr-check --config $W/cfg-s3.json --r2-config none --dataset d1 --confirm 1 --interval 0 --json > $W/pc.json 2>$W/pc.err; echo pitr_check_rc=$?; head -c 300 $W/pc.json; echo; tail -2 $W/pc.err
timeout 120 $K history prune --config $W/cfg-s3.json --r2-config none --dataset d1 --keep-hot 0h --grace 600 --dry-run --json > $W/pd.json 2>$W/pd.err; echo prune_dry_rc=$?; tail -2 $W/pd.err
timeout 120 $K history prune --config $W/cfg-s3.json --r2-config none --dataset d1 --keep-hot 0h --grace 600 --json > $W/pr.json 2>$W/pr.err; echo prune_rc=$?; tail -2 $W/pr.err
python3 -c "import json; d=json.load(open('$W/pr.json')); print('pruned', d.get('pruned_txgs'), 'deleted_packs', len(d.get('deleted_packs') or []))" 2>&1
timeout 300 $K sweep-orphans --config $W/cfg-s3.json --r2-config none --dataset d1 --enable-orphan-sweep --dry-run --grace 600 --json > $W/sw.json 2>$W/sw.err; echo sweep_dry_rc=$?; head -c 300 $W/sw.json; echo; tail -2 $W/sw.err
timeout 300 $K sweep-orphans --config $W/cfg-s3.json --r2-config none --dataset d1 --enable-orphan-sweep --apply --grace 600 --json > $W/sa.json 2>$W/sa.err; echo sweep_apply_rc=$?; head -c 300 $W/sa.json; echo; tail -2 $W/sa.err
SC1=$(cd $W/s3 && sudo -n find . -path '*migration-sidecar*' -type f -exec sha256sum {} \; | sort)
[ "$SC0" = "$SC1" ] && [ -n "$SC1" ] && echo SIDECAR_INTACT=yes || echo "SIDECAR_INTACT=no"
timeout 120 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --json | python3 -c "import json,sys; d=json.load(sys.stdin); e=d.get('entries') or d.get('history') or d; print('history', [(x.get('txg'), x.get('epoch')) for x in e])"

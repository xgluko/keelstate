#!/bin/bash
# T95 lab test: S3 -> ZFS -> (new writes on ZFS) -> S3 into a prefix with retained PITR history; then stock promote.
set -u
R=/tmp/ks-t95
W=$(mktemp -d /tmp/ks-t95w-XXXX)
POOL=ks_migrate_t95
ZBIN=$HOME/rel012/bin/zerofs
echo "zerofs: $($ZBIN --version 2>&1 | head -1)"; echo "zfs: $(zfs version | head -1)"
mkdir -p $W/s3/kb $W/mnt-a $W/live $W/zmnt
PORT=$((20000 + RANDOM % 20000))
$HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret > $W/rclone.log 2>&1 &
SP=$!
cleanup(){ timeout 60 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; sudo -n zpool destroy -f $POOL 2>/dev/null; kill $SP 2>/dev/null; }
trap cleanup EXIT
sleep 1.5
sudo -n truncate -s 1G $W/pool.img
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
K="$R/bin/keelstate"
PE="--preserve-env=AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,GRAIL_R2_ENDPOINT,GRAIL_R2_BUCKET,GRAIL_R2_PREFIX,GRAIL_ALLOW_HTTP,ZEROFS_PASSWORD,GRAIL_ZEROFS_BIN"
mig(){ timeout 600 sudo -n $PE env GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY GRAIL_CONFIG=$W/cfg-zfs.json python3 $R/lib/grailctl_cli.py zfs-migrate "$@"; }
owner(){ sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; r=json.load(sys.stdin); print("owner=%s epoch=%s backend=%s mig=%s" % (r.get("owner"), r.get("epoch"), r.get("ks_backend"), (r.get("ks_migration") or {}).get("state")))'; }
# promoted FUSE mount is not allow_other: read it as the lab user, the root-owned ZFS view via sudo
digest_user(){ python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
digest(){ sudo -n python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
echo "== S3 promote, write v1 data + sqlite, 2 PITR snapshots, flush, unmount"
timeout 120 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p1.json 2>$W/p1.err; echo promote_rc=$?
M=$W/mnt-a/d1
echo 'stale-zerofs-data' > $M/marker.txt; echo keep > $M/keep.txt; echo gone > $M/delete-me.txt
python3 -c "import sqlite3; c=sqlite3.connect('$M/app.db'); c.execute('create table t(x)'); c.executemany('insert into t values(?)',[(i,) for i in range(1000)]); c.commit()"
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json > /dev/null 2>$W/s.err; echo snap1_rc=$?
sleep 1.2; echo v1b >> $M/keep.txt
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json > /dev/null 2>$W/s2.err; echo snap2_rc=$?
timeout 120 $K flush --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>$W/f.err; echo flush_rc=$?
cp -a $M/. $W/live/
timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>$W/u.err; echo unmount_rc=$?
owner
echo "== S3->ZFS"
mig --dataset d1 --to zfs --live-src $W/live --work-dir $W/w1 --execute --experimental --source-quiesced > $W/m1.json 2>$W/m1.err; echo m1_rc=$?; tail -2 $W/m1.err; grep -E '"phase"|"points"' $W/m1.json
owner
ZDS=$POOL/bots/d1; ZM=$(sudo -n zfs get -H -o value mountpoint $ZDS)
echo "== new writes on ZFS + native snapshot, then readonly"
echo 'migrated-on-zfs' | sudo -n tee $ZM/marker.txt >/dev/null
echo 'new-file' | sudo -n tee $ZM/from-zfs.txt >/dev/null
sudo -n rm -f $ZM/delete-me.txt
sudo -n python3 -c "import sqlite3; c=sqlite3.connect('$ZM/app.db'); c.execute('insert into t values(424242)'); c.commit()"
EP=$(sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
SN=ks-pitr-hot-e$EP-g99-$(date -u +%Y%m%dT%H%M%SZ)
sudo -n zfs snapshot -o org.keelstate:tier=hot -o org.keelstate:epoch=$EP $ZDS@$SN; echo zfs_snap_rc=$?
sudo -n zfs list -H -t snapshot -o name $ZDS
sudo -n zfs set readonly=on $ZDS
ZDIG=$(digest $ZM); echo "zfs live digest: $ZDIG"
if [ "${FRESH:-0}" = 1 ]; then
  echo "== FRESH=1: move the old ZeroFS volume objects (s3://kb/p/d1) aside so the target volume does not exist"
  sudo -n mv $W/s3/kb/p/d1 $W/vol-aside; sudo -n ls $W/s3/kb/p
  # rclone caches listings of its backing dir: restart it so it sees the move
  kill $SP; sleep 1
  $HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret >> $W/rclone.log 2>&1 &
  SP=$!; sleep 1.5
fi
echo "== S3 keys before ZFS->S3"; (cd $W/s3 && sudo -n find . -type f | sort) > $W/keys-before.txt; wc -l < $W/keys-before.txt
sudo -n cat $(find $W/s3 -path '*pitr/d1/ring.json' | head -1) | python3 -c 'import json,sys; r=json.load(sys.stdin); print("ring entries before:", [(e["txg"], e.get("epoch")) for e in r["entries"]])'
echo "== ZFS->S3 (retained ring, nothing deleted)"
mig --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w2 --execute --experimental --source-quiesced --target-owner host-a > $W/m2.json 2>$W/m2.err; echo m2_rc=$?; tail -3 $W/m2.err
python3 -c "import json; d=json.load(open('$W/m2.json')); print({k:d.get(k) for k in ('ok','phase','points','retained_points','owner_after','warnings')}); print('verification', d.get('verification')); print('zerofs_live', d.get('zerofs_live'))"
owner
(cd $W/s3 && sudo -n find . -type f | sort) > $W/keys-after.txt
echo "keys missing after migration: $(comm -23 $W/keys-before.txt $W/keys-after.txt | wc -l) (after total $(wc -l < $W/keys-after.txt))"
echo "== normal S3 promote (stock ZeroFS)"
timeout 120 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p2.json 2>$W/p2.err; echo promote_rc=$?; head -c 300 $W/p2.err
PDIG=$(digest_user $M); echo "promoted digest: $PDIG"; [ "$PDIG" = "$ZDIG" ] && echo "DIGEST_MATCH=yes" || echo "DIGEST_MATCH=no"
echo "marker: $(cat $M/marker.txt)"; ls $M
python3 -c "import sqlite3; c=sqlite3.connect('file:$M/app.db?mode=ro', uri=True); print('sqlite', c.execute('pragma integrity_check').fetchone()[0], c.execute('select count(*), max(x) from t').fetchone())"
owner
timeout 120 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --json 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); e=d.get("entries") or d.get("history") or d; print("history:", [(x.get("txg"), x.get("epoch"), x.get("timestamp")) for x in (e if isinstance(e,list) else [])])' 2>&1 | head -5
echo "== write after promote + PITR snapshot on S3 works"
echo after-promote > $M/after.txt
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json > /dev/null 2>$W/s3.err; echo snap_after_rc=$?; tail -1 $W/s3.err
echo "== stale ZFS writer fenced: ZFS binding gone"; mig --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w3 > $W/m3.json 2>&1; echo m3_rc=$?; grep -E 'reason|bound_backend' $W/m3.json | head -3
echo "== owner of loaded files: $(stat -c %U $M/marker.txt 2>&1)"
echo WORKDIR=$W

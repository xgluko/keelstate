#!/bin/bash
# Hardening lab test on the lab host:
# (1) Kill during ZeroFS load & between load and cutover; --abort keeps ZFS authoritative; no half-written S3 promote; retry succeeds.
# (2) Concurrent promote during load is refused.
# (3) Pre-forward-migration acknowledged S3 write (not in PITR) is preserved in PITR before old volume is overwritten and survives --abort.
# (4) Per-file ownership preserved; ZeroFS runs unprivileged (not root) under sudo.
set -u
R=/tmp/ks-t95h
W=$(mktemp -d /tmp/ks-t95hw-XXXX)
POOL="ks_t95h_$$"
ZBIN=$HOME/rel012/bin/zerofs
LAB_USER=$(id -un)
LAB_UID=$(id -u)
echo "zerofs: $($ZBIN --version 2>&1 | head -1); zfs: $(zfs version | head -1); pool: $POOL; user: $LAB_USER($LAB_UID)"
mkdir -p $W/s3/kb $W/mnt-a $W/live $W/zmnt $W/sig1 $W/sig2
PORT=$((20000 + RANDOM % 20000))
$HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret > $W/rclone.log 2>&1 &
SP=$!
K="$R/bin/keelstate"
cleanup(){
  timeout 60 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1 || true
  sudo -n zpool destroy -f $POOL 2>/dev/null || true
  kill $SP 2>/dev/null || true
  sudo -n rm -rf $W 2>/dev/null || true
}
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
PE="--preserve-env=AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,GRAIL_R2_ENDPOINT,GRAIL_R2_BUCKET,GRAIL_R2_PREFIX,GRAIL_ALLOW_HTTP,ZEROFS_PASSWORD,GRAIL_ZEROFS_BIN"
mig(){ timeout 600 sudo -n $PE env GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY GRAIL_CONFIG=$W/cfg-zfs.json python3 $R/lib/grailctl_cli.py zfs-migrate "$@"; }
owner(){ sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; r=json.load(sys.stdin); print("owner=%s epoch=%s backend=%s mig=%s" % (r.get("owner"), r.get("epoch"), r.get("ks_backend"), (r.get("ks_migration") or {}).get("state")))'; }
digest_root(){ sudo -n python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
digest_user(){ python3 -c "import sys; sys.path.insert(0,'$R/tools/ks_migrate'); from adapters import tree_digest; print(tree_digest(sys.argv[1]))" "$1"; }
fail(){ echo "FAIL: $*" >&2; exit 1; }

echo "== 1. S3 promote, 2 PITR snapshots, THEN un-snapshotted acknowledged write, flush, unmount"
timeout 120 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p1.json 2>$W/p1.err || fail "p1"
M=$W/mnt-a/d1
echo 'v1-data' > $M/marker.txt
python3 -c "import sqlite3; c=sqlite3.connect('$M/app.db'); c.execute('create table t(x)'); c.executemany('insert into t values(?)',[(i,) for i in range(500)]); c.commit()"
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null || fail "snap1"
sleep 1.2
echo 'v2-data' > $M/marker.txt
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null || fail "snap2"
# Acknowledged S3 write made AFTER last PITR snapshot, BEFORE forward migration:
echo 'pre-forward-acked-not-in-pitr' > $M/pre-fwd-live-only.txt
timeout 120 $K flush --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null || fail "flush1"
cp -a $M/. $W/live/
timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null || fail "unmount1"
owner

echo "== 2. Forward S3->ZFS (check per-file ownership preserved on ZFS)"
mig --dataset d1 --to zfs --live-src $W/live --work-dir $W/w-fwd --execute --experimental --source-quiesced > $W/m-fwd.json 2>$W/m-fwd.err || fail "fwd"
ZDS=$POOL/bots/d1; ZM=$(sudo -n zfs get -H -o value mountpoint $ZDS)
FWD_OWN=$(sudo -n stat -c '%u:%g' $ZM/pre-fwd-live-only.txt)
echo "forward ownership on ZFS: $FWD_OWN (expected $LAB_UID:$(id -g))"
[ "$FWD_OWN" = "$LAB_UID:$(id -g)" ] || fail "forward ownership mismatch: $FWD_OWN"

echo "== 3. Write new data on ZFS (as lab + root-owned 0600 file), native snapshot, readonly=on"
echo 'migrated-on-zfs' | sudo -n tee $ZM/marker.txt >/dev/null
sudo -n chown $LAB_UID:$(id -g) $ZM/marker.txt
echo 'new-from-zfs' | sudo -n tee $ZM/from-zfs.txt >/dev/null
sudo -n chown $LAB_UID:$(id -g) $ZM/from-zfs.txt
echo 'root-secret-0600' | sudo -n tee $ZM/root-only.txt >/dev/null
sudo -n chmod 0600 $ZM/root-only.txt
sudo -n dd if=/dev/urandom of=$ZM/payload.bin bs=1M count=2 status=none
sudo -n chown $LAB_UID:$(id -g) $ZM/payload.bin
sudo -n python3 -c "import sqlite3; c=sqlite3.connect('$ZM/app.db'); c.execute('insert into t values(999999)'); c.commit()"
sudo -n chown $LAB_UID:$(id -g) $ZM/app.db
EP=$(sudo -n cat $(find $W/s3 -name owner.json | head -1) | python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
SN=ks-pitr-hot-e$EP-g99-$(date -u +%Y%m%dT%H%M%SZ)
sudo -n zfs snapshot -o org.keelstate:tier=hot -o org.keelstate:epoch=$EP $ZDS@$SN || fail "zfs snap"
sudo -n zfs set readonly=on $ZDS
ZDIG=$(digest_root $ZM); echo "ZFS live digest: $ZDIG"

echo "== 4. Case A: Kill DURING ZeroFS load + concurrent promote + non-root ZeroFS check"
(sudo -n $PE env GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY GRAIL_CONFIG=$W/cfg-zfs.json   KS_MIGRATE_TEST_SIGNAL_DIR=$W/sig1 KS_MIGRATE_TEST_PAUSE=in_load   python3 $R/lib/grailctl_cli.py zfs-migrate --dataset d1 --to s3_zerofs --live-src $ZM   --work-dir $W/w-kill1 --execute --experimental --source-quiesced --target-owner host-a   > $W/m-kill1.json 2>$W/m-kill1.err) &
MIG1_PID=$!
for i in $(seq 1 300); do [ -f $W/sig1/in_load ] && break; sleep 0.1; done
[ -f $W/sig1/in_load ] || { tail -30 $W/m-kill1.err; fail "in_load marker never appeared"; }
cat $W/sig1/in_load; echo
read WORKER_PID SRV_PID MNT_PID WORKER_EUID <<< $(python3 -c "import json; d=json.load(open('$W/sig1/in_load')); print(d['worker_pid'], d['srv_pid'], d['mnt_pid'], d['euid'])")
[ "$WORKER_EUID" = "$LAB_UID" ] || fail "worker euid=$WORKER_EUID != $LAB_UID"
SRV_USER=$(ps -o user= -p $SRV_PID | tr -d ' ')
MNT_USER=$(ps -o user= -p $MNT_PID | tr -d ' ')
echo "zerofs users during load: srv=$SRV_USER mnt=$MNT_USER (expected $LAB_USER)"
[ "$SRV_USER" = "$LAB_USER" ] && [ "$MNT_USER" = "$LAB_USER" ] || fail "ZeroFS running as root! srv=$SRV_USER mnt=$MNT_USER"

echo "== 4b. Concurrent promote during load (must be refused rc=4)"
timeout 60 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p-conc.json 2>$W/p-conc.err
CONC_RC=$?
echo "concurrent_promote_rc=$CONC_RC; err=$(head -c 200 $W/p-conc.err)"
[ "$CONC_RC" = "4" ] || fail "concurrent promote should be refused with rc=4, got $CONC_RC"

echo "== 4c. SIGKILL migration + ZeroFS mid-load (before flush)"
sudo -n kill -9 $MIG1_PID $WORKER_PID $SRV_PID $MNT_PID 2>/dev/null || true
wait $MIG1_PID 2>/dev/null || true
fusermount3 -uz $W/w-kill1/zerofs/zerofs-mnt 2>/dev/null || true
owner

echo "== 4d. Promote after kill mid-load (must be refused rc=4: no half-written volume promoted)"
timeout 60 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p-half1.json 2>$W/p-half1.err
HALF1_RC=$?
echo "promote_after_kill1_rc=$HALF1_RC"
[ "$HALF1_RC" = "4" ] || fail "promote after kill1 should be rc=4, got $HALF1_RC"

echo "== 4e. --abort after kill mid-load -> ZFS remains authoritative, S3 promote still refused"
mig --dataset d1 --abort --execute --source-quiesced > $W/ab1.json 2>$W/ab1.err || { cat $W/ab1.json $W/ab1.err; fail "abort1"; }
owner
timeout 60 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p-ab1.json 2>$W/p-ab1.err
AB1_PROM_RC=$?
echo "promote_after_abort1_rc=$AB1_PROM_RC"
[ "$AB1_PROM_RC" = "4" ] || fail "promote after abort1 should be rc=4, got $AB1_PROM_RC"

echo "== 4f. Verify pre-forward-migration acknowledged S3 write exists in PITR after --abort"
timeout 60 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --json > $W/hist-ab1.json
python3 -c "import json; d=json.load(open('$W/hist-ab1.json')); e=d.get('entries') or d.get('history') or d; print('history after abort1:', [(x.get('txg'), x.get('epoch')) for x in e])"
timeout 60 $K history restore --config $W/cfg-s3.json --r2-config none --dataset d1 --at txg:3 --to $W/restored-txg3 --json >/dev/null || fail "restore txg 3"
PRE_FWD_CONTENT=$(cat $W/restored-txg3/pre-fwd-live-only.txt 2>&1)
echo "restored pre-fwd-live-only.txt from PITR txg:3: $PRE_FWD_CONTENT"
[ "$PRE_FWD_CONTENT" = "pre-forward-acked-not-in-pitr" ] || fail "pre-fwd write missing from PITR!"

echo "== 5. Case B: Kill BETWEEN load and cutover"
(sudo -n $PE env GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY GRAIL_CONFIG=$W/cfg-zfs.json   KS_MIGRATE_TEST_SIGNAL_DIR=$W/sig2 KS_MIGRATE_TEST_PAUSE=after_load   python3 $R/lib/grailctl_cli.py zfs-migrate --dataset d1 --to s3_zerofs --live-src $ZM   --work-dir $W/w-kill2 --execute --experimental --source-quiesced --target-owner host-a   > $W/m-kill2.json 2>$W/m-kill2.err) &
MIG2_PID=$!
for i in $(seq 1 300); do [ -f $W/sig2/after_load ] && break; sleep 0.1; done
[ -f $W/sig2/after_load ] || { tail -30 $W/m-kill2.err; fail "after_load marker never appeared"; }
AL_PID=$(python3 -c "import json; print(json.load(open('$W/sig2/after_load'))['pid'])")
sudo -n kill -9 $MIG2_PID $AL_PID 2>/dev/null || true
wait $MIG2_PID 2>/dev/null || true
owner
timeout 60 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>&1
HALF2_RC=$?
echo "promote_after_kill2_rc=$HALF2_RC"
[ "$HALF2_RC" = "4" ] || fail "promote after kill2 should be rc=4, got $HALF2_RC"
mig --dataset d1 --abort --execute --source-quiesced > $W/ab2.json 2>$W/ab2.err || fail "abort2"
owner
timeout 60 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>&1
AB2_PROM_RC=$?
echo "promote_after_abort2_rc=$AB2_PROM_RC"
[ "$AB2_PROM_RC" = "4" ] || fail "promote after abort2 should be rc=4, got $AB2_PROM_RC"

echo "== 6. Final retry after both aborts -> CUTOVER -> normal S3 promote"
(cd $W/s3 && sudo -n find . -type f | sort) > $W/keys-before-retry.txt
mig --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w-final --execute --experimental --source-quiesced --target-owner host-a > $W/m-final.json 2>$W/m-final.err || { tail -30 $W/m-final.err; fail "final retry"; }
python3 -c "import json; d=json.load(open('$W/m-final.json')); print({k:d.get(k) for k in ('ok','phase','points','retained_points','owner_after')}); assert d['ok'] and d['phase']=='CUTOVER'"
(cd $W/s3 && sudo -n find . -type f | sort) > $W/keys-after-retry.txt
MISSING=$(comm -23 $W/keys-before-retry.txt $W/keys-after-retry.txt | wc -l)
echo "S3 keys missing after retry: $MISSING"
[ "$MISSING" = "0" ] || fail "keys missing: $MISSING"

timeout 120 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json > $W/p-final.json 2>$W/p-final.err || { cat $W/p-final.err; fail "final promote"; }
PDIG=$(digest_user $M)
echo "ZFS digest:      $ZDIG"
echo "Promoted digest: $PDIG"
[ "$PDIG" = "$ZDIG" ] || fail "DIGEST MISMATCH!"
echo "DIGEST_MATCH=yes"
echo "marker=$(cat $M/marker.txt); from-zfs=$(cat $M/from-zfs.txt); root-only=$(cat $M/root-only.txt); owner=$(stat -c '%u:%g' $M/marker.txt)"
python3 -c "import sqlite3; c=sqlite3.connect('file:$M/app.db?mode=ro', uri=True); print('sqlite', c.execute('pragma integrity_check').fetchone()[0], c.execute('select count(*), max(x) from t').fetchone())"
timeout 60 $K history list --config $W/cfg-s3.json --r2-config none --dataset d1 --json | python3 -c "import json,sys; d=json.load(sys.stdin); e=d.get('entries') or d.get('history') or d; print('final history:', [(x.get('txg'), x.get('epoch')) for x in e])"
echo "ALL_HARDENING_CHECKS_PASSED=yes"

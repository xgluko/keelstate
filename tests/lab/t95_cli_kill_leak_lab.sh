#!/bin/bash
# Kill zfs-migrate (SIGKILL, and SIGTERM) while ZeroFS is loading, and check whether its zerofs processes survive.
set -u
R=/tmp/ks-rt95
W=$(mktemp -d /tmp/ks-rtw-XXXX)
POOL="ks_rtk_$$"
ZBIN=$HOME/rel012/bin/zerofs
mkdir -p $W/s3/kb $W/mnt-a $W/zmnt
PORT=$((20000 + RANDOM % 20000))
$HOME/rel012/bin/rclone serve s3 $W/s3 --addr 127.0.0.1:$PORT --auth-key demodemoaccess,demodemosecret > $W/rclone.log 2>&1 &
SP=$!
K="$R/bin/keelstate"
cleanup(){ timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1; sudo -n zpool destroy -f $POOL 2>/dev/null; kill $SP 2>/dev/null; pkill -f "zerofs.*ksmz" 2>/dev/null; }
trap cleanup EXIT
sleep 1.5
sudo -n truncate -s 2G $W/pool.img
sudo -n zpool create -f $POOL $W/pool.img
sudo -n zfs create -o canmount=off -o mountpoint=none $POOL/bots
export GRAIL_R2_ENDPOINT=http://127.0.0.1:$PORT GRAIL_R2_BUCKET=kb GRAIL_R2_PREFIX=p AWS_ACCESS_KEY_ID=demodemoaccess AWS_SECRET_ACCESS_KEY=demodemosecret
export PYTHONPATH=/tmp/ks-rt-py GRAIL_ALLOW_HTTP=1 ZEROFS_PASSWORD=lab-only-password GRAIL_ZEROFS_BIN=$ZBIN GRAIL_MASTER_KEY=lab-synthetic-master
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
timeout 180 $K promote --config $W/cfg-s3.json --r2-config none --dataset d1 --guard-mode rootless --json >/dev/null 2>&1; echo promote_rc=$?
M=$W/mnt-a/d1
echo v1 > $M/marker.txt
timeout 120 $K history snapshot --config $W/cfg-s3.json --r2-config none --dataset d1 --source $M --tier hot --json >/dev/null 2>&1
mkdir -p $W/live; cp -a $M/. $W/live/
timeout 120 $K unmount --config $W/cfg-s3.json --r2-config none --dataset d1 --json >/dev/null 2>&1
sudo -n $PE env GRAIL_CONFIG=$W/cfg-zfs.json GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY $K zfs-migrate --dataset d1 --to zfs --live-src $W/live --work-dir $W/w1 --execute --experimental --source-quiesced > /dev/null 2>$W/m1.err; echo m1_rc=$?
ZDS=$POOL/bots/d1; ZM=$(sudo -n zfs get -H -o value mountpoint $ZDS)
sudo -n dd if=/dev/urandom of=$ZM/big.bin bs=1M count=300 status=none
sudo -n chown -R $(id -u) $ZM
sudo -n zfs set readonly=on $ZDS
for SIG in TERM; do
  SD=$W/sig-$SIG; mkdir -p $SD
  (sudo -n $PE env GRAIL_CONFIG=$W/cfg-zfs.json GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY KS_MIGRATE_TEST_SIGNAL_DIR=$SD KS_MIGRATE_TEST_PAUSE=in_load \
     $K zfs-migrate --dataset d1 --to s3_zerofs --live-src $ZM --work-dir $W/w-$SIG --execute --experimental --source-quiesced --target-owner host-a > $W/k-$SIG.json 2>$W/k-$SIG.err) &
  for i in $(seq 1 120); do [ -f $SD/in_load ] && break; sleep 0.5; done
  [ -f $SD/in_load ] || { echo "marker missing"; tail -5 $W/k-$SIG.err; break; }
  MP=$(pgrep -f "^python3 .*zfs-migrate --dataset d1 --to s3_zerofs" | head -1); ps -o pid,ppid,user,args -p $MP | cut -c1-120
  echo "SIG$SIG: zerofs procs during load: $(pgrep -fc 'zerofs (run|mount).*ksmz' ) ; migrate pid $MP"
  pgrep -af 'zerofs' | grep ksmz | cut -c1-140
  sudo -n kill -$SIG $MP
  sleep 8
  echo "SIG$SIG: zerofs procs 8s after kill: $(pgrep -fc 'zerofs (run|mount).*ksmz')"
  pgrep -af 'zerofs' | grep ksmz | cut -c1-140
  echo "SIG$SIG: worker procs: $(pgrep -fc 'zerofs_loader.py --worker')"
  sudo -n $PE env GRAIL_CONFIG=$W/cfg-zfs.json GRAIL_MASTER_KEY=$GRAIL_MASTER_KEY $K zfs-migrate --dataset d1 --to s3_zerofs --abort --json > $W/ab-$SIG.json 2>$W/ab-$SIG.err; echo "abort_rc=$?"
  sudo -n zfs set readonly=on $ZDS 2>/dev/null
done

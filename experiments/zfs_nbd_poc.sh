#!/usr/bin/env bash
# Experimental proof of concept: zpool on a ZeroFS NBD export backed by R2.
# Uses kernel NBD + OpenZFS when available; otherwise falls back to nbdfuse + zfs-fuse.
# Credentials: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, ZEROFS_PASSWORD from the environment
# (for example via: pp run --env-file <refs> -- experiments/zfs_nbd_poc.sh). Nothing is printed.
# Only the canary bucket is allowed. The prefix is deleted at the end.
set -uo pipefail
umask 077

BUCKET="${ZFS_NBD_BUCKET:-grail-canary}"
ENDPOINT="${ZFS_NBD_ENDPOINT:?set ZFS_NBD_ENDPOINT to the R2 S3 endpoint}"
ZEROFS="${ZEROFS_BIN:-zerofs}"
if [ "$BUCKET" != "grail-canary" ]; then echo "refusing bucket $BUCKET: only grail-canary is allowed" >&2; exit 2; fi
: "${AWS_ACCESS_KEY_ID:?}" "${AWS_SECRET_ACCESS_KEY:?}" "${ZEROFS_PASSWORD:?}"

TS=$(date +%s)
PREFIX="zfs-nbd-poc-$TS"
POOL="znbd$TS"
SIZE="${ZFS_NBD_SIZE:-2G}"
# A surviving kernel can reuse acknowledged writes after a server restart.
SYNC_WRITES="${ZFS_NBD_SYNC_WRITES:-true}"
case "$SYNC_WRITES" in true|false) ;; *) echo "expected true or false" >&2; exit 2;; esac
WORK=$(mktemp -d /tmp/zfs-nbd-poc-run.XXXXXX)
mkdir -p "$WORK"/{cache,mnt,nbd}
echo "prefix=$PREFIX work=$WORK"

cat > "$WORK/zerofs.toml" <<EOF
[cache]
dir = "$WORK/cache"
disk_size_gb = 2.0
memory_size_gb = 0.5
[filesystem]
ignore_fsync = false
[lsm]
sync_writes = $SYNC_WRITES
[storage]
url = "s3://$BUCKET/$PREFIX/zs"
encryption_password = "${ZEROFS_PASSWORD}"
[servers.ninep]
unix_socket = "$WORK/9p.sock"
[servers.nbd]
unix_socket = "$WORK/nbd.sock"
[aws]
access_key_id = "${AWS_ACCESS_KEY_ID}"
secret_access_key = "${AWS_SECRET_ACCESS_KEY}"
endpoint = "$ENDPOINT"
default_region = "auto"
[telemetry]
enabled = false
EOF
chmod 600 "$WORK/zerofs.toml"

ZPOOL=(zpool); ZFS=(zfs)
if ! command -v zpool >/dev/null && [ -x /usr/sbin/zpool ]; then ZPOOL=(/usr/sbin/zpool); ZFS=(/usr/sbin/zfs); fi
SUDO=""; [ "$(id -u)" = 0 ] || SUDO="sudo -n"

cleanup() {
  "${ZPOOL[@]}" export "$POOL" 2>/dev/null || $SUDO "${ZPOOL[@]}" export "$POOL" 2>/dev/null
  if [ "${OWN_NBD:-}" = yes ]; then $SUDO nbd-client -d /dev/nbd0; fi
  fusermount3 -u "$WORK/nbd" 2>/dev/null
  fusermount3 -u "$WORK/mnt" 2>/dev/null
  [ -n "${ZPID:-}" ] && kill -TERM "$ZPID" 2>/dev/null
  sleep 3
  python3 - "$BUCKET" "$PREFIX" "$ENDPOINT" <<'PY'
import os, sys, hashlib, hmac, datetime, urllib.request, urllib.parse, xml.etree.ElementTree as ET
bucket, prefix, endpoint = sys.argv[1], sys.argv[2] + "/", sys.argv[3]
host = urllib.parse.urlsplit(endpoint).netloc
ak, sk = os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"]
def sign(k, m): return hmac.new(k, m.encode(), hashlib.sha256).digest()
def req(method, key="", query=""):
    now = datetime.datetime.now(datetime.timezone.utc)
    amz, ds = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    path = "/" + bucket + ("/" + urllib.parse.quote(key, safe="/-_.~") if key else "")
    ph = hashlib.sha256(b"").hexdigest()
    h = {"host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    ch = "".join(f"{k}:{h[k]}\n" for k in sorted(h)); sh = ";".join(sorted(h))
    cr = "\n".join([method, path, query, ch, sh, ph])
    scope = f"{ds}/auto/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(cr.encode()).hexdigest()])
    k = sign(sign(sign(sign(("AWS4" + sk).encode(), ds), "auto"), "s3"), "aws4_request")
    h["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={sh}, Signature={hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()}"
    r = urllib.request.Request(f"https://{host}{path}" + (f"?{query}" if query else ""), method=method, headers=h)
    with urllib.request.urlopen(r, timeout=60) as resp: return resp.read()
def keys():
    out, tok = [], None
    while True:
        q = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
        if tok: q["continuation-token"] = tok
        qs = "&".join(f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}" for k, v in sorted(q.items()))
        root = ET.fromstring(req("GET", "", qs))
        ns = root.tag.split("}")[0] + "}" if "}" in root.tag else ""
        out += [c.find(ns + "Key").text for c in root.findall(ns + "Contents")]
        t = root.find(ns + "IsTruncated")
        if t is not None and t.text == "true": tok = root.find(ns + "NextContinuationToken").text
        else: return out
for _ in range(3):
    ks = keys()
    for k in ks:
        if k.startswith(prefix):
            try: req("DELETE", k)
            except Exception: pass
    if not keys(): break
print("cleanup objects left:", len(keys()))
PY
  rm -f "$WORK/zerofs.toml"
}
trap cleanup EXIT

setsid "$ZEROFS" run -c "$WORK/zerofs.toml" > "$WORK/zerofs.log" 2>&1 < /dev/null &
ZPID=$!
for i in $(seq 1 60); do nbdinfo --size "nbd+unix:///?socket=$WORK/nbd.sock" >/dev/null 2>&1; [ -S "$WORK/nbd.sock" ] && break; sleep 1; done
"$ZEROFS" mount --access root "unix:$WORK/9p.sock" "$WORK/mnt" > "$WORK/mount.log" 2>&1 &
sleep 4
$SUDO truncate -s "$SIZE" "$WORK/mnt/.nbd/zvol0" || { echo "cannot create NBD export"; exit 1; }
nbdinfo "nbd+unix:///zvol0?socket=$WORK/nbd.sock" | grep -E 'export-size|can_flush|can_fua'

DEV=""
if $SUDO modprobe nbd 2>/dev/null && [ -b /dev/nbd0 ]; then
  $SUDO nbd-client -unix "$WORK/nbd.sock" -N zvol0 /dev/nbd0 || exit 1
  DEV=/dev/nbd0
  OWN_NBD=yes
  echo "device: kernel nbd $DEV"
else
  nbdfuse -o allow_other "$WORK/nbd/zvol0" "nbd+unix:///zvol0?socket=$WORK/nbd.sock" > "$WORK/nbdfuse.log" 2>&1 &
  sleep 3
  DEV="$WORK/nbd/zvol0"
  echo "device: nbdfuse file $DEV (kernel nbd unavailable)"
fi

$SUDO mkdir -p /run/lock/zfs 2>/dev/null
if ! $SUDO "${ZPOOL[@]}" list >/dev/null 2>&1 && [ -x /usr/sbin/zfs-fuse ]; then
  pgrep -x zfs-fuse >/dev/null || $SUDO /usr/sbin/zfs-fuse --no-kstat-mount
  sleep 2
fi
$SUDO "${ZPOOL[@]}" create -o failmode=wait "$POOL" "$DEV" || exit 1
$SUDO "${ZFS[@]}" create "$POOL/data" || exit 1
$SUDO dd if=/dev/urandom of="/$POOL/data/payload.bin" bs=1M count=16 status=none || exit 1
sync
SUM1=$($SUDO sha256sum "/$POOL/data/payload.bin" | cut -d' ' -f1) || exit 1
$SUDO "${ZFS[@]}" snapshot "$POOL/data@s1" || exit 1
$SUDO "${ZPOOL[@]}" export "$POOL" || exit 1
fusermount3 -u "$WORK/nbd" 2>/dev/null
if [ "$DEV" = /dev/nbd0 ]; then
  $SUDO nbd-client -d "$DEV" || exit 1
  OWN_NBD=no
fi
kill -9 "$ZPID"; sleep 2
setsid "$ZEROFS" run -c "$WORK/zerofs.toml" > "$WORK/zerofs2.log" 2>&1 < /dev/null &
ZPID=$!
for i in $(seq 1 60); do [ -S "$WORK/nbd.sock" ] && nbdinfo --size "nbd+unix:///zvol0?socket=$WORK/nbd.sock" >/dev/null 2>&1 && break; sleep 1; done
if [ "$DEV" = /dev/nbd0 ]; then
  $SUDO nbd-client -unix "$WORK/nbd.sock" -N zvol0 /dev/nbd0 || exit 1
  OWN_NBD=yes
else nbdfuse -o allow_other "$WORK/nbd/zvol0" "nbd+unix:///zvol0?socket=$WORK/nbd.sock" > "$WORK/nbdfuse.log" 2>&1 & sleep 3; fi
$SUDO "${ZPOOL[@]}" import -d "$(dirname "$DEV")" "$POOL" || exit 1
SUM2=$($SUDO sha256sum "/$POOL/data/payload.bin" | cut -d' ' -f1) || exit 1
$SUDO "${ZFS[@]}" list -t snapshot "$POOL/data@s1" >/dev/null || exit 1
echo "snapshot present"
if [ -n "$SUM1" ] && [ "$SUM1" = "$SUM2" ]; then echo "PASS sha256 $SUM2"; else echo "FAIL $SUM1 != $SUM2"; exit 1; fi

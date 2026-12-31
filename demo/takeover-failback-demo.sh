#!/usr/bin/env bash
# demo/takeover-failback-demo.sh — short, self-contained takeover/failback demo for Keelstate.
#
# Two simulated hosts ("host-a" = primary, "host-b" = standby) share one dataset stored in a
# local S3 server (rclone serve s3 by default; any S3 endpoint via DEMO_S3_ENDPOINT).
# Shows: promote on A, write + flush, takeover on B, stale writer on A fenced (rc=4),
# write on B, failback to A with B's data intact.
#
# Usage: demo/takeover-failback-demo.sh [--fast] [--keep]
#   --fast   no pauses between steps (for CI)
#   --keep   keep the temporary work directory
# Env: ZEROFS_BIN (default: bin/zerofs in the repo, or zerofs on PATH), RCLONE_BIN, DEMO_PAUSE (seconds, default 1.2)
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FAST=0; KEEP=0
for a in "$@"; do case "$a" in --fast) FAST=1 ;; --keep) KEEP=1 ;; *) echo "unknown arg $a" >&2; exit 2 ;; esac; done
PAUSE="${DEMO_PAUSE:-1.2}"; [[ $FAST == 1 ]] && PAUSE=0

RCLONE="${RCLONE_BIN:-$(command -v rclone || echo "$HOME/.local/bin/rclone")}"
if [[ -n "${ZEROFS_BIN:-}" ]]; then ZBIN="$ZEROFS_BIN"
elif [[ -x "$REPO/bin/zerofs" ]]; then ZBIN="$REPO/bin/zerofs"
elif [[ -x "$HOME/.local/share/keelstate/bin/zerofs" ]]; then ZBIN="$HOME/.local/share/keelstate/bin/zerofs"
else ZBIN="$(command -v zerofs || true)"; fi
[[ -x "$ZBIN" ]] || { echo "ZeroFS binary not found. Run scripts/install-keelstate.sh or set ZEROFS_BIN." >&2; exit 3; }
[[ -e /dev/fuse ]] || { echo "/dev/fuse is not available" >&2; exit 3; }

WORK="$(mktemp -d "${TMPDIR:-/tmp}/keelstate-demo.XXXXXX")"
RCLONE_PID=""
cleanup() {
  for h in a b; do
    [[ -f "$WORK/cfg-$h.json" ]] && "$REPO/bin/keelstate" unmount --config "$WORK/cfg-$h.json" --r2-config none --dataset demo-bot --json >/dev/null 2>&1 || true
  done
  [[ -n "$RCLONE_PID" ]] && kill "$RCLONE_PID" 2>/dev/null || true
  if [[ $KEEP == 1 ]]; then echo "(work dir kept: $WORK)"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT

# ---- pretty printing -------------------------------------------------------
if [[ -t 1 ]]; then B=$'\e[1m'; D=$'\e[2m'; G=$'\e[32m'; R=$'\e[31m'; C=$'\e[36m'; Y=$'\e[33m'; N=$'\e[0m'; else B=; D=; G=; R=; C=; Y=; N=; fi
say()  { printf '%s\n' "$*"; sleep "$PAUSE"; }
step() { printf '\n%s%s== %s%s\n' "$B" "$C" "$*" "$N"; sleep "$PAUSE"; }
show() { printf '%s$ %s%s\n' "$D" "$*" "$N"; sleep "$PAUSE"; }

free_port() { python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }

# ---- local S3 --------------------------------------------------------------
BUCKET=keelstate-demo
if [[ -n "${DEMO_S3_ENDPOINT:-}" ]]; then
  ENDPOINT="$DEMO_S3_ENDPOINT"; : "${AWS_ACCESS_KEY_ID:?set AWS_ACCESS_KEY_ID}"; : "${AWS_SECRET_ACCESS_KEY:?set AWS_SECRET_ACCESS_KEY}"
  REGION="${DEMO_S3_REGION:-auto}"; BUCKET="${DEMO_S3_BUCKET:-keelstate-demo}"
else
  [[ -x "$RCLONE" ]] || { echo "rclone not found (needed for the local S3 server); set RCLONE_BIN or DEMO_S3_ENDPOINT" >&2; exit 3; }
  PORT="$(free_port)"; ENDPOINT="http://127.0.0.1:$PORT"; REGION=us-east-1
  export AWS_ACCESS_KEY_ID=demodemoaccess AWS_SECRET_ACCESS_KEY=demodemosecret
  mkdir -p "$WORK/s3/$BUCKET"
  "$RCLONE" serve s3 "$WORK/s3" --addr "127.0.0.1:$PORT" --auth-key "$AWS_ACCESS_KEY_ID,$AWS_SECRET_ACCESS_KEY" >"$WORK/rclone.log" 2>&1 &
  RCLONE_PID=$!
  for _ in $(seq 50); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && break; sleep 0.1; done
fi
export GRAIL_R2_ENDPOINT="$ENDPOINT" GRAIL_R2_BUCKET="$BUCKET" GRAIL_R2_PREFIX="keelstate/demo" GRAIL_R2_REGION="$REGION"
export GRAIL_ALLOW_HTTP=1 ZEROFS_PASSWORD="${ZEROFS_PASSWORD:-demo-only-password}" GRAIL_ZEROFS_BIN="$ZBIN"

for h in a b; do
  cat > "$WORK/cfg-$h.json" <<EOF
{"schema_version":1,"host_id":"host-$h",
 "registry_dir":"$WORK/state-$h","runtime_dir":"$WORK/rt-$h","mount_root":"$WORK/mnt-$h",
 "zerofs_bin":"$ZBIN",
 "r2":{"endpoint":"$ENDPOINT","bucket":"$BUCKET","prefix":"keelstate/demo","region":"$REGION","allow_http":true}}
EOF
done

ctl() { local h="$1"; shift; "$REPO/bin/keelstate" "$@" --config "$WORK/cfg-$h.json" --r2-config none --dataset demo-bot; }
jget() { python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get(sys.argv[1], ""))' "$1"; }

printf '%s%sKeelstate: agent state on S3 with fenced takeover and failback%s\n' "$B" "$Y" "$N"
say "${D}storage: $ENDPOINT (bucket $BUCKET)   hosts: host-a (primary), host-b (standby)$N"

step "1. host-a takes ownership of dataset demo-bot"
show "host-a$ keelstate promote --dataset demo-bot"
OUT="$(ctl a promote --guard-mode rootless --json)"
EA="$(jget epoch <<<"$OUT")"; READY="$(jget time_to_ready_s <<<"$OUT")"
say "${G}ok$N  owner=host-a epoch=$EA  ready in ${READY}s  mount=$WORK/mnt-a/demo-bot"

step "2. the agent on host-a writes its state and flushes it to S3"
show "host-a$ echo 'memory: user prefers dark mode' > demo-bot/memory.txt && keelstate flush --dataset demo-bot"
echo 'memory: user prefers dark mode' > "$WORK/mnt-a/demo-bot/memory.txt"
echo 'sqlite-ish state' > "$WORK/mnt-a/demo-bot/state.db"
OUT="$(ctl a flush --json)"
say "${G}ok$N  confirmed epoch=$(jget confirmed_epoch <<<"$OUT") generation=$(jget confirmed_generation <<<"$OUT")"

step "3. host-a dies. host-b takes over the same dataset"
show "host-b$ keelstate promote --dataset demo-bot"
T0=$(date +%s.%N)
OUT="$(ctl b promote --guard-mode rootless --json)"
T1=$(date +%s.%N)
EB="$(jget epoch <<<"$OUT")"
say "${G}ok$N  owner=host-b epoch=$EA->$EB  takeover took $(python3 -c "print(f'{$T1-$T0:.2f}')")s"
show "host-b$ cat demo-bot/memory.txt"
say "   $(cat "$WORK/mnt-b/demo-bot/memory.txt")"

step "4. host-a comes back and tries to write: it is fenced"
show "host-a$ echo 'stale write' >> demo-bot/memory.txt && keelstate flush --dataset demo-bot"
echo 'stale write' >> "$WORK/mnt-a/demo-bot/memory.txt" 2>/dev/null || true
set +e
OUT="$(ctl a flush --json 2>"$WORK/flush-a.err")"; RC=$?
set -e
say "${R}rc=$RC$N  $(jget error <<<"$OUT")"
[[ $RC == 4 || $RC == 6 ]] || { echo "expected the stale writer to be fenced (rc=4 or rc=6), got rc=$RC" >&2; exit 1; }
show "host-b$ cat demo-bot/memory.txt"
say "   $(cat "$WORK/mnt-b/demo-bot/memory.txt")   ${D}(stale write not published)$N"
grep -q 'stale write' "$WORK/mnt-b/demo-bot/memory.txt" && { echo "stale write leaked" >&2; exit 1; }

step "5. the agent continues on host-b"
show "host-b$ echo 'note written on host-b' >> demo-bot/memory.txt && keelstate flush && keelstate unmount"
echo 'note written on host-b' >> "$WORK/mnt-b/demo-bot/memory.txt"
ctl b flush --json >/dev/null
ctl b unmount --json >/dev/null
say "${G}ok$N  host-b flushed and unmounted cleanly"

step "6. failback: host-a takes the dataset back"
show "host-a$ keelstate unmount; keelstate promote --dataset demo-bot"
ctl a unmount --json >/dev/null 2>&1 || true
OUT="$(ctl a promote --guard-mode rootless --json)"
EC="$(jget epoch <<<"$OUT")"
say "${G}ok$N  owner=host-a epoch=$EB->$EC"
show "host-a$ cat demo-bot/memory.txt"
sed 's/^/   /' "$WORK/mnt-a/demo-bot/memory.txt"
grep -q 'note written on host-b' "$WORK/mnt-a/demo-bot/memory.txt" || { echo "failback lost host-b data" >&2; exit 1; }
grep -q 'stale write' "$WORK/mnt-a/demo-bot/memory.txt" && { echo "stale write leaked after failback" >&2; exit 1; }

printf '\n%s%sDEMO PASS%s  epochs %s -> %s -> %s, stale write rejected, no data lost\n' "$B" "$G" "$N" "$EA" "$EB" "$EC"

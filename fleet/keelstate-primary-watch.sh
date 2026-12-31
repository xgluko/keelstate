#!/usr/bin/env bash
# keelstate-primary-watch.sh — External primary liveness check run from a standby host.
# ALERT ONLY: never triggers automatic takeover. 0 R2 ops.
# Hardened: no env E2BIG (temp file for tailscale status), no remote SSH injection,
# atomic mktemp state write with flock, fires alert even on state-write failure, timeouts everywhere.
set -euo pipefail

PRIMARY_IP="${GRAIL_PRIMARY_TS_IP:-${KEELSTATE_PRIMARY_TS_IP:-}}"
PRIMARY_USER="${GRAIL_PRIMARY_SSH_USER:-$(id -un)}"
PRIMARY_SSH_TARGET="${GRAIL_PRIMARY_SSH_TARGET:-}"
source "$(dirname "$(readlink -f "$0")")/keelstate-fleet-env.sh"
STATE_FILE="${GRAIL_LIVENESS_STATE_FILE:-$KEELSTATE_STATE_DIR/primary-liveness.json}"
PUSH_TO_PRIMARY="${GRAIL_PUSH_LIVENESS:-0}"
PRIMARY_SSH_KEY="${GRAIL_PRIMARY_SSH_KEY:-}"
PRIMARY_REMOTE_PATH="${GRAIL_PRIMARY_LIVENESS_PATH:-.local/state/keelstate/external-liveness.json}"
ALERT_CMD="${GRAIL_LIVENESS_ALERT_CMD:-}"
ALERT_AFTER="${GRAIL_LIVENESS_ALERT_AFTER:-2}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --state-file) STATE_FILE="${2:-$STATE_FILE}"; shift 2 ;;
    --push-to-primary) PUSH_TO_PRIMARY=1; shift ;;
    --no-push) PUSH_TO_PRIMARY=0; shift ;;
    --alert-cmd) ALERT_CMD="${2:-}"; shift 2 ;;
    --alert-after) ALERT_AFTER="${2:-2}"; shift 2 ;;
    --primary-ip) PRIMARY_IP="${2:-$PRIMARY_IP}"; shift 2 ;;
    *) echo "ERROR: unknown argument: $1" >&2; exit 2 ;;
  esac
done

if ! [[ "$ALERT_AFTER" =~ ^[0-9]+$ ]] || (( ALERT_AFTER < 1 )); then
  echo "ERROR: --alert-after must be a positive integer (got '$ALERT_AFTER')" >&2; exit 2
fi
if [[ -z "$PRIMARY_IP" && -z "$PRIMARY_SSH_TARGET" ]]; then
  echo "ERROR: set KEELSTATE_PRIMARY_TS_IP or --primary-ip to the primary host tailnet IP or name" >&2; exit 2
fi
if [[ -z "$PRIMARY_SSH_TARGET" ]]; then
  PRIMARY_SSH_TARGET="${PRIMARY_USER}@${PRIMARY_IP}"
fi
# Validate PRIMARY_REMOTE_PATH has no shell metacharacters
if ! [[ "$PRIMARY_REMOTE_PATH" =~ ^[A-Za-z0-9._/-]+$ ]]; then
  echo "ERROR: unsafe PRIMARY_REMOTE_PATH: $PRIMARY_REMOTE_PATH" >&2; exit 2
fi

TS_BIN="${TAILSCALE_BIN:-$(command -v tailscale || true)}"
TS_SOCK="${TAILSCALE_SOCK:-}"
for cand in "$TS_SOCK" /var/run/tailscale/tailscaled.sock; do
  [[ -n "$cand" && -S "$cand" ]] && { TS_SOCK="$cand"; break; }
done
if [[ -z "$TS_BIN" || ! -x "$TS_BIN" ]]; then echo "ERROR: tailscale CLI not found (set TAILSCALE_BIN)" >&2; exit 2; fi

TS_ARGS=()
[[ -n "$TS_SOCK" && -S "$TS_SOCK" ]] && TS_ARGS+=(--socket="$TS_SOCK")

TMP_STATUS=$(mktemp)
trap 'rm -f "$TMP_STATUS"' EXIT

set +e
PING_OUT=$(timeout 12 "$TS_BIN" "${TS_ARGS[@]}" ping -c 1 --until-direct=false --timeout 8s "$PRIMARY_IP" 2>&1)
PING_RC=$?
timeout 12 "$TS_BIN" "${TS_ARGS[@]}" status --json >"$TMP_STATUS" 2>/dev/null
STATUS_RC=$?
set -e

OUT_JSON=$(python3 - "$PRIMARY_IP" "$PING_RC" "$PING_OUT" "$STATUS_RC" "$TMP_STATUS" "$STATE_FILE" <<'PY'
import fcntl, json, os, re, socket, sys, tempfile, time
from pathlib import Path

ip, prc, pout, src, status_file, state_file = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), sys.argv[5], sys.argv[6]
peer_online = False
peer_hostname = None
try:
    raw_status = Path(status_file).read_text(encoding="utf-8", errors="replace") if src == 0 else ""
    st = json.loads(raw_status) if raw_status.strip() else {}
    for p in (st.get("Peer") or {}).values():
        if ip in (p.get("TailscaleIPs") or []):
            peer_online = bool(p.get("Online"))
            peer_hostname = p.get("HostName")
            break
except Exception:
    pass

pong_ok = (prc == 0) and ("pong from" in pout.lower())
m = re.search(r"in\s+([0-9.]+\s*m?s)", pout)
rtt = m.group(1) if m else None

alerts = []
if not peer_online:
    alerts.append("primary_tailscale_offline")
if not pong_ok:
    alerts.append("primary_tailscale_ping_failed")

ok = len(alerts) == 0
now_ts = time.time()
now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

sp = Path(state_file)
state_err = None
prev = {}
lock_f = None
try:
    sp.parent.mkdir(parents=True, exist_ok=True)
    lock_f = open(str(sp) + ".lock", "w")
    fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
    if sp.is_file():
        try:
            prev = json.loads(sp.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
except Exception as e:
    state_err = str(e)

consec_fail = 0 if ok else (int(prev.get("consecutive_failures") or 0) + 1)
last_ok_ts = now_ts if ok else prev.get("last_ok_ts")
last_ok_at = now_iso if ok else prev.get("last_ok_at")

out = {
    "ok": ok,
    "mode": "alert_only_no_auto_takeover",
    "r2_ops": 0,
    "watcher_host": socket.gethostname(),
    "checked_at": now_iso,
    "checked_ts": now_ts,
    "primary_ip": ip,
    "primary_hostname": peer_hostname,
    "tailscale_online": peer_online,
    "tailscale_ping_ok": pong_ok,
    "tailscale_rtt": rtt,
    "consecutive_failures": consec_fail,
    "last_ok_at": last_ok_at,
    "last_ok_ts": last_ok_ts,
    "alerts": alerts,
}

if state_err is None:
    try:
        fd, tmp_name = tempfile.mkstemp(prefix=".liveness.", suffix=".tmp", dir=str(sp.parent))
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, sp)
    except Exception as e:
        state_err = str(e)
if lock_f:
    try:
        lock_f.close()
    except Exception:
        pass
if state_err:
    out["state_write_error"] = state_err

print(json.dumps(out, ensure_ascii=False))
PY
)

echo "$OUT_JSON"

IS_OK=$(printf '%s' "$OUT_JSON" | python3 -c 'import json,sys; print(1 if json.load(sys.stdin).get("ok") else 0)')
CONSEC=$(printf '%s' "$OUT_JSON" | python3 -c 'import json,sys; print(int(json.load(sys.stdin).get("consecutive_failures") or 0))')
HAS_STATE_ERR=$(printf '%s' "$OUT_JSON" | python3 -c 'import json,sys; print(1 if json.load(sys.stdin).get("state_write_error") else 0)')

if [[ "$IS_OK" == 1 && "$PUSH_TO_PRIMARY" == 1 ]]; then
  SSH_ARGS=(-o ConnectTimeout=8 -o BatchMode=yes)
  [[ -n "$PRIMARY_SSH_KEY" && -f "$PRIMARY_SSH_KEY" ]] && SSH_ARGS+=(-i "$PRIMARY_SSH_KEY")
  if [[ -n "$TS_SOCK" && -S "$TS_SOCK" ]]; then
    SSH_ARGS+=(-o "ProxyCommand="$TS_BIN" --socket="$TS_SOCK" nc %h %p")
  fi
  if ! printf '%s\n' "$OUT_JSON" | timeout 15 ssh "${SSH_ARGS[@]}" "$PRIMARY_SSH_TARGET" "python3 -c 'import os,sys,pathlib;d=sys.stdin.read();assert d.strip();p=pathlib.Path(sys.argv[1]);p.parent.mkdir(parents=True,exist_ok=True);t=p.with_name(p.name+chr(46)+chr(116)+chr(109)+chr(112));t.write_text(d);os.replace(t,p)' $PRIMARY_REMOTE_PATH" >&2; then
    echo "WARN: push external-liveness to $PRIMARY_SSH_TARGET:$PRIMARY_REMOTE_PATH failed" >&2
  fi
fi

# Fire alert if consecutive_failures >= ALERT_AFTER OR if state_write_error occurred during a failure (never silently suppress!)
if [[ "$IS_OK" == 0 && -n "$ALERT_CMD" ]] && (( CONSEC >= ALERT_AFTER || HAS_STATE_ERR == 1 )); then
  printf '%s\n' "$OUT_JSON" | timeout 15 bash -c "$ALERT_CMD" >&2 || true
fi

[[ "$IS_OK" == 1 ]] && exit 0 || exit 1

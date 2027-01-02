#!/usr/bin/env bash
# keelstate-sync-daemon.sh — start/stop/status/ensure-running/resume/supervise the prod sync daemon.
# Single instance enforced via flock (both launcher lock and python state lock).
set -euo pipefail
# Paths are configurable; see keelstate-fleet-env.sh.
source "$(dirname "$(readlink -f "$0")")/keelstate-fleet-env.sh"
STATE_DIR="$KEELSTATE_STATE_DIR"
MANIFEST="$KEELSTATE_MANIFEST"
CONFIG="$KEELSTATE_CONFIG"
CTL="$KEELSTATE_CTL"
TARGET_ROOT="${KEELSTATE_TARGET_ROOT:-}"
IMPORT_ROOT="$KEELSTATE_IMPORT_DIR"
WATCH="$KEELSTATE_FLEET_DIR/keelstate-watch-sync.py"
PIDF=$STATE_DIR/watch-sync.pid
SUPF=$STATE_DIR/watch-sync-supervisor.pid
START_LOCK=$STATE_DIR/watch-sync-start.lock
LOG=$STATE_DIR/watch-sync.log
RESUME_REQ=$STATE_DIR/resume-requests.json

# Optional tuning file: a bash snippet that appends flags to DAEMON_EXTRA (for example priority datasets).
DAEMON_EXTRA=()
[[ -f "$KEELSTATE_CONFIG_DIR/daemon-flags.sh" ]] && source "$KEELSTATE_CONFIG_DIR/daemon-flags.sh"

DAEMON=(python3 "$WATCH"
  --manifest "$MANIFEST"
  --config "$CONFIG"
  --grailctl "$CTL"
  --state-file "$STATE_DIR/watch-sync.json"
  --debounce-secs "${KEELSTATE_DEBOUNCE_SECS:-90}"
  --max-dirty-age-secs "${KEELSTATE_MAX_DIRTY_AGE_SECS:-300}"
  --min-sync-interval-secs "${KEELSTATE_MIN_SYNC_INTERVAL_SECS:-300}"
  --idle-unmount-secs "${KEELSTATE_IDLE_UNMOUNT_SECS:-600}"
  --max-hot-mounts "${KEELSTATE_MAX_HOT_MOUNTS:-2}"
  --poll-secs "${KEELSTATE_POLL_SECS:-20}"
  --abort-class-a "${KEELSTATE_ABORT_CLASS_A:-680000}"
  --hard-class-a "${KEELSTATE_HARD_CLASS_A:-900000}"
  --soft-class-b "${KEELSTATE_SOFT_CLASS_B:-7000000}"
  --hard-class-b "${KEELSTATE_HARD_CLASS_B:-9500000}"
  --aggregate-interval-secs 3600
  --promote-profile "${KEELSTATE_PROMOTE_PROFILE:-mirror}"
  --cheap-flags
  --scrub-interval-secs "${KEELSTATE_SCRUB_INTERVAL_SECS:-86400}" --scrub-hash-max "${KEELSTATE_SCRUB_HASH_MAX:-50}"
  --mode watch
  "${DAEMON_EXTRA[@]}")
if [[ -z "$TARGET_ROOT" && -f "$CONFIG" ]]; then
  TARGET_ROOT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("mount_root") or "")' "$CONFIG" 2>/dev/null || true)"
fi
if [[ -z "$TARGET_ROOT" ]]; then
  echo "FAIL: set KEELSTATE_TARGET_ROOT or mount_root in $CONFIG" >&2
  [[ "${1:-status}" == status ]] || exit 1
fi
DAEMON+=(--target-root "$TARGET_ROOT")

mkdir -p "$STATE_DIR"
running() { [[ -f "$1" ]] && kill -0 "$(cat "$1")" 2>/dev/null; }
daemon_pids() { pgrep -f "$WATCH.*--mode watch" || true; }

do_start() {
  exec 8>"$START_LOCK"
  flock -x 8
  if [[ -n "$(daemon_pids)" ]] && running "$SUPF"; then
    echo "already running: supervisor=$(cat "$SUPF") daemon=$(daemon_pids | tr '\n' ' ')"
    return 0
  fi
  # Fail-safe prechecks before starting
  if [[ ! -x "$CTL" || ! -f "$CONFIG" || ! -f "$MANIFEST" ]]; then
    echo "FAIL: keelstate CLI ($CTL), config ($CONFIG) or manifest ($MANIFEST) missing" >&2
    return 1
  fi
  if [[ -n "$(daemon_pids)" ]] && ! running "$SUPF"; then
    echo "already running (unsupervised): daemon=$(daemon_pids | tr '\n' ' ')"
    return 0
  fi
  setsid -f nohup "$0" supervise >>"$LOG" 2>&1 </dev/null 8>&-
  sleep 2
  if [[ -n "$(daemon_pids)" ]] && running "$SUPF"; then
    echo "started: supervisor=$(cat "$SUPF") daemon=$(daemon_pids | tr '\n' ' ')"
    return 0
  fi
  echo "FAIL: daemon did not come up (see $LOG)" >&2
  return 1
}

case "${1:-status}" in
  start|ensure-running)
    do_start
    ;;
  supervise)
    echo $$ > "$SUPF"
    trap 'for p in $(daemon_pids); do kill -TERM "$p" 2>/dev/null || true; done; rm -f "$SUPF"; exit 0' TERM INT
    while true; do
      if [[ -z "$(daemon_pids)" ]]; then
        "${DAEMON[@]}" >>"$LOG" 2>&1 </dev/null &
        echo $! > "$PIDF"
        echo "$(date '+%F %T') supervisor: started daemon pid=$!" >> "$LOG"
      fi
      sleep 30 & wait $! || true
    done
    ;;
  stop)
    if running "$SUPF"; then kill -TERM "$(cat "$SUPF")" 2>/dev/null || true; fi
    for p in $(daemon_pids); do kill -TERM "$p" 2>/dev/null || true; done
    sleep 2
    rm -f "$SUPF"
    echo "stopped; remaining: $(daemon_pids | tr '\n' ' ')"
    ;;
  restart)
    "$0" stop
    "$0" start
    ;;
  resume)
    DS="${2:-}"
    CONFIRM="${3:-}"
    if [[ -z "$DS" ]]; then echo "usage: $0 resume <dataset_id> [--confirm-merged]" >&2; exit 2; fi
    # Require a single path component, as the storage engine does.
    case "$DS" in
      .|..|*/*|*\\*)
        echo "ERROR: invalid dataset name: $DS" >&2; exit 2 ;;
    esac
    if [[ "$DS" == *[[:cntrl:]]* ]]; then
      echo "ERROR: invalid dataset name: $DS" >&2; exit 2
    fi
    STAGE_DIR="$IMPORT_ROOT/$DS"
    if [[ -d "$STAGE_DIR" ]] && [[ "$CONFIRM" != "--confirm-merged" ]]; then
      UNACK=$(find "$STAGE_DIR" -mindepth 1 -maxdepth 1 -type d ! -exec test -f '{}/.merged-ack' \; -print | head -n 1)
      if [[ -n "$UNACK" ]]; then
        echo "REFUSE RESUME: unacknowledged standby pull-back exists at $UNACK" >&2
        echo "Review/merge changes first, then pass: $0 resume $DS --confirm-merged" >&2
        exit 8
      fi
    fi
    if [[ -d "$STAGE_DIR" && "$CONFIRM" == "--confirm-merged" ]]; then
      find "$STAGE_DIR" -mindepth 1 -maxdepth 1 -type d -exec touch '{}/.merged-ack' \;
    fi
    python3 - "$DS" "$RESUME_REQ" "$STATE_DIR/watch-sync.json" "$(daemon_pids)" <<'PY'
import json, os, sys
ds, req_p, st_p, pids = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4].strip()
if pids:
    cur = []
    if os.path.exists(req_p):
        try: cur = json.load(open(req_p))
        except Exception: cur = []
    if ds not in cur:
        cur.append(ds)
    tmp = req_p + ".tmp"
    with open(tmp, "w") as f: json.dump(cur, f)
    os.replace(tmp, req_p)
    print(json.dumps({"ok": True, "queued_live_resume": ds}))
else:
    st = json.load(open(st_p))
    d = st.setdefault("datasets", {}).setdefault(ds, {})
    d.pop("paused_reason", None)
    d["resume_accept_epoch"] = True
    # A new operator resume supersedes an epoch reconciled by an earlier resume.
    d.pop("resume_epoch", None)
    d.pop("resume_reconcile_pending", None)
    d.pop("next_retry_ts", None)
    d["failures"] = 0
    tmp = st_p + ".tmp"
    with open(tmp, "w") as f: json.dump(st, f, indent=2)
    os.replace(tmp, st_p)
    print(json.dumps({"ok": True, "updated_offline_state": ds}))
PY
    ;;
  status)
    if running "$SUPF"; then echo "supervisor=$(cat "$SUPF")"; else echo "supervisor=none"; fi
    echo "daemon_pids=$(daemon_pids | tr '\n' ' ')"
    if [[ -n "$(daemon_pids)" ]] && running "$SUPF"; then exit 0; else exit 1; fi
    ;;
  *) echo "usage: $0 start|stop|restart|ensure-running|resume <ds>|status|supervise" >&2; exit 2 ;;
esac

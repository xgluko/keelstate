#!/usr/bin/env bash
# keelstate-standby.sh — one-command prod takeover / release (failback) / status / verify for standby hosts.
# Supports single dataset, comma-separated list, multiple positional datasets, or 'all'.
# Usage:
#   keelstate-standby.sh status   <ds1[,ds2...]|ds1 ds2...|all>
#   keelstate-standby.sh takeover <ds1[,ds2...]|ds1 ds2...|all> [--planned] [--full-verify] [--parallel N]
#   keelstate-standby.sh release  <ds1[,ds2...]|ds1 ds2...|all>
#   keelstate-standby.sh failback <ds1[,ds2...]|ds1 ds2...|all>
#   keelstate-standby.sh verify   <ds1[,ds2...]|ds1 ds2...|all> [--full-verify]
# Credentials come from the environment (GRAIL_BUNDLE, or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY
# plus the dataset password). Paths are configurable; see keelstate-fleet-env.sh.
# Standbys always use sync_profile "default" (never mirror).
set -euo pipefail

ACTION="${1:-}"
shift || true
if [[ -z "$ACTION" || $# -eq 0 ]]; then sed -n 2,11p "$0"; exit 2; fi

PLANNED=0
FULL_VERIFY=0
PARALLEL=1
MAX_MOUNTS_ARG=""
TARGETS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --planned) PLANNED=1; shift ;;
    --full-verify) FULL_VERIFY=1; shift ;;
    --fast) FULL_VERIFY=0; shift ;;
    --parallel) PARALLEL="${2:-1}"; shift 2 ;;
    --max-mounts) MAX_MOUNTS_ARG="${2:-}"; shift 2 ;;
    *)
      IFS=',' read -ra parts <<< "$1"
      for p in "${parts[@]}"; do
        [[ -n "$p" ]] && TARGETS+=("$p")
      done
      shift ;;
  esac
done
if [[ ${#TARGETS[@]} -eq 0 ]]; then sed -n 2,11p "$0"; exit 2; fi

source "$(dirname "$(readlink -f "$0")")/keelstate-fleet-env.sh"
CFG="$KEELSTATE_CONFIG"
MANIFEST="$KEELSTATE_MANIFEST"
CTL="$KEELSTATE_CTL"
HOST="$(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1])).get("host_id") or "standby")
except Exception: print("standby")' "$CFG")"
STATE_DIR="$KEELSTATE_STATE_DIR"

if [[ ! -f "$CFG" ]]; then echo "ERROR: standby config not found: $CFG (set KEELSTATE_CONFIG)" >&2; exit 2; fi
if [[ -z "${GRAIL_BUNDLE:-}${AWS_ACCESS_KEY_ID:-}" ]]; then
  echo "ERROR: no credentials in the environment (set GRAIL_BUNDLE or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY)" >&2
  exit 3
fi

ctl() { "$CTL" "$@"; }

ctl_retry_transient() {
  local max_try=3 attempt=1 rc=0 out="" reason=""
  while (( attempt <= max_try )); do
    set +e
    out=$(ctl "$@")
    rc=$?
    set -e
    if (( rc == 0 )); then echo "$out"; return 0; fi
    reason=$(printf '%s' "$out" | python3 -c 'import json,sys
try: d=json.load(sys.stdin); print(d.get("reason") or d.get("error") or "")
except Exception: print("")')
    if (( rc == 5 )) && [[ "$reason" == *"corrupt_usage_ledger"* ]]; then
      echo "$out"; echo "ERROR: corrupt_usage_ledger (rc=5) — fail closed, inspect r2_usage.json" >&2; return 5
    fi
    if (( rc == 5 )) && [[ "$reason" == *"owner_check_failed"* || "$reason" == *"ro_password_check_failed"* ]]; then
      echo "WARN: transient S3 error ($reason, rc=5), retry $attempt/$max_try..." >&2
      sleep 3; attempt=$((attempt+1)); continue
    fi
    echo "$out"; return "$rc"
  done
  echo "$out"; return "$rc"
}

ctl_unmount_safe() {
  local ds="$1" max_try=3 attempt=1 rc=0 out="" reason=""
  while (( attempt <= max_try )); do
    set +e
    out=$(ctl unmount --config "$CFG" --dataset "$ds" --json)
    rc=$?
    set -e
    if (( rc == 0 )); then echo "$out"; return 0; fi
    reason=$(printf '%s' "$out" | python3 -c 'import json,sys
try: d=json.load(sys.stdin); print(d.get("reason") or d.get("error") or "")
except Exception: print("")')
    if (( rc == 5 )) && [[ "$reason" == *"unmount_flush_failed"* ]]; then
      echo "WARN: unmount_flush_failed for $ds (server kept alive, NO --force), retry $attempt/$max_try..." >&2
      sleep 3; attempt=$((attempt+1)); continue
    fi
    echo "$out"; return "$rc"
  done
  echo "$out"; return "$rc"
}

expand_datasets() {
  if [[ "${TARGETS[0]}" == all ]]; then
    python3 -c 'import json,sys; print("\n".join(d["dataset_id"] for d in json.load(open(sys.argv[1]))["datasets"] if not d.get("retired")))' "$MANIFEST"
  else
    printf '%s\n' "${TARGETS[@]}"
  fi
}

KIT_MOUNT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["mount_root"])' "$CFG")
data_dir() {
  local d="$KIT_MOUNT/$1"
  if [[ -L "$d" ]]; then readlink -f "$d"; else echo "$d/data"; fi
}

verify_replica() {
  local ds="$1" root; root=$(data_dir "$ds")
  python3 - "$ds" "$root" "$FULL_VERIFY" <<'PY'
import hashlib, json, os, sqlite3, sys
ds, root, full_v = sys.argv[1], sys.argv[2], int(sys.argv[3]) == 1
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()
ptr = json.load(open(os.path.join(root, ".grail-current.json")))
rec = json.load(open(os.path.join(root, ".grail-receipt.json")))
bad = 0
db_hash_bad = 0
if not ptr.get("generation_id") or not rec.get("generation_id") or ptr.get("generation_id") != rec.get("generation_id"):
    bad += 1
if ptr.get("dataset_id") != ds or rec.get("dataset_id") != ds:
    bad += 1
cur = os.path.join(root, "current")
files = rec.get("files", [])
for f in files:
    p = os.path.join(cur, f["rel_path"])
    if not os.path.exists(p):
        bad += 1; continue
    if full_v:
        if not f.get("sha256") or sha(p) != f["sha256"]:
            bad += 1
    else:
        if f.get("size_bytes") is not None and os.path.getsize(p) != f["size_bytes"]:
            bad += 1
dbs = rec.get("sqlite_dbs", [])
db_ok = 0
for d in dbs:
    p = os.path.join(cur, d["rel_path"])
    if not os.path.exists(p):
        bad += 1; continue
    if full_v:
        if not d.get("sha256") or sha(p) != d["sha256"]:
            bad += 1
            db_hash_bad += 1
            continue
    try:
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        res = c.execute("PRAGMA integrity_check").fetchone()[0]
        c.close()
        if res == "ok": db_ok += 1
        else: bad += 1
    except Exception:
        bad += 1
out = {
    "dataset": ds,
    "generation_id": rec.get("generation_id"),
    "verify_mode": "full_sha256" if full_v else "fast_size_and_sqlite",
    "files": len(files),
    "sqlite_ok": db_ok,
    "sqlite_total": len(dbs),
    "sqlite_hash_mismatches": db_hash_bad,
    "problems": bad,
    "data_path": root,
}
print(json.dumps(out))
sys.exit(0 if bad == 0 else 1)
PY
}

run_one() {
  local ds="$1"
  case "$ACTION" in
    status)
      ctl_retry_transient status --config "$CFG" --dataset "$ds" --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(json.dumps({k:d.get(k) for k in ("dataset","r2_owner","r2_epoch","mounted","mount_state","fenced","r2_ok")}))'
      ;;
    takeover)
      if (( PLANNED )); then
        local st ep out
        st=$(ctl_retry_transient status --config "$CFG" --dataset "$ds" --json) || { echo "$st"; return 1; }
        ep=$(printf '%s' "$st" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("r2_epoch") or "")')
        [[ -n "$ep" ]] || { echo "ERROR: cannot determine r2_epoch for $ds" >&2; return 1; }
        out=$(ctl_retry_transient promote --config "$CFG" --dataset "$ds" --profile default --expect-epoch "$ep" --json) || { echo "$out"; return 1; }
      else
        local out
        out=$(ctl_retry_transient promote --config "$CFG" --dataset "$ds" --profile default --json) || { echo "$out"; return 1; }
      fi
      echo "$out" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(json.dumps({k:d.get(k) for k in ("dataset","host_id","epoch","data_path","time_to_ready_s")}))'
      if ! verify_replica "$ds"; then
        echo "{\"dataset\":\"$ds\",\"ownership_warning\":\"standby_holds_r2_ownership_after_verify_failure\",\"host\":\"$HOST\",\"next_step\":\"inspect or run release\"}" >&2
        return 1
      fi
      ;;
    release|failback)
      local fout frc uout
      set +e
      fout=$(ctl flush --config "$CFG" --dataset "$ds" --json)
      frc=$?
      set -e
      if (( frc == 4 )); then
        echo "$fout"
        echo "ERROR: fenced_after_flush (rc=4) for $ds — another host took ownership during flush!" >&2
        return 1
      elif (( frc == 6 )) && [[ "$fout" == *"not_mounted"* ]]; then
        echo "$fout"
        echo "ERROR: fenced_after_flush (rc=6 not_mounted) for $ds — stale writer flush is fenced, not success" >&2
        return 6
      elif (( frc != 0 )); then
        echo "WARN: flush returned rc=$frc for $ds, proceeding to safe unmount (no --force)..." >&2
      fi
      uout=$(ctl_unmount_safe "$ds") || { echo "$uout"; return 1; }
      echo "$uout" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(json.dumps({k:d.get(k) for k in ("dataset","unmounted","flushed","epoch")}))'
      if [[ "$ACTION" == failback ]]; then
        echo "NEXT ON PRIMARY:" >&2
        echo "  1) Safe pull-back: $KEELSTATE_FLEET_DIR/keelstate-failover.sh pull-back --config <primary-config> --dataset $ds" >&2
        echo "  2) 3-way merge-back (dry-run): $KEELSTATE_FLEET_DIR/keelstate-merge-back.py --dataset $ds --stage-dir <stage_dir>" >&2
        echo "  3) Resume daemon: $KEELSTATE_FLEET_DIR/keelstate-sync-daemon.sh resume $ds --confirm-merged" >&2
      fi
      ;;
    verify)
      verify_replica "$ds"
      ;;
    *) echo "unknown action $ACTION" >&2; return 2 ;;
  esac
}

EXP_RAW=$(expand_datasets) || { echo "ERROR: failed to expand datasets from $MANIFEST" >&2; exit 2; }
DS_LIST=()
declare -A _SEEN_DS=()
while IFS= read -r _d; do
  [[ -z "$_d" ]] && continue
  if ! [[ "$_d" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ERROR: invalid dataset name: $_d" >&2; exit 2
  fi
  if [[ -z "${_SEEN_DS[$_d]:-}" ]]; then
    _SEEN_DS[$_d]=1
    DS_LIST+=("$_d")
  fi
done <<< "$EXP_RAW"
if (( ${#DS_LIST[@]} == 0 )); then
  echo "ERROR: no active datasets selected" >&2; exit 2
fi

# Enforce standby mount limit (admission.max_mounts in the config, default 10, or --max-mounts N) under cross-process flock
if [[ "$ACTION" == takeover ]]; then
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/standby-takeover.lock"
  flock -w 30 -x 9 || { echo '{"ok":false,"error":"takeover_lock_timeout"}'; exit 2; }
  MAX_MOUNTS="$MAX_MOUNTS_ARG"
  if [[ -z "$MAX_MOUNTS" ]]; then
    MAX_MOUNTS=$(python3 - "$CFG" "$HOST" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1]))
host = sys.argv[2]
adm = cfg.get("admission") or {}
default_max = 10
print(int(adm.get("max_mounts") or default_max))
PY
)
  fi
  python3 - "$KIT_MOUNT" "$MAX_MOUNTS" "$HOST" "${DS_LIST[@]}" <<'PY'
import json, os, sys
raw_kit, max_m, host, targets = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4:]
kit_mount = os.path.realpath(raw_kit).rstrip("/") + "/"
# Also map resolved symlink targets inside KIT_MOUNT back to dataset names
sym_targets = {}
if os.path.isdir(raw_kit):
    for entry in os.listdir(raw_kit):
        p = os.path.join(raw_kit, entry)
        if os.path.islink(p):
            sym_targets[os.path.realpath(p).rstrip("/")] = entry

mounted = set()
try:
    with open("/proc/self/mountinfo", "r", encoding="utf-8") as f:
        for line in f:
            parts = line.strip().split(" - ")
            if len(parts) != 2: continue
            left, right = parts[0].split(), parts[1].split()
            if len(left) >= 5 and right and (right[0].startswith("fuse") or "zerofs" in right[0].lower()):
                mp = left[4].replace("\\040", " ").rstrip("/")
                if mp.startswith(kit_mount):
                    mounted.add(mp[len(kit_mount):].split("/", 1)[0])
                else:
                    for sp, dname in sym_targets.items():
                        if mp == sp or sp.startswith(mp + "/") or mp.startswith(sp + "/"):
                            mounted.add(dname)
except OSError as e:
    print(json.dumps({"ok": False, "error": f"mountinfo_unreadable:{e}"}))
    sys.exit(2)

uniq_targets = list(dict.fromkeys(targets))
new_needed = [d for d in uniq_targets if d not in mounted]
total_would = len(mounted) + len(new_needed)
if total_would > max_m:
    print(json.dumps({
        "ok": False,
        "error": "mount_limit_exceeded",
        "host": host,
        "max_mounts": max_m,
        "currently_mounted": sorted(mounted),
        "requested_new": new_needed,
        "total_would_be": total_would,
    }))
    sys.exit(2)
PY
fi

T_START=$(date +%s.%N)
RC_ALL=0
OK_LIST=()
FAIL_LIST=()

if (( PARALLEL > 1 && ${#DS_LIST[@]} > 1 )); then
  TMPD=$(mktemp -d)
  trap 'rm -rf "$TMPD"' EXIT
  active=0
  for ds in "${DS_LIST[@]}"; do
    (
      if run_one "$ds" >"$TMPD/$ds.out" 2>"$TMPD/$ds.err"; then echo 0 >"$TMPD/$ds.rc"; else echo 1 >"$TMPD/$ds.rc"; fi
    ) &
    active=$((active + 1))
    if (( active >= PARALLEL )); then
      wait -n || true
      active=$((active - 1))
    fi
  done
  wait || true
  for ds in "${DS_LIST[@]}"; do
    cat "$TMPD/$ds.out"
    [[ -s "$TMPD/$ds.err" ]] && cat "$TMPD/$ds.err" >&2
    if [[ "$(cat "$TMPD/$ds.rc" 2>/dev/null || echo 1)" == 0 ]]; then OK_LIST+=("$ds"); else FAIL_LIST+=("$ds"); RC_ALL=1; fi
  done
else
  for ds in "${DS_LIST[@]}"; do
    if run_one "$ds"; then OK_LIST+=("$ds"); else FAIL_LIST+=("$ds"); RC_ALL=1; fi
  done
fi

if (( ${#DS_LIST[@]} > 1 )); then
  T_END=$(date +%s.%N)
  python3 - "$ACTION" "$T_START" "$T_END" "${OK_LIST[*]:-}" "${FAIL_LIST[*]:-}" <<'PY'
import json, sys
act, t0, t1, oks, fails = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), sys.argv[4].split(), sys.argv[5].split()
print(json.dumps({"batch_summary": True, "ok": len(fails) == 0, "action": act, "datasets_ok": oks, "datasets_failed": fails, "elapsed_s": round(t1 - t0, 2)}))
PY
fi
exit $RC_ALL

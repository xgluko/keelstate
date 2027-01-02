#!/usr/bin/env bash
# keelstate-failover.sh — Primary host failover, failback & safe standby pull-back orchestrator for Keelstate.
# Speaks the frozen grailctl JSON contract (engine >= f46765f).
# Safe pull-back NEVER overwrites live bot folders; it stages into $KEELSTATE_IMPORT_DIR/<ds>/<ts>/.
set -euo pipefail

ACTION="${1:-}"
shift || true

CONFIG="${KEELSTATE_CONFIG:-}"
DATASET=""
DRY_RUN=0
source "$(dirname "$(readlink -f "$0")")/keelstate-fleet-env.sh"
STAGE_ROOT="$KEELSTATE_IMPORT_DIR"
KEEP_MOUNTED=0
GRAILCTL="$KEELSTATE_CTL"
MIGRATE_PY="$KEELSTATE_FLEET_DIR/keelstate-migrate.py"
MANIFEST="$KEELSTATE_MANIFEST"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config) CONFIG="$2"; shift 2 ;;
    --dataset) DATASET="$2"; shift 2 ;;
    --stage-root) STAGE_ROOT="$2"; shift 2 ;;
    --keep-mounted) KEEP_MOUNTED=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "$ACTION" || -z "$CONFIG" || -z "$DATASET" ]]; then
  echo "Usage: $0 <promote|failback|pull-back|status> [--config FILE] --dataset ID [--stage-root DIR] [--keep-mounted] [--dry-run]" >&2
  exit 2
fi

run_grailctl() { "$GRAILCTL" "$@"; }

run_grailctl_retry() {
  local max_try=3 attempt=1 rc=0 out="" reason=""
  while (( attempt <= max_try )); do
    set +e
    out=$(run_grailctl "$@")
    rc=$?
    set -e
    if (( rc == 0 )); then echo "$out"; return 0; fi
    reason=$(printf '%s' "$out" | python3 -c 'import json,sys
try: d=json.load(sys.stdin); print(d.get("reason") or d.get("error") or "")
except Exception: print("")')
    if (( rc == 5 )) && [[ "$reason" == *"corrupt_usage_ledger"* ]]; then
      echo "$out"; echo "ERROR: corrupt_usage_ledger (rc=5) — fail closed" >&2; return 5
    fi
    if (( rc == 5 )) && [[ "$reason" == *"owner_check_failed"* || "$reason" == *"ro_password_check_failed"* ]]; then
      echo "WARN: transient S3 error ($reason, rc=5), retry $attempt/$max_try..." >&2
      sleep 3; attempt=$((attempt+1)); continue
    fi
    echo "$out"; return "$rc"
  done
  echo "$out"; return "$rc"
}

read_epoch() {
  python3 -c 'import json, sys
try:
    data = json.load(sys.stdin)
except ValueError:
    sys.exit(1)
if not isinstance(data, dict) or data.get("r2_ok") is not True:
    sys.exit(1)
if "r2_error" in data or "r2_epoch" not in data:
    if sys.argv[1] == "preflight":
        print("retry_status")
        sys.exit(0)
    sys.exit(1)
epoch = data["r2_epoch"]
if type(epoch) is not int or epoch < 0:
    sys.exit(1)
print(epoch)' "$1"
}

unmount_safe() {
  local max_try=3 attempt=1 rc=0 out="" reason=""
  while (( attempt <= max_try )); do
    set +e
    out=$(run_grailctl unmount --config "$CONFIG" --dataset "$DATASET" --json)
    rc=$?
    set -e
    if (( rc == 0 )); then echo "$out"; return 0; fi
    reason=$(printf '%s' "$out" | python3 -c 'import json,sys
try: d=json.load(sys.stdin); print(d.get("reason") or d.get("error") or "")
except Exception: print("")')
    if (( rc == 5 )) && [[ "$reason" == *"unmount_flush_failed"* ]]; then
      echo "WARN: unmount_flush_failed (server alive, NO --force), retry $attempt/$max_try..." >&2
      sleep 3; attempt=$((attempt+1)); continue
    fi
    echo "$out"; return "$rc"
  done
  echo "$out"; return "$rc"
}

case "$ACTION" in
  status)
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '{"ok":true,"dry_run":true,"cmd":"grailctl status --config %s --dataset %s --json"}\n' "$CONFIG" "$DATASET"
      exit 0
    fi
    run_grailctl_retry status --config "$CONFIG" --dataset "$DATASET" --json
    ;;
  promote)
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '{"ok":true,"dry_run":true,"steps":["preflight","promote","verify_mount","verify_data"],"dataset":"%s"}\n' "$DATASET"
      exit 0
    fi
    echo "[keelstate-failover] 1/4 preflight $DATASET" >&2
    PREFLIGHT=$(run_grailctl_retry preflight --config "$CONFIG" --dataset "$DATASET" --json) || {
      RC=$?
      echo "$PREFLIGHT" >&2
      exit "$RC"
    }
    echo "$PREFLIGHT" >&2
    echo "[keelstate-failover] 2/4 promote (CAS handover) $DATASET" >&2
    # A successful bucket LIST can mask a failed owner GET. An explicit
    # null epoch without an error means no owner, so still refuse it.
    EXPECT_EPOCH=$(read_epoch preflight <<< "$PREFLIGHT") || EXPECT_EPOCH=""
    if [[ "$EXPECT_EPOCH" == retry_status ]]; then
      EXPECT_EPOCH=$(run_grailctl_retry status --config "$CONFIG" --dataset "$DATASET" --json |
        read_epoch status) || EXPECT_EPOCH=""
    fi
    if [[ -z "$EXPECT_EPOCH" ]]; then
      echo '{"ok":false,"reason":"epoch_unknown_refuse_promote"}'
      exit 4
    fi
    set +e
    PROMOTE_OUT=$(run_grailctl_retry promote --config "$CONFIG" --dataset "$DATASET" --profile default --expect-epoch "$EXPECT_EPOCH" --json)
    RC=$?
    set -e
    if [[ "$RC" -eq 7 ]]; then
      echo '{"ok":false,"reason":"admission_control_refused","exit_code":7,"hint":"Unmount an idle dataset first (max concurrent mounts or MemAvailable floor)"}'
      exit 7
    elif [[ "$RC" -ne 0 ]]; then
      echo "$PROMOTE_OUT"
      exit "$RC"
    fi
    echo "[keelstate-failover] 3/4 verify FUSE mount & data receipt" >&2
    MNT_ROOT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["mount_root"])' "$CONFIG")
    MNT_PATH="$MNT_ROOT/$DATASET"
    if [[ ( -f "$MNT_PATH/data/.grail-current.json" || -f "$MNT_PATH/.grail-current.json" ) && -x "$MIGRATE_PY" ]]; then
      python3 "$MIGRATE_PY" verify --manifest "$MANIFEST" --target-root "$MNT_ROOT" --dataset "$DATASET" >&2
    fi
    echo "[keelstate-failover] 4/4 promoted successfully" >&2
    echo "$PROMOTE_OUT"
    ;;
  failback)
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '{"ok":true,"dry_run":true,"steps":["flush","unmount"],"dataset":"%s"}\n' "$DATASET"
      exit 0
    fi
    echo "[keelstate-failover] 1/2 flush $DATASET" >&2
    set +e
    FOUT=$(run_grailctl flush --config "$CONFIG" --dataset "$DATASET" --json)
    FRC=$?
    set -e
    if (( FRC == 4 )); then
      echo "$FOUT"
      echo "ERROR: fenced_after_flush (rc=4)" >&2
      exit 4
    fi
    if (( FRC == 6 )) && [[ "$FOUT" == *"not_mounted"* ]]; then
      echo "$FOUT"
      echo "ERROR: fenced_after_flush (rc=6 not_mounted) — stale writer flush is fenced, not success" >&2
      exit 6
    fi
    echo "$FOUT" >&2
    echo "[keelstate-failover] 2/2 unmount (no --force) $DATASET" >&2
    unmount_safe
    ;;
  pull-back)
    # Safely stage standby changes from R2 into a separate timestamped directory on primary.
    # NEVER overwrites live bot directories.
    TS=$(date -u +%Y%m%dT%H%M%SZ)
    DEST="$STAGE_ROOT/$DATASET/$TS"
    PB_PROMOTED=0
    PB_STAGE_OWNED=0
    PB_FINAL_UNMOUNT=0
    pullback_cleanup() {
      local rc=$?
      if (( rc != 0 && PB_PROMOTED == 1 )); then
        # Preserve any pre-existing stage, and preserve a completed summary if
        # only the final unmount failed.
        if (( PB_STAGE_OWNED == 1 && PB_FINAL_UNMOUNT == 0 )) && [[ -d "$DEST" ]]; then
          python3 - "$DATASET" "$DEST" <<'PY' || echo "WARN: could not mark pull-back stage incomplete" >&2
import json, os, sys
with open(os.path.join(sys.argv[2], "pull-back-summary.json"), "w") as f:
    json.dump({"ok": False, "incomplete": True, "dataset": sys.argv[1], "stage_dir": sys.argv[2]}, f)
PY
        fi
        if [[ "$KEEP_MOUNTED" -eq 0 ]] && (( PB_FINAL_UNMOUNT == 0 )); then
          echo "[keelstate-failover] pull-back failed after promote; unmounting $DATASET (no --force)" >&2
          unmount_safe >&2 || echo "WARN: unmount after failed pull-back did not succeed; $DATASET may still be mounted" >&2
        fi
      fi
      exit "$rc"
    }
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '{"ok":true,"dry_run":true,"action":"pull-back","dataset":"%s","stage_dir":"%s"}\n' "$DATASET" "$DEST"
      exit 0
    fi
    trap pullback_cleanup EXIT
    echo "[keelstate-failover] 1/4 promote $DATASET on primary (CAS handover, profile=default)" >&2
    EXPECT_EPOCH=$(run_grailctl_retry status --config "$CONFIG" --dataset "$DATASET" --json | python3 -c 'import json,sys; v=json.load(sys.stdin).get("r2_epoch"); print("" if v is None else int(v))')
    if [[ -z "$EXPECT_EPOCH" ]]; then
      echo '{"ok":false,"reason":"epoch_unknown_refuse_pullback"}'
      exit 4
    fi
    PROMOTE_OUT=$(run_grailctl_retry promote --config "$CONFIG" --dataset "$DATASET" --profile default --expect-epoch "$EXPECT_EPOCH" --json)
    PB_PROMOTED=1
    DATA_PATH=$(printf '%s' "$PROMOTE_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data_path"])')
    NEW_EPOCH=$(printf '%s' "$PROMOTE_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])')
    echo "[keelstate-failover] 2/4 copying replica from $DATA_PATH -> $DEST (live dirs untouched)" >&2
    if [[ ! -e "$DEST" && ! -L "$DEST" ]]; then
      mkdir -p "$DEST"
      PB_STAGE_OWNED=1
    else
      mkdir -p "$DEST"
    fi
    cp -a "$DATA_PATH/current" "$DEST/current"
    for meta in .grail-current.json .grail-receipt.json .grail-excluded-paths.json; do
      [[ -f "$DATA_PATH/$meta" ]] && cp -a "$DATA_PATH/$meta" "$DEST/"
    done
    echo "[keelstate-failover] 3/4 verifying staged SQLite + computing diff vs live sources" >&2
    SUMMARY=$(python3 - "$DATASET" "$DEST" "$MANIFEST" "$NEW_EPOCH" <<'PY'
import hashlib, json, os, sqlite3, sys
ds_id, dest, manifest_p, epoch = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
cur = os.path.join(dest, "current")
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""): h.update(c)
    return h.hexdigest()

# Verify SQLite integrity in staged copy
dbs_ok, dbs_bad = 0, []
rec_p = os.path.join(dest, ".grail-receipt.json")
if os.path.exists(rec_p):
    rec = json.load(open(rec_p))
    for d in rec.get("sqlite_dbs", []):
        p = os.path.join(cur, d["rel_path"])
        try:
            c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
            ok = c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            c.close()
        except Exception:
            ok = False
        if ok: dbs_ok += 1
        else: dbs_bad.append(d["rel_path"])

# Compare staged files vs live sources (read-only)
mf = json.load(open(manifest_p))
ds = next((x for x in mf["datasets"] if x["dataset_id"] == ds_id), None)
added_on_standby, modified_on_standby = [], []
if ds:
    src_entries = []
    for s in ds.get("sources", []):
        dr = (s.get("dest_rel") or s.get("dest") or s.get("dest_name") or s.get("name") or os.path.basename(s["path"].rstrip("/"))).strip("/")
        src_entries.append((dr, s["path"]))
    for d in ds.get("sqlite_dbs", []):
        dr = (d.get("dest_rel") or "").strip("/")
        if dr:
            src_entries.append((dr, d["source"]))
    src_entries.sort(key=lambda x: len(x[0]), reverse=True)
    for root, _, files in os.walk(cur):
        for fn in files:
            fp = os.path.join(root, fn)
            rel = os.path.relpath(fp, cur).replace(os.sep, "/")
            live_p = None
            for dr, sp in src_entries:
                if rel == dr:
                    live_p = sp
                    break
                if rel.startswith(dr + "/"):
                    live_p = os.path.join(sp, rel[len(dr) + 1:])
                    break
            if not live_p or not os.path.exists(live_p):
                added_on_standby.append(rel)
            elif os.path.isfile(live_p) and sha(fp) != sha(live_p):
                modified_on_standby.append(rel)

out = {
    "ok": len(dbs_bad) == 0,
    "dataset": ds_id,
    "epoch": epoch,
    "stage_dir": dest,
    "sqlite_ok": dbs_ok,
    "sqlite_bad": dbs_bad,
    "added_on_standby_count": len(added_on_standby),
    "modified_on_standby_count": len(modified_on_standby),
    "added_sample": added_on_standby[:10],
    "modified_sample": modified_on_standby[:10],
}
with open(os.path.join(dest, "pull-back-summary.json"), "w") as f:
    json.dump(out, f, ensure_ascii=False, indent=2)
print(json.dumps(out, ensure_ascii=False))
PY
)
    PB_FINAL_UNMOUNT=1
    if [[ "$KEEP_MOUNTED" -eq 0 ]]; then
      echo "[keelstate-failover] 4/4 unmounting $DATASET cleanly (no --force)" >&2
      unmount_safe >&2
    fi
    echo "$SUMMARY"
    ;;
  *)
    echo "Unknown action: $ACTION" >&2
    exit 2
    ;;
esac

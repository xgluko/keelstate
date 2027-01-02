#!/usr/bin/env bash
# keelstate-healthcheck.sh — 0-R2-op external watchdog for the Keelstate sync daemon.
# Exits 0 if healthy, 1 if any alert (dead daemon, stale heartbeat, paused dataset,
# stale dirty dataset, unmount flush stuck, repeated failures, corrupt ledger, hard limit,
# untracked/missing bots on disk, stale CF budget reconcile, storage >=80% of 10GB,
# or failed/stale external liveness check).
set -euo pipefail
source "$(dirname "$(readlink -f "$0")")/keelstate-fleet-env.sh"
STATE="${GRAIL_STATE_FILE:-$KEELSTATE_STATE_DIR/watch-sync.json}"
DAEMON_SH="${GRAIL_DAEMON_SH:-$KEELSTATE_FLEET_DIR/keelstate-sync-daemon.sh}"
MANIFEST="${GRAIL_MANIFEST_FILE:-$KEELSTATE_MANIFEST}"
# Optional: directory of per-agent folders named by UUID. The roster check is skipped when unset.
AGENTS_DIR="${GRAIL_AGENTS_DIR:-${KEELSTATE_AGENTS_DIR:-}}"
CF_RECONCILE="${GRAIL_CF_RECONCILE_FILE:-$KEELSTATE_STATE_DIR/cf-reconcile.json}"
EXT_LIVENESS="${GRAIL_EXT_LIVENESS_FILE:-$KEELSTATE_STATE_DIR/external-liveness.json}"

DAEMON_OK=0
if "$DAEMON_SH" status >/dev/null 2>&1; then DAEMON_OK=1; fi

python3 - "$STATE" "$DAEMON_OK" "$MANIFEST" "$AGENTS_DIR" "$CF_RECONCILE" "$EXT_LIVENESS" <<'PY'
import json, os, re, sys, time
st_p, daemon_ok, mf_p, agents_dir, cf_p, ext_p = sys.argv[1], int(sys.argv[2]) == 1, sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6]
now = time.time()
cur_month = time.strftime("%Y-%m", time.gmtime())
alerts = []
if not daemon_ok:
    alerts.append("daemon_or_supervisor_not_running")

try:
    st = json.load(open(st_p))
except Exception as e:
    print(json.dumps({"ok": False, "alerts": alerts + [f"state_unreadable:{e}"]}))
    sys.exit(1)

if st.get("budget_corrupt_ledger"):
    alerts.append("corrupt_usage_ledger")
if st.get("budget_tier") in ("paused_hard_limit", "paused_storage_hard_limit", "usage_unknown", "corrupt_usage_ledger"):
    alerts.append(f"budget_halted:{st.get('budget_tier')}")

hb_ts = float(st.get("heartbeat_ts") or st.get("last_budget_check") or 0)
hb_age = now - hb_ts
if hb_age > 600:
    alerts.append(f"stale_heartbeat:{int(hb_age)}s")

eff = int(st.get("budget_effective_interval_secs") or 300)
grace = max(eff * 2, 900)
retired_ids = set()
manifest_bot_ids = set()
active_bot_ids = set()
manifest_total_bytes = 0
try:
    mf = json.load(open(mf_p))
    for d in mf.get("datasets", []):
        if d.get("retired"):
            retired_ids.add(d["dataset_id"])
        else:
            manifest_total_bytes += int(d.get("total_size_bytes") or 0)
        if d.get("bot_id"):
            manifest_bot_ids.add(d["bot_id"])
            if not d.get("retired"):
                active_bot_ids.add(d["bot_id"])
except Exception as e:
    alerts.append(f"manifest_unreadable:{e}")

ds = {}
for k, v in st.get("datasets", {}).items():
    if k in retired_ids:
        continue
    if not isinstance(v, dict):
        alerts.append(f"state_malformed:dataset_entry:{k}")
        continue
    ds[k] = v
paused = {k: v.get("paused_reason") for k, v in ds.items() if v.get("paused_reason")}
stale_dirty = {}
unmount_stuck = []
failing = {}
mounted = [k for k, v in ds.items() if v.get("mounted")]
for k, v in ds.items():
    fd = v.get("first_dirty_ts")
    if fd and not v.get("paused_reason"):
        try:
            age = now - float(fd)
        except (TypeError, ValueError):
            alerts.append(f"state_malformed:first_dirty_ts:{k}")
            age = None
        if age is not None and age > grace:
            stale_dirty[k] = int(age)
    if v.get("unmount_flush_unconfirmed"):
        unmount_stuck.append(k)
    try:
        nfail = int(v.get("failures") or 0)
    except (TypeError, ValueError):
        alerts.append(f"state_malformed:failures:{k}")
        nfail = 0
    if nfail >= 3:
        failing[k] = nfail

if paused:
    alerts.append(f"paused_datasets:{len(paused)}/{len(ds)}")
if stale_dirty:
    alerts.append(f"stale_dirty_datasets:{len(stale_dirty)}/{len(ds)}")
if unmount_stuck:
    alerts.append(f"unmount_flush_stuck:{len(unmount_stuck)}")
if failing:
    alerts.append(f"repeated_failures:{len(failing)}")
if len(mounted) > int(os.environ.get("KEELSTATE_MAX_HOT_MOUNTS") or 2):
    alerts.append(f"hot_mounts_exceeded:{len(mounted)}")

# Automatic new-bot & missing-bot detection (0 R2 ops)
untracked_bots = []
missing_bots = []
if os.path.isdir(agents_dir) and manifest_bot_ids:
    _uuid_re = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    disk_bots = {x for x in os.listdir(agents_dir) if _uuid_re.match(x) and os.path.isdir(os.path.join(agents_dir, x))}
    untracked_bots = sorted(disk_bots - manifest_bot_ids)
    missing_bots = sorted(active_bot_ids - disk_bots)
    if untracked_bots:
        alerts.append(f"untracked_bots_on_disk:{len(untracked_bots)}")
    if missing_bots:
        alerts.append(f"missing_bots_on_disk:{len(missing_bots)}")

# CF reconciliation freshness & 10 GB storage budget check (0 R2 ops)
storage_limit = 10_000_000_000
storage_bytes = max(int(st.get("budget_used_storage_bytes") or 0), manifest_total_bytes)
cf_age_s = None
if os.path.isfile(cf_p):
    try:
        cfr = json.load(open(cf_p))
        if not cfr.get("ok"):
            alerts.append("cf_reconcile_invalid")
        else:
            cf_ts = float(cfr.get("reconciled_ts") or 0)
            cf_age_s = int(now - cf_ts)
            if cfr.get("month") != cur_month or cf_age_s > 36 * 3600:
                alerts.append(f"cf_reconcile_stale:{cf_age_s}s")
            storage_bytes = max(storage_bytes, int(cfr.get("effective_storage_bytes") or cfr.get("cf_storage_bytes") or 0))
    except Exception as e:
        alerts.append(f"cf_reconcile_unreadable:{e}")
elif os.environ.get("KEELSTATE_REQUIRE_CF_RECONCILE") == "1":
    alerts.append("cf_reconcile_missing")

if storage_bytes >= 9_500_000_000:
    alerts.append(f"storage_budget_hard:{round(storage_bytes/1e9, 2)}GB")
elif storage_bytes >= 8_000_000_000:
    alerts.append(f"storage_budget_warn:{round(storage_bytes/1e9, 2)}GB")

# External liveness status file (written by standby keelstate-primary-watch.sh --push-to-primary or pulled)
ext_liveness = None
if os.path.isfile(ext_p):
    try:
        el = json.load(open(ext_p))
        el_age = int(now - float(el.get("checked_ts") or 0))
        ext_liveness = {
            "ok": bool(el.get("ok")),
            "watcher_host": el.get("watcher_host"),
            "age_s": el_age,
            "tailscale_rtt": el.get("tailscale_rtt"),
            "consecutive_failures": el.get("consecutive_failures", 0),
        }
        if not el.get("ok"):
            alerts.append(f"external_liveness_failed:{','.join(el.get('alerts') or [])}")
        elif el_age > 26 * 3600:
            alerts.append(f"external_liveness_stale:{el_age}s")
    except Exception as e:
        alerts.append(f"external_liveness_unreadable:{e}")
elif os.environ.get("KEELSTATE_REQUIRE_EXTERNAL_LIVENESS") == "1":
    alerts.append("external_liveness_missing")

out = {
    "ok": len(alerts) == 0,
    "daemon_ok": daemon_ok,
    "datasets_total": len(ds),
    "paused_count": len(paused),
    "paused": paused,
    "stale_dirty_count": len(stale_dirty),
    "stale_dirty": stale_dirty,
    "unmount_stuck": unmount_stuck,
    "failing": failing,
    "mounted": mounted,
    "untracked_bots": untracked_bots,
    "missing_bots": missing_bots,
    "budget_month": st.get("budget_month"),
    "budget_tier": st.get("budget_tier"),
    "budget_used_class_a": st.get("budget_used_class_a"),
    "budget_used_class_b": st.get("budget_used_class_b"),
    "budget_used_storage_gb": round(storage_bytes / 1e9, 3),
    "budget_storage_limit_gb": round(storage_limit / 1e9, 1),
    "cf_reconcile_age_s": cf_age_s,
    "external_liveness": ext_liveness,
    "heartbeat_age_s": int(hb_age),
    "alerts": alerts,
}
print(json.dumps(out, ensure_ascii=False))
sys.exit(0 if out["ok"] else 1)
PY

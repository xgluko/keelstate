#!/usr/bin/env python3
"""keelstate-roster-sync.py — Automatic onboarding of new bots and retirement of removed bots.

Hardened after an external model review:
  - Strict RFC 4122 UUID regex (no backup-dir suffixes like <uuid>-2026-12-31).
  - Enforces dataset_id / r2_prefix uniqueness across all datasets (appends extra UUID chars on collision).
  - Refreshes sources & sqlite_dbs on --reactivate.
  - Fails closed (rc=2) on missing/unreadable/empty agents_dir; mass-retirement guard (rc=3).
  - Propagates errors & timeouts from standby sync, seeding, and daemon restart into ok=False & rc=1.
  - Atomic remote manifest upload (scp to .tmp + ssh mv) on standbys.
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Set

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import keelstate_paths as _kp  # noqa: E402

DEFAULT_MANIFEST = _kp.default_manifest()
DEFAULT_AGENTS_DIR = os.environ.get("KEELSTATE_AGENTS_DIR") or ""
DEFAULT_STATE_FILE = _kp.default_state_file()
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

TRANSLIT = {
    "а":"a","б":"b","в":"v","г":"g","д":"d","е":"e","ё":"e","ж":"zh","з":"z","и":"i",
    "й":"y","к":"k","л":"l","м":"m","н":"n","о":"o","п":"p","р":"r","с":"s","т":"t",
    "у":"u","ф":"f","х":"h","ц":"ts","ч":"ch","ш":"sh","щ":"sch","ъ":"","ы":"y","ь":"",
    "э":"e","ю":"yu","я":"ya",
}


def slugify(text: str, max_len: int = 20) -> str:
    out = []
    for ch in text.lower():
        if ch in TRANSLIT:
            out.append(TRANSLIT[ch])
        elif ch.isascii() and ch.isalnum():
            out.append(ch)
        else:
            out.append("-")
    s = re.sub(r"-+", "-", "".join(out)).strip("-")
    return (s[:max_len].strip("-") or "bot")


def scan_bot_sources(bot_dir: Path):
    sources = []
    total_size = 0
    total_files = 0
    for name in ("profile.json", "settings.json", "attachments", "assets"):
        p = bot_dir / name
        if p.exists():
            sz = fc = 0
            if p.is_file():
                sz = p.stat().st_size
                fc = 1
            elif p.is_dir():
                for r, _, fs in os.walk(p):
                    for fn in fs:
                        fp = Path(r) / fn
                        if fp.is_file() and not fp.is_symlink():
                            sz += fp.stat().st_size
                            fc += 1
            sources.append({
                "path": str(p),
                "dest_rel": f"agent-data/{name}",
                "mode": "one_way_export",
                "filter_profile": "agent_data",
                "size_bytes": sz,
                "file_count": fc,
            })
            total_size += sz
            total_files += fc

    sqlite_dbs = []
    db_p = bot_dir / "store.db"
    if db_p.is_file():
        dbsz = db_p.stat().st_size
        sqlite_dbs.append({
            "source": str(db_p),
            "dest_rel": "agent-data/store.db",
            "backup_method": "sqlite3_online_backup",
            "size_bytes": dbsz,
        })
        total_size += dbsz
        total_files += 1
    return sources, sqlite_dbs, total_size, total_files


def build_bot_entry(bot_id: str, bot_dir: Path, used_ds_ids: Set[str]) -> Dict[str, Any]:
    prof_p = bot_dir / "profile.json"
    bot_name = bot_id[:8]
    if prof_p.is_file():
        try:
            prof = json.loads(prof_p.read_text(encoding="utf-8"))
            bot_name = str(prof.get("name") or prof.get("displayName") or bot_name)
        except Exception:
            pass
    base_slug = slugify(bot_name)
    clean_hex = bot_id.replace("-", "").lower()
    ds_id = f"bot-{base_slug}-{clean_hex[:8]}"
    suffix_len = 12
    while ds_id in used_ds_ids and suffix_len <= len(clean_hex):
        ds_id = f"bot-{base_slug}-{clean_hex[:suffix_len]}"
        suffix_len += 4
    if ds_id in used_ds_ids:
        raise RuntimeError(f"dataset_id collision for bot_id={bot_id}: {ds_id}")
    used_ds_ids.add(ds_id)

    sources, sqlite_dbs, total_size, total_files = scan_bot_sources(bot_dir)
    return {
        "dataset_id": ds_id,
        "kind": "bot",
        "bot_id": bot_id,
        "bot_name": bot_name,
        "mount_path": (os.environ.get("KEELSTATE_TARGET_ROOT") or "/mnt/keelstate") + "/" + ds_id,
        "mount_policy": "on_demand",
        "freshness_mode": "incremental_sync_copy_debounced",
        "debounce_secs": 15,
        "flush_secs": 10,
        "idle_unmount_secs": 900,
        "max_syncs_per_hour": 12,
        "has_working_data": False,
        "working_data_bytes": 0,
        "r2_prefix": f"{os.environ.get('GRAIL_R2_PREFIX') or 'keelstate/v1'}/{ds_id}",
        "password_ref": f"derived:grail-zerofs-v1:{ds_id}",
        "total_size_bytes": total_size,
        "total_files": total_files,
        "sqlite_dbs": sqlite_dbs,
        "sources": sources,
        "onboarded_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
    }


def atomic_scp(local_path: Path, scp_base: List[str], ssh_base: List[str], target_host: str, remote_path: str) -> Dict[str, Any]:
    remote_tmp = remote_path + ".tmp"
    try:
        r1 = subprocess.run(scp_base + [str(local_path), f"{target_host}:{remote_tmp}"], capture_output=True, text=True, timeout=30)
        if r1.returncode != 0:
            return {"ok": False, "stage": "scp", "rc": r1.returncode, "err": (r1.stderr or "")[:160]}
        r2 = subprocess.run(ssh_base + [target_host, "mv", "-f", remote_tmp, remote_path], capture_output=True, text=True, timeout=20)
        if r2.returncode != 0:
            return {"ok": False, "stage": "mv", "rc": r2.returncode, "err": (r2.stderr or "")[:160]}
        return {"ok": True}
    except subprocess.TimeoutExpired:
        return {"ok": False, "stage": "timeout"}


def main() -> int:
    ap = argparse.ArgumentParser(description="Auto-onboard new bots & auto-retire removed bots (dry-run by default)")
    ap.add_argument("--manifest", default=DEFAULT_MANIFEST)
    ap.add_argument("--agents-dir", default=DEFAULT_AGENTS_DIR)
    ap.add_argument("--state-file", default=DEFAULT_STATE_FILE)
    ap.add_argument("--apply", action="store_true", help="Write changes to the manifest")
    ap.add_argument("--reactivate", action="store_true", help="Reactivate retired bots whose UUID reappeared on disk")
    ap.add_argument("--max-retire-ratio", type=float, default=0.20, help="Mass-retirement guard max ratio of active bots (default 0.20)")
    ap.add_argument("--max-retire-count", type=int, default=None, help="Override absolute max retirements allowed without --allow-mass-retire")
    ap.add_argument("--allow-mass-retire", action="store_true", help="Override mass-retirement guard")
    ap.add_argument("--sync-standbys", action="store_true", help="Atomically copy the manifest to each --standby HOST:REMOTE_PATH")
    ap.add_argument("--standby", action="append", default=[], metavar="HOST:REMOTE_PATH", help="Standby SSH target and remote manifest path (repeatable); SSH options from KEELSTATE_SSH_OPTS")
    ap.add_argument("--config", default=_kp.default_config(), help="keelstate config used when seeding new datasets")
    ap.add_argument("--seed-new", action="store_true", help="Run one-shot seed for newly onboarded/unseeded bots")
    ap.add_argument("--restart-daemon", action="store_true", help="Restart prod daemon")
    args = ap.parse_args()

    mf_path = Path(args.manifest)
    if not args.agents_dir:
        print(json.dumps({"ok": False, "error": "agents_dir_required: pass --agents-dir or set KEELSTATE_AGENTS_DIR"}))
        return 2
    agents_dir = Path(args.agents_dir)
    if not agents_dir.is_dir():
        print(json.dumps({"ok": False, "error": f"agents_root_unavailable:{agents_dir}"}))
        return 2

    mf = json.loads(mf_path.read_text(encoding="utf-8"))
    datasets: List[Dict[str, Any]] = mf.get("datasets", [])
    active_bots = [d for d in datasets if d.get("bot_id") and not d.get("retired")]

    try:
        disk_bots = {
            x.name: x for x in agents_dir.iterdir()
            if x.is_dir() and UUID_RE.match(x.name)
        }
    except OSError as e:
        print(json.dumps({"ok": False, "error": f"agents_root_unreadable:{e}"}))
        return 2

    if active_bots and not disk_bots:
        print(json.dumps({
            "ok": False,
            "error": "agents_root_empty_refusing_mass_retire",
            "active_bots_in_manifest": len(active_bots),
            "agents_dir": str(agents_dir),
        }))
        return 2

    used_ds_ids = {d["dataset_id"] for d in datasets if d.get("dataset_id")}
    known_bot_ids = {d.get("bot_id") for d in datasets if d.get("bot_id")}
    to_onboard_ids = sorted(set(disk_bots.keys()) - known_bot_ids)
    to_retire = [d for d in active_bots if d["bot_id"] not in disk_bots]
    to_reactivate = [d for d in datasets if d.get("bot_id") and d.get("retired") and d["bot_id"] in disk_bots]

    max_allowed_retire = args.max_retire_count if args.max_retire_count is not None else max(2, int(len(active_bots) * args.max_retire_ratio))
    mass_retire_blocked = len(to_retire) > max_allowed_retire and not args.allow_mass_retire

    new_entries = [build_bot_entry(bid, disk_bots[bid], used_ds_ids) for bid in to_onboard_ids]
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")

    reactivating = to_reactivate if args.reactivate else []
    changed = bool(new_entries or to_retire or reactivating)
    standby_sync = []
    seeded = []
    daemon_restart = None
    deploy_ok = True

    if args.apply and mass_retire_blocked:
        print(json.dumps({
            "ok": False,
            "error": "mass_retirement_guard_triggered",
            "active_bots": len(active_bots),
            "to_retire_count": len(to_retire),
            "max_allowed_retire": max_allowed_retire,
            "to_retire": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in to_retire],
            "hint": "Verify agents_dir health or pass --allow-mass-retire if intentional.",
        }, ensure_ascii=False, indent=2))
        return 3

    if args.apply:
        if changed:
            for d in to_retire:
                d["retired"] = True
                d["retired_at"] = now_iso
                d["retired_reason"] = "auto_retired_source_missing"
            for d in reactivating:
                d["retired"] = False
                d.pop("retired_reason", None)
                d["reactivated_at"] = now_iso
                srcs, dbs, tsz, tfc = scan_bot_sources(disk_bots[d["bot_id"]])
                kept_srcs = [s for s in d.get("sources", []) if not (s.get("dest_rel") or "").startswith("agent-data/")]
                kept_dbs = [b for b in d.get("sqlite_dbs", []) if not (b.get("dest_rel") or "").startswith("agent-data/")]
                d["sources"] = kept_srcs + srcs
                d["sqlite_dbs"] = kept_dbs + dbs
                d["total_size_bytes"] = sum(int(s.get("size_bytes") or 0) for s in d["sources"]) + sum(int(b.get("size_bytes") or 0) for b in d["sqlite_dbs"])
                d["total_files"] = sum(int(s.get("file_count") or 0) for s in d["sources"]) + len(d["sqlite_dbs"])
            datasets.extend(new_entries)
            mf["datasets"] = datasets
            tmp = mf_path.with_suffix(".json.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(json.dumps(mf, ensure_ascii=False, indent=2) + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, mf_path)

        if args.sync_standbys:
            opts = ["-o", "ConnectTimeout=10", "-o", "BatchMode=yes"]
            opts += shlex.split(os.environ.get("KEELSTATE_SSH_OPTS", ""))
            if not args.standby:
                print(json.dumps({"ok": False, "error": "sync_standbys_requires_--standby HOST:REMOTE_PATH"}))
                return 2
            for spec in args.standby:
                host, _, rpath = spec.partition(":")
                if not host or not rpath.startswith("/"):
                    standby_sync.append({"host": spec, "ok": False, "stage": "invalid_standby_spec"})
                    deploy_ok = False
                    continue
                res = atomic_scp(mf_path, ["scp", *opts], ["ssh", *opts], host, rpath)
                standby_sync.append({"host": host, **res})
                if not res["ok"]:
                    deploy_ok = False

        daemon_was_running = False
        if args.seed_new:
            st_chk = subprocess.run([str(_kp.FLEET_DIR / "keelstate-sync-daemon.sh"), "status"], capture_output=True)
            if st_chk.returncode == 0:
                daemon_was_running = True
                subprocess.run([str(_kp.FLEET_DIR / "keelstate-sync-daemon.sh"), "stop"], capture_output=True, timeout=30)
            # Resumable: seed new/reactivated entries PLUS any active bot missing last_sync_ts in state file
            already_synced = set()
            st_p = Path(args.state_file)
            if st_p.is_file():
                try:
                    st_j = json.loads(st_p.read_text(encoding="utf-8"))
                    already_synced = {k for k, v in (st_j.get("datasets") or {}).items() if v.get("last_sync_ts")}
                except Exception:
                    pass
            seed_targets = list({e["dataset_id"]: e for e in (new_entries + reactivating + [d for d in datasets if not d.get("retired") and d.get("bot_id") and d["dataset_id"] not in already_synced])}.values())
            for e in seed_targets:
                try:
                    r = subprocess.run([
                        sys.executable, str(_kp.FLEET_DIR / "keelstate-watch-sync.py"),
                        "--manifest", str(mf_path),
                        "--config", args.config,
                        "--state-file", str(st_p),
                        "--dataset", e["dataset_id"],
                        "--promote-profile", "mirror", "--cheap-flags", "--mode", "once",
                    ], capture_output=True, text=True, timeout=180)
                    seeded.append({"dataset_id": e["dataset_id"], "rc": r.returncode, "ok": r.returncode == 0})
                    if r.returncode != 0:
                        deploy_ok = False
                except subprocess.TimeoutExpired:
                    seeded.append({"dataset_id": e["dataset_id"], "rc": 124, "ok": False, "error": "timeout"})
                    deploy_ok = False

        if args.restart_daemon or daemon_was_running:
            try:
                rr = subprocess.run([str(_kp.FLEET_DIR / "keelstate-sync-daemon.sh"), "restart"], capture_output=True, text=True, timeout=45)
                daemon_restart = {"ok": rr.returncode == 0, "rc": rr.returncode}
                if rr.returncode != 0:
                    deploy_ok = False
            except subprocess.TimeoutExpired:
                daemon_restart = {"ok": False, "rc": 124, "error": "timeout"}
                deploy_ok = False

    out = {
        "ok": deploy_ok,
        "mode": "apply" if args.apply else "dry_run",
        "changed": changed,
        "mass_retire_guard": {"max_allowed": max_allowed_retire, "would_block": mass_retire_blocked},
        "to_onboard": [{"bot_id": e["bot_id"], "dataset_id": e["dataset_id"], "bot_name": e["bot_name"]} for e in new_entries],
        "to_retire": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in to_retire],
        "to_reactivate_candidates": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in to_reactivate],
        "reactivated": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in reactivating] if args.apply else [],
        "standby_sync": standby_sync if (args.apply and args.sync_standbys) else None,
        "seeded": seeded if (args.apply and args.seed_new) else None,
        "daemon_restart": daemon_restart,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if deploy_ok else 1


if __name__ == "__main__":
    sys.exit(main())

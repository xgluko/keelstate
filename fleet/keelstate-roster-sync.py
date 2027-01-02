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
import fcntl
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import uuid
from contextlib import contextmanager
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


def atomic_write(path: Path, data: bytes, mode=0o600):
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fchmod(f.fileno(), path.stat().st_mode & 0o7777 if path.exists() else mode)
            os.fsync(f.fileno())
        os.replace(tmp, path)
        directory = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(tmp).unlink(missing_ok=True)


def save(path: Path, obj, backups=None):
    if backups is not None:
        backups.mkdir(parents=True, exist_ok=True)
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
        backup = backups / f"{path.name}.{stamp}.{uuid.uuid4().hex}.bak"
        atomic_write(backup, path.read_bytes(), path.stat().st_mode & 0o7777)
    atomic_write(path, (json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode())


def add_work(mf, entries, spec, root):
    bot, sep, raw = spec.partition("=")
    entry = next((d for d in entries if d.get("bot_id") == bot and not d.get("retired")), None)
    path = Path(raw)
    if not sep or not entry or not path.is_absolute() or ".." in path.parts:
        raise ValueError("invalid_work_dir_or_inactive_bot")
    if root not in path.parents:
        raise ValueError("work_dir_outside_workspace")
    path = path.resolve(strict=True)
    if not path.is_dir() or root not in path.parents:
        raise ValueError("work_dir_outside_workspace")
    for excluded in mf.get("global_exclusions", []):
        value = excluded["path"] if isinstance(excluded, dict) else excluded
        blocked = (root / value).resolve()
        if path.is_relative_to(blocked) or blocked.is_relative_to(path):
            raise ValueError("work_dir_overlaps_global_exclusion")
    dest = f"work/{path.name}"
    for src in entry.setdefault("sources", []) + entry.get("sqlite_dbs", []):
        if src.get("dest_rel") == dest:
            if src.get("path") == str(path):
                return False
            raise ValueError("work_destination_collision")
    rules = mf.get("filter_rules", {})
    limit = int(rules.get("max_single_file_bytes", 15 * 1024 * 1024))
    size = count = 0

    def fail(error):
        raise error

    skip_dirs = set(rules.get("excluded_dirs", [])) | {".git", "__pycache__", "node_modules", ".cache"}
    for base, dirs, files in os.walk(path, onerror=fail):
        dirs[:] = [n for n in dirs if n not in skip_dirs
                   and not n.startswith((".venv", "venv"))]
        for name in files:
            p = Path(base) / name
            if (p.is_symlink() or not p.is_file() or name.lower() in rules.get("excluded_names", [])
                    or p.suffix.lower() in rules.get("excluded_exts", [])
                    or name.lower().endswith(("-wal", "-shm", ".lock"))):
                continue
            n = p.stat().st_size
            if n <= limit:
                size += n
                count += 1
    entry["sources"].append({"path": str(path), "dest_rel": dest, "mode": "incremental_sync_copy",
                             "filter_profile": "working_data", "size_bytes": size, "file_count": count})
    entry["has_working_data"] = True
    entry["working_data_bytes"] = entry.get("working_data_bytes", 0) + size
    entry["total_size_bytes"] = entry.get("total_size_bytes", 0) + size
    entry["total_files"] = entry.get("total_files", 0) + count
    return True


def authority_view(st):
    """Map a backend=zfs status onto the S3 authority fields (same rule as the watch daemon)."""
    if not isinstance(st, dict) or st.get("backend") != "zfs" or "r2_ok" in st:
        return st
    rec = st.get("owner_record") if isinstance(st.get("owner_record"), dict) else None
    out = dict(st)
    out["r2_ok"] = st.get("ok") is True
    out["r2_owner"] = rec.get("owner") if rec else None
    try:
        out["r2_epoch"] = int(rec["epoch"]) if rec and rec.get("epoch") is not None else None
    except (TypeError, ValueError):
        out["r2_epoch"] = None
    props = st.get("zfs_properties") if isinstance(st.get("zfs_properties"), dict) else {}
    raw_local = props.get("org.keelstate:epoch")
    try:
        out["local_epoch"] = int(raw_local) if raw_local not in (None, "", "-") else None
    except (TypeError, ValueError):
        out["local_epoch"] = None
    out.setdefault("mounted", False)
    out["fenced"] = bool(out["mounted"] and out["local_epoch"] is not None
                         and out["r2_epoch"] is not None and out["local_epoch"] < out["r2_epoch"])
    if rec is None and st.get("exists") is False:
        # A ZFS dataset that was never created and has no owner record is uninitialized.
        out.setdefault("reason", "not_initialized")
        out["zfs_uninitialized"] = True
    return out


def dataset_rows(cfg):
    """Return the config's dataset entries keyed by id; 'datasets' may be an object or a list."""
    raw = cfg.setdefault("datasets", {})
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, list) and all(isinstance(i, dict) and isinstance(i.get("id"), str) for i in raw):
        return {i["id"]: i for i in raw}
    raise ValueError("invalid datasets config")


def add_dataset_row(cfg, ds, row):
    if isinstance(cfg["datasets"], list):
        cfg["datasets"].append(row)
    else:
        cfg["datasets"][ds] = row


def verified_epoch(ds, host, rc, st):
    epoch = st.get("r2_epoch")
    if (rc or st.get("r2_ok") is not True or st.get("r2_owner") != host
            or type(epoch) is not int or epoch <= 0 or st.get("local_epoch", epoch) != epoch
            or st.get("healthy", True) is not True or st.get("ok", True) is not True
            or st.get("reason") not in (None, "", "ok")
            or any(st.get(k) for k in ("fenced", "degraded", "remount_required", "alert", "r2_error"))):
        raise RuntimeError(f"{ds}: unsafe status rc={rc}")
    return epoch


def initialize(args, ds, host, *, allow_promote, remount=False, fence=None, persist=None):
    def run(cmd, *extra):
        r = subprocess.run([args.grailctl, cmd, "--config", args.config, "--dataset", ds, *extra, "--json"],
                           capture_output=True, timeout=120 if cmd == "promote" else 30)
        try:
            data = json.loads(r.stdout)
        except ValueError:
            data = None
        if not isinstance(data, dict) or data.get("dataset", ds) != ds:
            raise RuntimeError(f"{ds}: invalid {cmd} response")
        return r.returncode, authority_view(data) if cmd == "status" else data

    def record(epoch, intent=False):
        if persist is not None:
            value = {"owner": host, "epoch": epoch}
            if intent:
                value["remounting"] = True
            persist(value)

    if remount:
        if (not isinstance(fence, dict) or type(fence.get("epoch")) is not int or fence["epoch"] <= 0
                or not isinstance(fence.get("owner"), str)):
            raise RuntimeError(f"{ds}: no recorded onboarding owner and epoch, refusing to resume")
        if fence["owner"] != host:
            raise RuntimeError(f"{ds}: onboarding owner changed, refusing to resume")

    rc, st = run("status")
    fresh = (rc == 10 and st.get("reason") == "not_initialized") or (rc == 0 and st.get("zfs_uninitialized") is True)
    promoted = None
    if (allow_promote and fresh and st.get("reason") == "not_initialized" and st.get("r2_ok") is True
            and "r2_owner" in st and st["r2_owner"] is None and "r2_epoch" in st and st["r2_epoch"] is None
            and st.get("local_epoch") is None and st.get("r2_generation") is None
            and st.get("mount_state", "unmounted") == "unmounted"
            and not any(st.get(k) for k in ("fenced", "mounted", "degraded", "remount_required", "r2_error", "alert"))):
        rc, promoted = run("promote", "--expect-epoch", "0", "--profile", "mirror", "--reuse-if-owner")
        if rc or promoted.get("ok") is not True:
            raise RuntimeError(f"{ds}: promote failed rc={rc}")
        rc, st = run("status")

    if remount:
        expected = fence["epoch"]
        current = st.get("r2_epoch")
        if st.get("r2_owner") != fence["owner"]:
            raise RuntimeError(f"{ds}: owner changed since onboarding, refusing to resume")
        allowed = [expected]
        if fence.get("remounting") is True:
            # A previous retry may have finished its fenced remount before saving the new epoch.
            allowed.append(expected + 1)
        if type(current) is not int or current not in allowed:
            raise RuntimeError(f"{ds}: epoch changed since onboarding, refusing to resume")

    epoch = verified_epoch(ds, host, rc, st)
    if promoted is not None and "epoch" in promoted and promoted["epoch"] != epoch:
        raise RuntimeError(f"{ds}: epoch changed after promotion")
    if st.get("mounted") is not True or st.get("mount_state", "mounted") != "mounted":
        if not remount:
            raise RuntimeError(f"{ds}: initialized but unmounted, restore mount before retry")
        # Onboarding unmounts each new dataset after its seed to free mount slots; remount it.
        # The CAS on the recorded epoch keeps a takeover between status and promote from being stolen.
        if fence.get("remounting") is True and epoch != fence["epoch"]:
            raise RuntimeError(f"{ds}: previous remount outcome is unclear, restore mount before retry")
        record(epoch, intent=True)
        rc, result = run("promote", "--expect-epoch", str(epoch), "--profile", "mirror", "--reuse-if-owner")
        if rc or result.get("ok") is not True:
            raise RuntimeError(f"{ds}: remount failed rc={rc}")
        rc, st = run("status")
        after = verified_epoch(ds, host, rc, st)
        if st.get("mounted") is not True or st.get("mount_state", "mounted") != "mounted":
            raise RuntimeError(f"{ds}: unsafe status after remount rc={rc}")
        if "epoch" in result:
            matched = result["epoch"] == after and after in (epoch, epoch + 1)
        else:
            matched = after in (epoch, epoch + 1)
        if not matched:
            raise RuntimeError(f"{ds}: epoch changed after remount rc={rc}")
        epoch = after
    record(epoch)
    return epoch


def release_mount(args, ds):
    """Unmount a seeded onboarding dataset so later datasets fit under the mount limit."""
    r = subprocess.run([args.grailctl, "unmount", "--config", args.config, "--dataset", ds, "--json"],
                       capture_output=True, timeout=120)
    if r.returncode:
        raise RuntimeError(f"{ds}: unmount after seed failed rc={r.returncode}")


def daemon(args, action):
    rc = subprocess.run([args.daemon_ctl, action], capture_output=True, timeout=45).returncode
    if rc and not (action == "status" and rc == 1):
        raise RuntimeError(f"daemon {action} failed rc={rc}")
    return rc == 0


def seed(args, manifest, ds, *, require_mounted):
    cmd = [sys.executable, args.watch_sync, "--manifest", str(manifest), "--config", args.config,
           "--grailctl", args.grailctl, "--target-root", args.target_root, "--state-file", args.state_file,
           "--dataset", ds, "--promote-profile", "mirror", "--cheap-flags", "--mode", "once"]
    if require_mounted:
        cmd.append("--require-mounted")
    else:
        cmd.extend(["--live-manifest", args.manifest])
    with subprocess.Popen(cmd, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            rc = proc.wait(timeout=600)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
    if rc:
        raise RuntimeError(f"{ds}: seed failed rc={rc}")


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
    ap.add_argument("--config", help="Primary config (required for onboarding with a custom manifest)")
    ap.add_argument("--seed-new", action="store_true", help="Run one-shot seed for newly onboarded/unseeded bots")
    ap.add_argument("--restart-daemon", action="store_true", help="Restart prod daemon")
    ap.add_argument("--grailctl", "--ctl", default=_kp.default_ctl())
    ap.add_argument("--watch-sync", default=str(_kp.FLEET_DIR / "keelstate-watch-sync.py"))
    ap.add_argument("--daemon-ctl", help="Daemon controller (default only for the default manifest)")
    ap.add_argument("--target-root", default=os.environ.get("KEELSTATE_TARGET_ROOT"))
    ap.add_argument("--backup-dir")
    ap.add_argument("--workspace-root", default=os.environ.get("KEELSTATE_WORKSPACE_ROOT"))
    ap.add_argument("--work-dir", action="append", default=[], metavar="BOT_UUID=PATH")
    args = ap.parse_args()
    if args.manifest == DEFAULT_MANIFEST:
        args.config = args.config or _kp.default_config()
        args.daemon_ctl = args.daemon_ctl or str(_kp.FLEET_DIR / "keelstate-sync-daemon.sh")
    try:
        with open_directory_lock(Path(args.manifest).parent, args.apply):
            return sync(args)
    except (OSError, ValueError, RuntimeError, TypeError, KeyError, subprocess.TimeoutExpired) as exc:
        error = str(exc) if type(exc) in (ValueError, RuntimeError) else type(exc).__name__
        print(json.dumps({"ok": False, "error": error}))
        return 1


@contextmanager
def open_directory_lock(directory, apply):
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        if apply:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def sync(args):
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

    if args.apply and args.sync_standbys and not args.standby:
        print(json.dumps({"ok": False, "error": "sync_standbys_requires_--standby HOST:REMOTE_PATH"}))
        return 2

    journal = mf_path.with_name(mf_path.name + ".pending.json")
    pending = json.loads(journal.read_text()) if journal.exists() else {}
    # A crash after rename can leave published entries in the journal.
    new_entries = [e for e in pending.get("entries", []) if e["bot_id"] not in known_bot_ids]
    for e in new_entries:
        if e["bot_id"] not in disk_bots or e["dataset_id"] in used_ds_ids:
            raise ValueError("pending_bot_missing_or_conflicting")
        used_ds_ids.add(e["dataset_id"])
    pending_bots = {e["bot_id"] for e in new_entries}
    # A retry picks up agent-data sources that appeared after the first attempt.
    for e in new_entries:
        srcs, dbs, _, _ = scan_bot_sources(disk_bots[e["bot_id"]])
        e["sources"] = [s for s in e.get("sources", []) if not (s.get("dest_rel") or "").startswith("agent-data/")] + srcs
        e["sqlite_dbs"] = [b for b in e.get("sqlite_dbs", []) if not (b.get("dest_rel") or "").startswith("agent-data/")] + dbs
        e["total_size_bytes"] = sum(int(s.get("size_bytes") or 0) for s in e["sources"]) + sum(int(b.get("size_bytes") or 0) for b in e["sqlite_dbs"])
        e["total_files"] = sum(int(s.get("file_count") or 0) for s in e["sources"]) + len(e["sqlite_dbs"])
    config = Path(args.config) if args.config else None
    if to_onboard_ids or args.seed_new or pending.get("seeds"):
        if config is None:
            raise ValueError("custom manifest requires --config")
        cfg = json.loads(config.read_text())
        args.target_root = args.target_root or cfg.get("mount_root") or "/mnt/keelstate"
        if not Path(args.target_root).is_absolute():
            raise ValueError("target root must be absolute")
    for bid in to_onboard_ids:
        if bid not in pending_bots:
            entry = build_bot_entry(bid, disk_bots[bid], used_ds_ids)
            entry["mount_path"] = str(Path(args.target_root) / entry["dataset_id"])
            new_entries.append(entry)
    new_ids = [e["dataset_id"] for e in new_entries]
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    reactivating = to_reactivate if args.reactivate or pending.get("reactivate") else []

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
    work = list(dict.fromkeys(pending.get("work", []) + args.work_dir))
    added = []
    if work:
        if not args.workspace_root:
            raise ValueError("work directories require --workspace-root")
        root = Path(args.workspace_root).resolve(strict=True)
        added = [spec for spec in work if add_work(mf, datasets, spec, root)]
    publish = bool(new_entries or to_retire or reactivating or added)
    seeds = set(pending.get("seeds", []))
    completed = pending.get("seeded", [])
    initialized = pending.get("initialized", [])
    fences = pending.get("fences", {})
    if not isinstance(fences, dict):
        raise ValueError("invalid pending onboarding fences")
    if args.seed_new:
        state = Path(args.state_file)
        synced = json.loads(state.read_text()).get("datasets", {}) if state.exists() else {}
        seeds.update(e["dataset_id"] for e in datasets if e.get("bot_id") and not e.get("retired")
                     and not synced.get(e["dataset_id"], {}).get("last_sync_ts"))
        seeds.update(new_ids)
        seeds.update(e["dataset_id"] for e in reactivating)
        seeds.difference_update(completed)
    if seeds - {e["dataset_id"] for e in datasets if not e.get("retired")}:
        raise ValueError("pending_seed_inactive")
    restart = bool(args.daemon_ctl) and (args.restart_daemon or pending.get("restart", False))
    changed = bool(publish or seeds or restart)
    if new_ids or seeds:
        mapping = dataset_rows(cfg)
        host = os.environ.get("GRAIL_HOST_ID") or cfg.get("host_id") or os.uname().nodename
    insert = []
    for e in new_entries:
        ds = e["dataset_id"]
        mount = Path(args.target_root) / ds
        if str(mount) != e["mount_path"]:
            raise ValueError("pending target root changed")
        expected = {"id": ds, "pitr_enabled": True, "pitr_interval_secs": 900,
                    "pitr_source_dir": str(mount / "data"), "pitr_tier": "hot"}
        if ds not in mapping:
            add_dataset_row(cfg, ds, expected)
            insert.append(ds)
        else:
            old = mapping[ds]
            if (not isinstance(old, dict) or old.get("pitr_enabled") is not True
                    or old.get("id", ds) != ds or old.get("pitr_source_dir") != expected["pitr_source_dir"]):
                raise ValueError(f"{ds}: conflicting PITR config")

    planned = []
    if publish or seeds:
        planned.append("save_pending")
        if args.daemon_ctl:
            planned.extend(["stop_daemon_if_running", "verify_stopped"])
    if insert:
        planned.append("backup_and_update_config " + ",".join(insert))
    for ds in new_ids:
        planned.append(f"status {ds}")
        if ds not in initialized:
            planned.append(f"promote_if_not_initialized_and_no_owner_or_epoch {ds}")
        planned.append(f"verify_local_mount {ds}")
    planned.extend(f"retire {e['dataset_id']}" for e in to_retire)
    planned.extend(f"reactivate {e['dataset_id']}" for e in reactivating)
    planned.extend(f"add_work {spec}" for spec in added)
    if seeds:
        planned.append("stage_manifest")
    for ds in sorted(seeds):
        planned.append(f"seed_mounted {ds}" if ds in new_ids else f"seed {ds}")
    if publish:
        planned.append("backup_and_publish_manifest")
    if args.sync_standbys:
        planned.append("sync_standby_manifests")
    if args.daemon_ctl and (publish or seeds or restart):
        planned.append("restart_daemon" if restart else "restart_daemon_if_running")

    standby_sync, seeded = [], []
    daemon_restart = None
    deploy_ok = True
    if args.apply and (changed or args.sync_standbys or pending):
        pending = dict(entries=new_entries, initialized=initialized, work=work, reactivate=bool(reactivating),
                       seeds=sorted(seeds), seeded=completed, restart=restart, fences=fences)
        try:
            if publish or seeds:
                save(journal, pending)
                if args.daemon_ctl and daemon(args, "status"):
                    restart = pending["restart"] = True
                    save(journal, pending)
                    daemon(args, "stop")
                if args.daemon_ctl and daemon(args, "status"):
                    raise RuntimeError("daemon still running")
                if insert:
                    save(config, cfg, Path(args.backup_dir) if args.backup_dir else config.parent / "backups")
                stage = mf_path.with_name(f".{mf_path.name}.{uuid.uuid4().hex}.json") if seeds else None
                try:
                    if stage is not None:
                        save(stage, mf)
                    done_seeds = []
                    for ds in new_ids:
                        def persist_fence(value, ds=ds):
                            fences[ds] = value
                            if ds not in initialized:
                                initialized.append(ds)
                            save(journal, pending)
                        initialize(args, ds, host, allow_promote=ds not in initialized, remount=ds in initialized,
                                   fence=fences.get(ds), persist=persist_fence)
                        if ds in seeds:
                            seed(args, stage, ds, require_mounted=True)
                            seeded.append({"dataset_id": ds, "ok": True, "rc": 0})
                            pending["seeds"].remove(ds)
                            completed.append(ds)
                            save(journal, pending)
                            done_seeds.append(ds)
                        # Free the mount slot so batches larger than the mount limit can finish.
                        release_mount(args, ds)
                    if seeds:
                        for ds in sorted(set(seeds) - set(done_seeds)):
                            seed(args, stage, ds, require_mounted=False)
                            seeded.append({"dataset_id": ds, "ok": True, "rc": 0})
                            pending["seeds"].remove(ds)
                            completed.append(ds)
                            save(journal, pending)
                finally:
                    if stage is not None:
                        stage.unlink(missing_ok=True)
                if publish:
                    save(mf_path, mf, Path(args.backup_dir) if args.backup_dir else mf_path.parent / "backups")
                    pending.update(entries=[], initialized=[], fences={}, work=[], reactivate=False, seeded=[])
                    save(journal, pending)
            if args.sync_standbys:
                opts = ["-o", "ConnectTimeout=10", "-o", "BatchMode=yes"]
                opts += shlex.split(os.environ.get("KEELSTATE_SSH_OPTS", ""))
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

        finally:
            if restart:
                daemon(args, "restart")
                daemon_restart = {"ok": True, "rc": 0}
        journal.unlink(missing_ok=True)

    out = {
        "ok": deploy_ok,
        "planned": planned,
        "mode": "apply" if args.apply else "dry_run",
        "changed": changed,
        "mass_retire_guard": {"max_allowed": max_allowed_retire, "would_block": mass_retire_blocked},
        "to_onboard": [{"bot_id": e["bot_id"], "dataset_id": e["dataset_id"], "bot_name": e["bot_name"]} for e in new_entries],
        "to_retire": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in to_retire],
        "to_reactivate_candidates": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in to_reactivate],
        "reactivated": [{"bot_id": d["bot_id"], "dataset_id": d["dataset_id"]} for d in reactivating] if args.apply else [],
        "standby_sync": standby_sync if (args.apply and args.sync_standbys) else None,
        "seeded": seeded if (args.apply and seeds) else None,
        "daemon_restart": daemon_restart,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if deploy_ok else 1


if __name__ == "__main__":
    sys.exit(main())

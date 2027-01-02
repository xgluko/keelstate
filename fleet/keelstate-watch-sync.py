#!/usr/bin/env python3
"""Keelstate change-triggered sync daemon (v2 — Council M4 Gate #3 + Standby Epoch Guard).

Key properties:
- Full recursive os.scandir fingerprinting (no 200-file sampling cap).
- Debounce + max_dirty_age_secs (guarantees <=5 min RPO even under continuous writes).
- Hot mounted pool (keeps recently active volumes mounted up to idle_unmount_secs to avoid
  ~25 Class A cold-remount overhead on every sync; LRU-evicts on pool cap or rc=7).
- Standby epoch-move fencing: checks r2_owner and r2_epoch via read-only 'grailctl status'
  before EVERY sync/mount; immediately pauses a dataset if another host owns it or its
  epoch moved externally (never overwrites standby changes after failover).
- Single-load GRAIL_BUNDLE with bounded backoff; never logs secret values.
- Aggregate R2 budget gate: throttles/stops below 700k warn threshold (default 680k).
"""
from __future__ import annotations

import argparse
import datetime as _pitr_datetime
import fcntl
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
import keelstate_paths as _kp  # noqa: E402

DEFAULT_MANIFEST = _kp.default_manifest()
DEFAULT_GRAILCTL = _kp.default_ctl()
DEFAULT_MIGRATE = str(_kp.FLEET_DIR / "keelstate-migrate.py")
# Optional Proton Pass lookup. Disabled unless both are configured; credentials normally come from the environment.
DEFAULT_PP_BIN = os.environ.get("GRAIL_PP_BIN") or ""
DEFAULT_BUNDLE_REF = os.environ.get("KEELSTATE_BUNDLE_REF") or ""

SKIP_DIRS = {".git", "__pycache__", "node_modules", ".venv", "venv", ".cache"}


def resolve_fleet_backends(cfg: Dict[str, Any], datasets: List[Dict[str, Any]]) -> Dict[str, str]:
    """Resolve effective backend ('s3_zerofs' or 'zfs') per active dataset using grailctl precedence."""
    env_backend = os.environ.get("GRAIL_BACKEND")
    top_backend = cfg.get("backend") if isinstance(cfg, dict) else None
    raw_ds = cfg.get("datasets") if isinstance(cfg, dict) else None
    by_id: Dict[str, Dict[str, Any]] = {}
    if isinstance(raw_ds, list):
        for item in raw_ds:
            if isinstance(item, dict) and item.get("id"):
                by_id[str(item["id"])] = item
    elif isinstance(raw_ds, dict):
        for k, v in raw_ds.items():
            if isinstance(v, dict):
                by_id[str(k)] = v
    out: Dict[str, str] = {}
    for d in datasets:
        ds_id = str(d["dataset_id"])
        row = by_id.get(ds_id) or {}
        out[ds_id] = str(row.get("backend") or env_backend or top_backend or "s3_zerofs")
    return out


def load_bundle_once(pp_bin: str, bundle_ref: str, retries: int = 3, require_s3_creds: bool = True) -> Dict[str, str]:
    """Load GRAIL_BUNDLE once into child env with bounded exponential backoff. Never logs secrets."""
    env = os.environ.copy()
    if not require_s3_creds:
        return env
    if env.get("GRAIL_BUNDLE") or (env.get("AWS_ACCESS_KEY_ID") and env.get("AWS_SECRET_ACCESS_KEY") and (env.get("GRAIL_MASTER_KEY") or env.get("ZEROFS_PASSWORD"))):
        return env
    if not pp_bin or not bundle_ref:
        raise RuntimeError("No credentials in the environment (set GRAIL_BUNDLE, or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY plus ZEROFS_PASSWORD or GRAIL_MASTER_KEY); failing closed.")
    delay = 1.0
    last_err = "unknown"
    for attempt in range(1, retries + 1):
        r = subprocess.run(
            [pp_bin, "read", bundle_ref, "--no-fallback"],
            capture_output=True, text=True, timeout=30,
        )
        val = (r.stdout or "").strip()
        if r.returncode == 0 and val.count(":") == 2 and len(val) > 40:
            env["GRAIL_BUNDLE"] = val
            return env
        last_err = f"attempt={attempt} rc={r.returncode}"
        if attempt < retries:
            time.sleep(delay)
            delay *= 2.0
    raise RuntimeError(f"Failed to load credential bundle via pp ({last_err}); failing closed.")


def _scan_dir(
    root: Path,
    out: List[Tuple[str, int, int]],
    excl_dirs: set,
    excl_exts: set,
    excl_names: set,
    max_file: int,
    is_agent: bool,
) -> None:
    try:
        with os.scandir(root) as it:
            for entry in it:
                name = entry.name
                if entry.is_dir(follow_symlinks=False):
                    if name in SKIP_DIRS:
                        continue
                    if not is_agent and (name in excl_dirs or name.startswith((".venv", "venv"))):
                        continue
                    _scan_dir(Path(entry.path), out, excl_dirs, excl_exts, excl_names, max_file, is_agent)
                elif entry.is_file(follow_symlinks=False):
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if not is_agent:
                        lname = name.lower()
                        ext = os.path.splitext(lname)[1]
                        if (
                            lname in excl_names
                            or ext in excl_exts
                            or lname.endswith((".db-wal", ".db-shm", ".sqlite-wal", ".sqlite-shm", ".sqlite3-wal", ".sqlite3-shm", "-wal", "-shm", ".lock"))
                            or st.st_size > max_file
                        ):
                            continue
                    out.append((entry.path, st.st_size, st.st_mtime_ns))
    except OSError:
        return


def dataset_fingerprint(ds: Dict[str, Any], filter_rules: Optional[Dict[str, Any]] = None) -> str:
    """Full recursive fingerprint over all dataset sources + SQLite WAL/SHM, honoring filter_rules."""
    fr = filter_rules or {}
    excl_dirs = set(fr.get("excluded_dirs", []))
    excl_exts = set(fr.get("excluded_exts", []))
    excl_names = set(fr.get("excluded_names", []))
    max_file = int(fr.get("max_single_file_bytes", 15 * 1024 * 1024))
    items: List[Tuple[str, int, int]] = []
    for src in ds.get("sources", []):
        is_agent = isinstance(src, dict) and src.get("filter_profile") == "agent_data"
        p = Path(src["path"] if isinstance(src, dict) else src)
        if not p.exists():
            continue
        if p.is_file():
            try:
                st = p.stat()
                if not is_agent:
                    lname = p.name.lower()
                    if lname in excl_names or p.suffix.lower() in excl_exts or st.st_size > max_file:
                        continue
                items.append((str(p), st.st_size, st.st_mtime_ns))
            except OSError:
                pass
        elif p.is_dir():
            _scan_dir(p, items, excl_dirs, excl_exts, excl_names, max_file, is_agent)
    for db in ds.get("sqlite_dbs", []):
        base = db["source"]
        for suf in ("", "-wal"):
            p = Path(base + suf)
            if p.exists():
                try:
                    st = p.stat()
                    items.append((str(p), st.st_size, st.st_mtime_ns))
                except OSError:
                    pass
    items.sort()
    h = hashlib.sha256()
    for path, sz, mt in items:
        h.update(f"{path}|{sz}|{mt}\n".encode("utf-8", errors="surrogateescape"))
    return h.hexdigest()


def run_json_cmd(cmd: List[str], env: Dict[str, str], timeout: int = 120) -> Tuple[int, Dict[str, Any]]:
    try:
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, {"ok": False, "error": f"command_timeout_{timeout}s", "cmd": cmd[:3]}
    data: Dict[str, Any] = {}
    txt = (r.stdout or "").strip()
    if txt:
        try:
            data = json.loads(txt)
        except json.JSONDecodeError:
            # Try last JSON object in stdout
            idx = txt.rfind("{")
            if idx >= 0:
                try:
                    data = json.loads(txt[idx:])
                except json.JSONDecodeError:
                    data = {"raw_stdout": txt[-300:]}
    return r.returncode, data


def load_state(path: Path) -> Dict[str, Any]:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"datasets": {}, "last_budget_check": 0, "last_fleet_class_a": 0}


def save_state(path: Path, state: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)



def reconcile_resume_epoch(
    grailctl: str, cfg_path: str, ds_id: str, host_id: str, ds_state: Dict[str, Any], env: Dict[str, str]
) -> Tuple[str, str]:
    """Adopt the current R2 epoch when an operator resume is processed.

    Resume used to only arm resume_accept_epoch, so an idle dataset (no dirty sync)
    kept a stale known_epoch until its source changed again. This records the epoch
    right away, using the existing read-only status check. It never mounts or promotes.

    The epoch is adopted only when the R2 owner is this host or absent, so an epoch
    owned by another host is never adopted. The adopted epoch is remembered in
    resume_epoch: the operator approved that epoch, and resume_accept_epoch then
    authorizes only it. resume_accept_epoch stays set because the next guarded sync
    still needs it: status reports fenced for an unmounted local volume whose registry
    epoch is older than the remote epoch (legitimate failback).
    A transient status failure or a foreign owner leaves known_epoch unchanged and
    sets resume_reconcile_pending so a later cycle retries.
    """
    safe, reason, st_json = check_standby_epoch_guard(grailctl, cfg_path, ds_id, host_id, ds_state, env)
    if st_json.get("_transient"):
        ds_state["resume_reconcile_pending"] = True
        return "deferred_transient", reason
    owner = st_json.get("r2_owner")
    if owner not in (None, host_id):
        # The operator resume cannot approve an epoch owned by another host. Revoke it,
        # so a later restart does not treat the leftover marker as a fresh resume.
        clear_resume_authorization(ds_state)
        return "rejected_foreign_owner", reason
    if st_json.get("r2_epoch") is None:
        ds_state["resume_reconcile_pending"] = True
        return "deferred_no_epoch", reason
    if "resume_prev_known" not in ds_state:
        # Keep the epoch recorded by the first resume of this pending authorization.
        ds_state["resume_prev_known"] = ds_state.get("known_epoch")
    ds_state["known_epoch"] = st_json.get("r2_epoch")
    ds_state["resume_epoch"] = st_json.get("r2_epoch")
    ds_state.pop("resume_reconcile_pending", None)
    return "adopted", reason


def clear_resume_authorization(ds_state: Dict[str, Any]) -> None:
    for key in ("resume_accept_epoch", "resume_epoch", "resume_prev_known", "resume_reconcile_pending"):
        ds_state.pop(key, None)


def resume_epoch_matches(ds_state: Dict[str, Any], st_json: Dict[str, Any]) -> bool:
    """A resume authorizes only the epoch it reconciled. An unreconciled resume
    (transient status failure or foreign owner at resume time) authorizes nothing."""
    if "resume_epoch" not in ds_state:
        return False
    r2_epoch = st_json.get("r2_epoch")
    return r2_epoch is not None and r2_epoch == ds_state.get("resume_epoch")


def resume_accepts_epoch_move(
    ds_state: Dict[str, Any], reason: str, st_json: Dict[str, Any], host_id: str
) -> bool:
    """epoch_moved_externally during an operator resume, only for the reconciled epoch."""
    return bool(
        ds_state.get("resume_accept_epoch")
        and reason.startswith("epoch_moved_externally")
        and st_json.get("r2_owner") in (None, host_id)
        and resume_epoch_matches(ds_state, st_json)
    )



def release_resume_transient_pause(ds_state: Dict[str, Any], outcome: str) -> None:
    """After a deferred resume reconciliation succeeds, release a pause that was caused
    by the transient status failure itself or by the guard seeing the stale pre-resume
    epoch while reconciliation was still pending. Only the reconciled epoch is released."""
    if outcome != "adopted":
        return
    paused = str(ds_state.get("paused_reason") or "")
    if paused.startswith("status_check_failed") or paused == (
        f"epoch_moved_externally:known={ds_state.get('resume_prev_known')},r2={ds_state.get('resume_epoch')}"
    ):
        ds_state.pop("paused_reason", None)
        ds_state.pop("paused_at", None)


def _read_json_file(path: Path) -> Optional[Dict[str, Any]]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _recorded_pid_alive(local: Dict[str, Any], role: str) -> bool:
    """Same identity check as the engine: pid alive and, if recorded, same starttime."""
    try:
        pid = int(local.get(role + "_pid") or 0)
    except (TypeError, ValueError):
        return True
    if pid <= 0:
        return False
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            stat = f.read()
    except (FileNotFoundError, ProcessLookupError):
        return False
    except OSError:
        return True
    expected = local.get(role + "_starttime")
    if expected is None:
        return True
    try:
        actual = int(stat[stat.rfind(")") + 2:].split()[19])
        return actual == int(expected)
    except (ValueError, IndexError):
        return True


def own_ambiguous_promotion(cfg_path: str, ds_id: str, host_id: str, ds_state: Dict[str, Any],
                            st: Dict[str, Any]) -> bool:
    """True only if durable local evidence proves this node committed the epoch now in owner.json.

    promote records its attempt in promote_handover.json (unique promote_id, target epoch,
    local epoch before the attempt, backend) before the owner CAS. The epoch is adopted only
    when owner.json carries exactly that promote_id and target epoch, is owned by this host,
    the attempt started from the epoch the daemon knows, the backend is the same, the volume
    is not mounted here, and the local registry is consistent with either the pre-attempt
    state (commit not yet recorded locally: lost response, killed promote) or with this exact
    committed promotion. Anything missing or contradictory keeps the pause.
    """
    try:
        if st.get("mounted") is not False or st.get("r2_owner") != host_id:
            return False
        # A fence from the registry status or the server log is independent evidence.
        if st.get("fenced") and st.get("fenced_epoch_lag_only") is not True:
            return False
        # An operator resume authorizes only the epoch it reconciled; never adopt past it here.
        if ds_state.get("resume_accept_epoch") or ds_state.get("resume_reconcile_pending"):
            return False
        known_epoch = ds_state.get("known_epoch")
        remote_id = st.get("r2_promote_id")
        r2_epoch = st.get("r2_epoch")
        if not isinstance(remote_id, str) or not remote_id or r2_epoch is None or known_epoch is None:
            return False
        cfg = _read_json_file(Path(cfg_path))
        if cfg is None:
            return False
        reg = os.environ.get("GRAIL_REGISTRY_DIR") or cfg.get("registry_dir")
        if not reg:
            host = os.environ.get("GRAIL_HOST_ID") or cfg.get("host_id") or os.uname().nodename
            reg = os.path.join(tempfile.gettempdir(), f"grail-state-{os.getuid()}", str(host))
        ws = Path(reg) / "workspaces" / ds_id
        transition = _read_json_file(ws / "promote_handover.json")
        local = _read_json_file(ws / "state.json")
        if transition is None or local is None:
            return False
        if transition.get("host_id") != host_id or transition.get("promote_id") != remote_id:
            return False
        if int(transition.get("target_epoch")) != int(r2_epoch):
            return False
        pre = transition.get("local_epoch")
        if pre is None or int(known_epoch) not in (int(pre), int(r2_epoch)):
            return False
        backend = transition.get("backend")
        if not isinstance(backend, dict):
            return False
        for field, key, strip in (("s3_endpoint", "s3_endpoint", "/"), ("s3_bucket", "bucket", None),
                                  ("s3_prefix", "prefix", "/")):
            saved, current = backend.get(field), cfg.get(key)
            if saved is None or current is None:
                return False
            saved, current = str(saved), str(current)
            if strip:
                saved, current = saved.strip(strip), current.strip(strip)
            if saved != current:
                return False
        if local.get("host_id") != host_id or local.get("status") == "fenced":
            return False
        # A registry recorded on another backend is not evidence for this one.
        for field, key, strip in (("s3_endpoint", "s3_endpoint", "/"), ("s3_bucket", "bucket", None),
                                  ("s3_prefix", "prefix", "/")):
            if field not in local and not (field == "s3_bucket" and "bucket" in local):
                continue
            saved = local.get(field, local.get("bucket"))
            current = cfg.get(key)
            if saved is None or current is None:
                return False
            saved, current = str(saved), str(current)
            if strip:
                saved, current = saved.strip(strip), current.strip(strip)
            if saved != current:
                return False
        # No recorded writer, mount or watchdog may still be alive.
        if any(_recorded_pid_alive(local, role) for role in ("srv", "mnt", "watchdog")):
            return False
        local_epoch = local.get("epoch")
        if local_epoch is None:
            return False
        if st.get("local_epoch") is None or int(st["local_epoch"]) != int(local_epoch):
            return False
        if int(local_epoch) == int(pre):
            return True
        # Local state already records this exact committed promotion: only consistent
        # when status does not report the volume as fenced.
        return (int(local_epoch) == int(r2_epoch) and local.get("promoting_id") == remote_id
                and not st.get("fenced"))
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def zfs_status_as_authority(st: Dict[str, Any]) -> Dict[str, Any]:
    """Map a backend=zfs status onto the authority fields the epoch guard reads.

    S3 status carries r2_ok/r2_owner/r2_epoch/local_epoch. A ZFS dataset keeps its owner
    record in the local epoch authority (owner_record) and its mounted epoch in the
    org.keelstate:epoch property. Without this mapping every ZFS dataset in a mixed fleet
    fails the guard as status_check_failed and is never synced. S3 status is returned as is.
    """
    if not isinstance(st, dict) or st.get("backend") != "zfs" or "r2_ok" in st:
        return st
    rec = st.get("owner_record") if isinstance(st.get("owner_record"), dict) else None
    out = dict(st)
    out["r2_ok"] = bool(st.get("ok"))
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
    # A mounted dataset whose property epoch is behind the owner record lost ownership.
    out["fenced"] = bool(out["mounted"] and out["local_epoch"] is not None
                         and out["r2_epoch"] is not None and out["local_epoch"] < out["r2_epoch"])
    return out


def check_standby_epoch_guard(
    grailctl: str, cfg_path: str, ds_id: str, host_id: str, ds_state: Dict[str, Any], env: Dict[str, str]
) -> Tuple[bool, str, Dict[str, Any]]:
    """Read-only S3 status check before sync/mount. Returns (safe_to_sync, reason, status_json)."""
    rc, st = run_json_cmd([grailctl, "status", "--config", cfg_path, "--dataset", ds_id, "--json"], env=env, timeout=30)
    st = zfs_status_as_authority(st)
    if rc != 0 or not st.get("r2_ok"):
        return False, f"status_check_failed_rc={rc}", dict(st, _transient=True)

    r2_owner = st.get("r2_owner")
    r2_epoch = st.get("r2_epoch")
    known_epoch = ds_state.get("known_epoch")
    if (ds_state.get("resume_accept_epoch") and "resume_epoch" in ds_state
            and "resume_prev_known" in ds_state
            and st.get("mounted") is False
            and st.get("local_epoch") is not None and r2_epoch is not None
            and int(st["local_epoch"]) < int(r2_epoch)):
        # While a reconciled operator resume is pending and the volume is not mounted
        # here, compare against the epoch the daemon knew before the resume. The guard
        # then reports epoch_moved_externally as it did before resume reconciliation
        # existed, so a legitimate failback (status fenced because the remote epoch is
        # above the unmounted local registry epoch) is judged the same way. A mounted
        # volume keeps the reconciled known_epoch, so a fenced mounted writer is reported.
        known_epoch = ds_state.get("resume_prev_known")
        if known_epoch is None:
            # No known_epoch was recorded before the resume, so there is no earlier
            # epoch to compare with. Compare against the local registry epoch instead:
            # it is below the remote epoch here, so the guard reports
            # epoch_moved_externally and the resume accepts only its reconciled epoch.
            known_epoch = int(st["local_epoch"])

    if r2_owner and r2_owner != host_id:
        return False, f"standby_took_over:owner={r2_owner},epoch={r2_epoch}", st
    if ds_state.get("resume_accept_epoch") or ds_state.get("resume_reconcile_pending"):
        # A resume may accept a clean failback, where only the unmounted local registry
        # lags behind. Recorded fences, fences in the server log and lease expiry are
        # independent evidence and stay paused, with or without a recorded known_epoch
        # and whether or not the remote owner is present.
        local_epoch = st.get("local_epoch")
        lagged = (local_epoch is not None and r2_epoch is not None
                  and int(local_epoch) < int(r2_epoch))
        moved = known_epoch is not None and r2_epoch is not None and r2_epoch > known_epoch
        genuine = bool(
            st.get("fenced_reason")
            or st.get("remount_required")
            or st.get("mount_state") in ("fenced", "lease_expired", "remount_required")
            or (st.get("fenced") and st.get("fenced_epoch_lag_only") is False)
        )
        if genuine and (lagged or moved):
            return False, f"local_mount_fenced:epoch={r2_epoch}", st
    if known_epoch is not None and r2_epoch is not None and r2_epoch > known_epoch:
        if known_epoch != ds_state.get("known_epoch") or not own_ambiguous_promotion(
                cfg_path, ds_id, host_id, ds_state, st):
            return False, f"epoch_moved_externally:known={known_epoch},r2={r2_epoch}", st
        # Our own committed promotion whose result this daemon never recorded.
        st = dict(st, _adopt_own_epoch=r2_epoch)
    if st.get("fenced"):
        # Status reports fenced for an unmounted local registry whose epoch is older than
        # the remote epoch. That is expected right after our own committed promotion whose
        # result was not recorded locally; the same exact proof keeps it from pausing.
        known_now = ds_state.get("known_epoch")
        if (st.get("mounted") is False and r2_owner == host_id
                and known_now is not None and r2_epoch is not None
                and (st.get("_adopt_own_epoch") == r2_epoch or int(known_now) == int(r2_epoch))
                and st.get("local_epoch") is not None and int(st["local_epoch"]) < int(r2_epoch)
                and own_ambiguous_promotion(cfg_path, ds_id, host_id, ds_state, st)):
            return True, "ok", st
        return False, f"local_mount_fenced:epoch={r2_epoch}", st
    return True, "ok", st


LEDGER_GLOBS = _kp.ledger_globs()


def _month() -> str:
    return time.strftime("%Y-%m", time.gmtime())


def local_ledgers_usage() -> Tuple[int, int, Dict[str, Tuple[int, int]]]:
    """Sum Class A and Class B across all local Keelstate usage ledgers on this box (prod + canary registries)."""
    import glob
    total = 0
    total_b = 0
    per: Dict[str, Tuple[int, int]] = {}
    seen = set()
    for g in LEDGER_GLOBS:
        for p in glob.glob(g):
            rp = os.path.realpath(p)
            if rp in seen:
                continue
            seen.add(rp)
            try:
                d = json.loads(Path(p).read_text(encoding="utf-8"))
                t = d.get("months", {}).get(_month(), {}).get("total", {})
                v = int(t.get("class_a", 0))
                vb = int(t.get("class_b", 0))
            except Exception:
                continue
            per[rp] = (v, vb)
            total += v
            total_b += vb
    return total, total_b, per


def _tier_for(used: int, soft: int, hard: int) -> int:
    if used < soft * 0.75:
        return 0
    if used < soft:
        return 1
    if used < hard * 0.85:
        return 2
    if used < hard:
        return 3
    return 4


TIER_NAMES = ["normal", "slow_15m", "backoff_30m", "backoff_60m", "paused_hard_limit"]
TIER_INTERVALS = [0, 900, 1800, 3600]


# Priority-lane cadence comes from `keelstate cadence --priority` (0 S3 operations).
PRIORITY_FALLBACK_INTERVAL_SECS = 90
PRIORITY_FALLBACK_DEBOUNCE_SECS = 30
PRIORITY_FALLBACK_MAX_DIRTY_AGE_SECS = 90


def parse_cadence_result(rc: int, data: Any) -> Dict[str, Any]:
    """Interpret `keelstate cadence --priority --json`.

    Returns {"status": "ok" | "paused" | "unavailable", ...}.
    rc=7 (or admitted=false) means the budget guard pauses syncs. Anything that is not a
    usable answer (command missing, crash, unparsable output, missing interval) is
    "unavailable", and the caller falls back to the fixed 90 s priority interval.
    """
    cad = data.get("cadence") if isinstance(data, dict) else None
    if rc == 7 or (isinstance(cad, dict) and cad.get("admitted") is False):
        return {"status": "paused", "rc": rc,
                "reason": (cad or {}).get("reason") if isinstance(cad, dict) else None}
    if rc != 0 or not isinstance(cad, dict):
        return {"status": "unavailable", "rc": rc, "reason": f"cadence_rc={rc}"}

    def _pos_int(v: Any) -> Optional[int]:
        if isinstance(v, bool) or v is None:
            return None
        try:
            n = int(float(v))
        except (TypeError, ValueError):
            return None
        return n if n > 0 else None

    interval = _pos_int(cad.get("effective_interval_secs"))
    if interval is None:
        return {"status": "unavailable", "rc": rc, "reason": "cadence_missing_interval"}
    return {
        "status": "ok",
        "rc": rc,
        "interval_secs": interval,
        "debounce_secs": _pos_int(cad.get("effective_debounce_secs")),
        "max_dirty_age_secs": _pos_int(cad.get("effective_max_dirty_age_secs")),
        "tier": cad.get("tier"),
    }


def fallback_priority_cadence(reason: str) -> Dict[str, Any]:
    return {
        "status": "fallback",
        "reason": reason,
        "interval_secs": PRIORITY_FALLBACK_INTERVAL_SECS,
        "debounce_secs": PRIORITY_FALLBACK_DEBOUNCE_SECS,
        "max_dirty_age_secs": PRIORITY_FALLBACK_MAX_DIRTY_AGE_SECS,
    }


def budget_policy(used: int, base_interval: int, soft: int, hard: int,
                  used_b: int = 0, soft_b: int = 7000000, hard_b: int = 9500000) -> Tuple[Optional[int], str]:
    """Budget-aware cadence driven by the worse of Class A and Class B usage.
    Returns (min_interval_secs or None to pause syncs, tier)."""
    tier = max(_tier_for(used, soft, hard), _tier_for(used_b, soft_b, hard_b))
    if tier == 4:
        return None, TIER_NAMES[4]
    return max(base_interval, TIER_INTERVALS[tier]), TIER_NAMES[tier]


def log_event(log_path: Optional[Path], event: Dict[str, Any]) -> None:
    if not log_path:
        return
    event = dict(event)
    event["ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    try:
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    except OSError:
        pass


def _note_failure(ds_st: Dict[str, Any], now: float) -> None:
    """Exponential backoff after promote/export failure (prevents retry storms)."""
    f = int(ds_st.get("failures", 0)) + 1
    ds_st["failures"] = f
    ds_st["last_attempt_ts"] = now
    ds_st["next_retry_ts"] = now + min(1800, 60 * (2 ** min(5, f - 1)))


def acquire_singleton(lock_path: Path):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


def main() -> int:
    ap = argparse.ArgumentParser(description="Keelstate change-triggered sync daemon")
    ap.add_argument("--manifest", default=DEFAULT_MANIFEST)
    ap.add_argument("--config", default=_kp.default_config(), help="keelstate config JSON path")
    ap.add_argument("--target-root", default=None, help="Mount root (default: mount_root from the config)")
    ap.add_argument("--state-file", default=_kp.default_state_file(), help="Persistent watcher state JSON")
    ap.add_argument("--grailctl", default=DEFAULT_GRAILCTL)
    ap.add_argument("--migrate-script", default=DEFAULT_MIGRATE)
    ap.add_argument("--pp-bin", default=DEFAULT_PP_BIN)
    ap.add_argument("--bundle-ref", default=DEFAULT_BUNDLE_REF)
    ap.add_argument("--dataset", action="append", default=[], help="Restrict to specific dataset_id(s)")
    ap.add_argument("--debounce-secs", type=int, default=90)
    ap.add_argument("--max-dirty-age-secs", type=int, default=300, help="Guarantees flush within this many seconds of first change")
    ap.add_argument("--min-sync-interval-secs", type=int, default=300)
    ap.add_argument("--idle-unmount-secs", type=int, default=1800)
    ap.add_argument("--max-hot-mounts", type=int, default=6)
    ap.add_argument("--poll-secs", type=int, default=15)
    ap.add_argument("--abort-class-a", type=int, default=680000, help="Soft budget: above this, cadence backs off (does not freeze)")
    ap.add_argument("--hard-class-a", type=int, default=950000, help="Hard budget: pause syncs above this")
    ap.add_argument("--soft-class-b", type=int, default=7000000, help="Class B soft budget (free tier 10M/month)")
    ap.add_argument("--hard-class-b", type=int, default=9500000, help="Class B hard budget: pause syncs above this")
    ap.add_argument("--soft-storage-bytes", type=int, default=8000000000, help="R2 storage soft budget (default 8.0 GB of 10 GB free tier)")
    ap.add_argument("--hard-storage-bytes", type=int, default=9500000000, help="R2 storage hard budget: pause syncs above this (default 9.5 GB)")
    ap.add_argument("--scrub-interval-secs", type=int, default=86400, help="Periodic cheap hash scrub interval per dataset (default 24h; 0=off)")
    ap.add_argument("--scrub-hash-max", type=int, default=50, help="Max unchanged files to SHA-256 scrub per daily scrub (0=off)")
    ap.add_argument("--priority-dataset", action="append", default=[], help="Dataset ID(s) eligible for faster priority-lane sync when warm & budget normal")
    ap.add_argument("--priority-interval-secs", type=int, default=None, help="Fixed min sync interval for warm priority datasets in normal budget tier (default: taken from `keelstate cadence --priority`, 30 s with the budget guard; 90 s if cadence is unavailable)")
    ap.add_argument("--priority-debounce-secs", type=int, default=None, help="Debounce window for warm priority datasets in normal budget tier (default: from cadence, else 30)")
    ap.add_argument("--priority-max-dirty-age-secs", type=int, default=None, help="Max dirty age for warm priority datasets in normal budget tier (default: from cadence, else 90)")
    ap.add_argument("--no-priority-cadence", action="store_true", help="Do not ask `keelstate cadence --priority`; use the fixed priority interval (90 s unless --priority-interval-secs is set)")
    ap.add_argument("--aggregate-interval-secs", type=int, default=3600, help="How often to publish/aggregate fleet usage via S3")
    ap.add_argument("--promote-profile", choices=["default", "mirror"], default="default", help="mirror = cheap-sync copy profile (engine >= 6676b30)")
    ap.add_argument("--live-manifest", help="Published manifest when seeding from a staged copy")
    ap.add_argument("--require-mounted", action="store_true", help="Fail if a roster seed loses its local mount")
    ap.add_argument("--cheap-flags", action="store_true", help="Use --reuse-if-owner and flush --skip-owner-update (engine >= 6676b30)")
    ap.add_argument("--log-file", default=None, help="JSONL event log (default: <state-file dir>/watch-sync-events.jsonl)")
    ap.add_argument("--lock-file", default=None, help="Singleton lock (default: <state-file>.lock)")
    ap.add_argument("--mode", choices=["once", "watch"], default="once")
    ap.add_argument("--resume-dataset", action="append", default=[], help="Clear paused_standby_took_over for dataset_id")
    args = ap.parse_args()
    if not args.target_root:
        try:
            args.target_root = json.loads(Path(args.config).read_text()).get("mount_root")
        except Exception:
            args.target_root = None
        if not args.target_root:
            ap.error("--target-root is required unless mount_root is set in the config")


    cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
    host_id = os.environ.get("GRAIL_HOST_ID") or cfg.get("host_id") or os.uname().nodename
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    # A failed onboarding can leave mounted datasets outside the published roster.
    live_path = Path(args.live_manifest or args.manifest)
    protected = set()
    try:
        pending = json.loads(Path(str(live_path) + ".pending.json").read_text())
    except FileNotFoundError:
        pass
    else:
        live = json.loads(live_path.read_text()) if args.live_manifest else manifest
        protected = {e["dataset_id"] for e in pending.get("entries", [])}
        protected.difference_update(d["dataset_id"] for d in live["datasets"])
    filter_rules = manifest.get("filter_rules", {})
    datasets = [d for d in manifest["datasets"] if not d.get("retired")]
    if args.dataset:
        wanted = set(args.dataset)
        datasets = [d for d in manifest["datasets"] if d["dataset_id"] in wanted and not d.get("retired")]
    priority_ids = set(args.priority_dataset or []) | {d["dataset_id"] for d in datasets if d.get("priority")}
    manifest_storage_bytes = sum(int(d.get("total_size_bytes") or 0) for d in manifest["datasets"] if not d.get("retired"))

    state_path = Path(args.state_file)
    lock_path = Path(args.lock_file) if args.lock_file else state_path.with_suffix(state_path.suffix + ".lock")
    lock_fd = acquire_singleton(lock_path)
    if lock_fd is None:
        print(json.dumps({"ok": False, "error": "another keelstate-watch-sync instance holds the lock", "lock": str(lock_path)}))
        return 9
    log_path = Path(args.log_file) if args.log_file else state_path.parent / "watch-sync-events.jsonl"

    ds_backends = resolve_fleet_backends(cfg, datasets)
    has_s3 = any(b != "zfs" for b in ds_backends.values()) if ds_backends else (str(os.environ.get("GRAIL_BACKEND") or cfg.get("backend") or "s3_zerofs") != "zfs")
    s3_dataset_count = sum(1 for b in ds_backends.values() if b != "zfs")
    env = load_bundle_once(args.pp_bin, args.bundle_ref, require_s3_creds=has_s3)
    state = load_state(state_path)
    log_event(log_path, {"event": "start", "pid": os.getpid(), "mode": args.mode})

    for ds_id in args.resume_dataset:
        if ds_id in state["datasets"]:
            state["datasets"][ds_id].pop("paused_reason", None)
            # Operator explicitly resumes after failback: accept the current epoch on next check.
            state["datasets"][ds_id]["resume_accept_epoch"] = True
            state["datasets"][ds_id].pop("resume_epoch", None)
            state["datasets"][ds_id].pop("next_retry_ts", None)
            outcome, why = reconcile_resume_epoch(
                args.grailctl, args.config, ds_id, host_id, state["datasets"][ds_id], env
            )
            log_event(log_path, {"event": "resume_epoch_reconcile", "dataset": ds_id, "epoch_reconcile": outcome,
                                 "reason": str(why)[:160], "known_epoch": state["datasets"][ds_id].get("known_epoch")})

    def priority_cadence() -> Dict[str, Any]:
        """Priority-lane interval from `keelstate cadence --priority`, with fallback to 90 s."""
        if args.no_priority_cadence or args.priority_interval_secs is not None:
            res = fallback_priority_cadence("fixed_by_flag")
            res["status"] = "fixed"
        elif not priority_ids:
            res = fallback_priority_cadence("no_priority_datasets")
        elif not has_s3:
            res = fallback_priority_cadence("zfs_only_fleet")
            res["status"] = "fixed"
        else:
            cmd = [args.grailctl, "cadence", "--priority", "--config", args.config, "--json"]
            ua = state.get("budget_used_class_a")
            ub = state.get("budget_used_class_b")
            if isinstance(ua, (int, float)) and isinstance(ub, (int, float)) and not state.get("budget_usage_error"):
                cmd += ["--fleet-class-a", str(int(ua)), "--fleet-class-b", str(int(ub))]
            try:
                rc, data = run_json_cmd(cmd, env=env, timeout=30)
                res = parse_cadence_result(rc, data)
            except Exception as ex:  # never let cadence break the sync loop
                res = {"status": "unavailable", "reason": f"cadence_error={type(ex).__name__}"}
            if res["status"] == "unavailable":
                fb = fallback_priority_cadence(res.get("reason") or "cadence_unavailable")
                res = fb
            elif res["status"] == "ok":
                if res.get("debounce_secs") is None:
                    res["debounce_secs"] = PRIORITY_FALLBACK_DEBOUNCE_SECS
                if res.get("max_dirty_age_secs") is None:
                    res["max_dirty_age_secs"] = PRIORITY_FALLBACK_MAX_DIRTY_AGE_SECS
        if args.priority_interval_secs is not None:
            res["interval_secs"] = args.priority_interval_secs
        if args.priority_debounce_secs is not None:
            res["debounce_secs"] = args.priority_debounce_secs
        if args.priority_max_dirty_age_secs is not None:
            res["max_dirty_age_secs"] = args.priority_max_dirty_age_secs
        prev = state.get("priority_cadence") or {}
        if (prev.get("status"), prev.get("interval_secs")) != (res.get("status"), res.get("interval_secs")):
            log_event(log_path, {"event": "priority_cadence", "status": res.get("status"),
                                 "interval_secs": res.get("interval_secs"), "reason": res.get("reason"),
                                 "tier": res.get("tier")})
        state["priority_cadence"] = res
        return res

    def check_budget_ok(now: float) -> Tuple[bool, int]:
        """Account-scope budget: prod fleet aggregate (all hosts, this prefix) + other local
        Keelstate ledgers on this host (canary registries). Rolls over cleanly on UTC month boundary."""
        if not has_s3:
            state["budget_tier"] = "normal"
            state["budget_used_class_a"] = 0
            state["budget_used_class_b"] = 0
            state["budget_gc_reserve_class_a"] = 0
            state["last_budget_check"] = now
            state.pop("budget_usage_error", None)
            return True, 0
        cur_month = _month()
        if state.get("budget_month") != cur_month:
            # Clean UTC monthly rollover: clear prior month's fleet totals and force immediate re-aggregate.
            state["budget_month"] = cur_month
            state["fleet_class_a"] = 0
            state["fleet_class_b"] = 0
            state["fleet_local_class_a_at_check"] = 0
            state["fleet_local_class_b_at_check"] = 0
            state["last_aggregate_check"] = 0
            state["last_aggregate_attempt"] = 0
            log_event(log_path, {"event": "budget_month_rollover", "month": cur_month})
        last_agg_try = float(state.get("last_aggregate_attempt") or state.get("last_aggregate_check") or 0)
        agg_backoff = 300 if state.get("budget_usage_error") else args.aggregate_interval_secs
        if (now - last_agg_try) >= agg_backoff or not state.get("last_aggregate_attempt"):
            state["last_aggregate_attempt"] = now
            rc, u = run_json_cmd([args.grailctl, "usage", "--config", args.config, "--aggregate", "--json"], env=env, timeout=60)
            if rc != 0:
                reason = str(u.get("reason") or u.get("error") or "")
                state["budget_usage_error"] = f"usage_aggregate_failed_rc={rc}:{reason[:80]}"
                if rc == 5 and "corrupt_usage_ledger" in reason:
                    state["budget_corrupt_ledger"] = True
            else:
                state.pop("budget_corrupt_ledger", None)
                state.pop("budget_usage_error", None)
                ft = (u.get("fleet") or {}).get("fleet_total", {})
                lt = (u.get("local") or {}).get("total", {})
                state["fleet_class_a"] = int(ft.get("class_a") or lt.get("class_a") or 0)
                state["fleet_class_b"] = int(ft.get("class_b") or lt.get("class_b") or 0)
                state["fleet_local_class_a_at_check"] = int(lt.get("class_a") or 0)
                state["fleet_local_class_b_at_check"] = int(lt.get("class_b") or 0)
                state["last_aggregate_check"] = now
        # Between hourly aggregates, track this host's own growth from the local ledger (no S3 ops).
        ledgers_a, ledgers_b, per = local_ledgers_usage()
        prod_ledger_path = os.path.realpath(os.path.join(cfg.get("registry_dir", ""), "r2_usage.json"))
        prod_a, prod_b = next((v for k, v in per.items() if k == prod_ledger_path), (0, 0))
        other_a = max(0, ledgers_a - prod_a)
        other_b = max(0, ledgers_b - prod_b)
        growth_a = max(0, prod_a - int(state.get("fleet_local_class_a_at_check", prod_a)))
        growth_b = max(0, prod_b - int(state.get("fleet_local_class_b_at_check", prod_b)))
        used = int(state.get("fleet_class_a", 0)) + growth_a + other_a
        used_b = int(state.get("fleet_class_b", 0)) + growth_b + other_b
        # Account-wide Cloudflare reconciliation floor:
        # - Ops (Class A/B) reset monthly at UTC rollover; same-month floor is strictly monotonic.
        # - Storage (10 GB free tier) NEVER resets monthly; retained across UTC month boundaries.
        cf_floor_a = 0
        cf_floor_b = 0
        used_storage = max(manifest_storage_bytes, int(state.get("cf_last_valid_storage_bytes") or 0))
        prev_fl = state.get("cf_last_valid_floor") or {}
        if prev_fl.get("month") == cur_month:
            cf_floor_a = int(prev_fl.get("a") or 0)
            cf_floor_b = int(prev_fl.get("b") or 0)
        cf_rec_p = state_path.parent / "cf-reconcile.json"
        if cf_rec_p.exists():
            try:
                cf_rec = json.loads(cf_rec_p.read_text(encoding="utf-8"))
                if cf_rec.get("ok", True):
                    rec_stor = int(cf_rec.get("effective_storage_bytes") or cf_rec.get("cf_storage_bytes") or 0)
                    if rec_stor > 0:
                        state["cf_last_valid_storage_bytes"] = rec_stor
                        used_storage = max(manifest_storage_bytes, rec_stor)
                    if cf_rec.get("month") == cur_month:
                        cf_growth_a = max(0, ledgers_a - int(cf_rec.get("local_ledgers_class_a_at_reconcile", ledgers_a)))
                        cf_growth_b = max(0, ledgers_b - int(cf_rec.get("local_ledgers_class_b_at_reconcile", ledgers_b)))
                        cf_floor_a = max(cf_floor_a, int(cf_rec.get("cf_account_class_a", 0)) + cf_growth_a)
                        cf_floor_b = max(cf_floor_b, int(cf_rec.get("cf_account_class_b", 0)) + cf_growth_b)
                        state["cf_last_valid_floor"] = {
                            "month": cur_month, "a": cf_floor_a, "b": cf_floor_b, "storage_bytes": used_storage,
                            "reconciled_ts": cf_rec.get("reconciled_ts"),
                        }
            except Exception:
                pass
        used = max(used, cf_floor_a)
        used_b = max(used_b, cf_floor_b)
        state["budget_used_storage_bytes"] = used_storage
        state["budget_storage_limit_bytes"] = 10_000_000_000
        # ZeroFS orphan sweep: ~256 Class A LIST per volume per day if the volume is
        # mounted across a sweep or remounted after an interrupted sweep.
        # Reserve the rest of this month so the cadence backs off before the sweep bill lands.
        import calendar, datetime as _dt
        today = _dt.datetime.now(_dt.timezone.utc).date()
        days_left = calendar.monthrange(today.year, today.month)[1] - today.day + 1
        gc_reserve = s3_dataset_count * 256 * days_left
        used = used + gc_reserve
        state["budget_gc_reserve_class_a"] = gc_reserve
        state["last_budget_check"] = now
        state["budget_used_class_a"] = used
        state["budget_used_class_b"] = used_b
        state["budget_breakdown"] = {"prod_fleet_a": state.get("fleet_class_a"), "prod_fleet_b": state.get("fleet_class_b"),
                                     "local_growth_a": growth_a, "local_growth_b": growth_b,
                                     "other_local_a": other_a, "other_local_b": other_b,
                                     "gc_reserve_a": gc_reserve}
        save_state(state_path, state)
        interval, tier = budget_policy(used, args.min_sync_interval_secs, args.abort_class_a, args.hard_class_a,
                                       used_b, args.soft_class_b, args.hard_class_b)
        if state.get("budget_corrupt_ledger"):
            state["budget_tier"] = "corrupt_usage_ledger"
            state["budget_effective_interval_secs"] = None
            return False, int(state.get("budget_used_class_a") or 0)
        if state.get("budget_usage_error") and not state.get("fleet_class_a") and not state.get("last_aggregate_check"):
            # Fail closed: no successful usage reading yet, do not assume budget is free.
            state["budget_tier"] = "usage_unknown"
            state["budget_effective_interval_secs"] = None
            return False, used
        if used_storage >= args.hard_storage_bytes:
            state["budget_tier"] = "paused_storage_hard_limit"
            state["budget_effective_interval_secs"] = None
            return False, used
        if used_storage >= args.soft_storage_bytes and interval is not None:
            interval = max(interval, 1800)
            if tier == "normal":
                tier = "storage_soft_backoff"
        state["budget_tier"] = tier
        state["budget_effective_interval_secs"] = interval
        save_state(state_path, state)
        return interval is not None, used

    def _recent_sync_count(ds_id: str, now_ts: float, window_s: float = 3600.0) -> int:
        hist = state["datasets"].get(ds_id, {}).get("recent_sync_ts") or []
        return sum(1 for t in hist if (now_ts - float(t)) <= window_s)

    def _evict_key(ds_id: str, now_ts: float) -> Tuple[int, int, float]:
        # Priority-aware LFU-weighted LRU: keep warm priority datasets & hot bots ahead of cold one-off syncs.
        is_prio = 1 if ds_id in priority_ids else 0
        return (is_prio, _recent_sync_count(ds_id, now_ts, 3600.0), float(state["datasets"].get(ds_id, {}).get("last_sync_ts", 0.0)))

    def active_mounts_map() -> Dict[str, float]:
        return {k: max(float(v.get("last_sync_ts") or 0.0), float(v.get("last_mount_ts") or 0.0)) for k, v in state["datasets"].items() if v.get("mounted")}

    def adaptive_min_interval(ds: Dict[str, Any], base_eff: int, now_ts: float) -> int:
        # Count distinct active datasets in last 30 min; when > max_hot_mounts, stretch interval smoothly
        # so 3+ active bots degrade gracefully instead of thrashing cold mounts every 5 min.
        active_30m = sum(1 for k in state["datasets"] if _recent_sync_count(k, now_ts, 1800.0) > 0)
        eff = base_eff
        if active_30m > args.max_hot_mounts and args.max_hot_mounts > 0:
            eff = max(base_eff, min(1800, int(base_eff * active_30m / args.max_hot_mounts)))
        # Large datasets (>=10k files, e.g. a dataset with 50k files) get a 900s floor to avoid heavy cold cycles.
        if int(ds.get("total_files") or 0) >= 10000:
            eff = max(eff, 900)
        return eff

    # Deferred PITR: grailctl suppresses snapshots inside the cadence window.
    # Keep the unfinished snapshot independent of the source dirty flags.
    def pitr_context(ds_id: str):
        try:
            current_cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
            datasets_cfg = current_cfg.get("datasets") or {}
            if isinstance(datasets_cfg, list):
                row = next((dict(d) for d in datasets_cfg if isinstance(d, dict) and d.get("id") == ds_id), {})
            elif isinstance(datasets_cfg, dict):
                row = datasets_cfg.get(ds_id) or {}
            else:
                row = {}
            enabled = row.get("pitr_enabled", False)
            if isinstance(enabled, str):
                enabled = enabled.strip().lower() in ("1", "true", "yes", "on")
            if not enabled or not row.get("pitr_source_dir"):
                return None
            # Same precedence as grailctl: GRAIL_REGISTRY_DIR, config, then default.
            reg = os.environ.get("GRAIL_REGISTRY_DIR") or current_cfg.get("registry_dir")
            if not reg:
                host = os.environ.get("GRAIL_HOST_ID") or current_cfg.get("host_id") or os.uname().nodename
                reg = os.path.join(tempfile.gettempdir(), f"grail-state-{os.getuid()}", str(host))
            p = Path(reg) / "workspaces" / ds_id / "state.json"
            vol = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(vol, dict) or not isinstance(row, dict):
                return None
            return row, vol
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None

    def pitr_configured(ds_id: str) -> bool:
        """True if PITR is enabled for the dataset, or the config cannot be read."""
        try:
            current_cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return True
        if not isinstance(current_cfg, dict):
            return True
        datasets_cfg = current_cfg.get("datasets") or {}
        if isinstance(datasets_cfg, list):
            row = next((d for d in datasets_cfg if isinstance(d, dict) and d.get("id") == ds_id), {})
        elif isinstance(datasets_cfg, dict):
            row = datasets_cfg.get(ds_id) or {}
        else:
            row = {}
        if not isinstance(row, dict):
            return False
        enabled = row.get("pitr_enabled", False)
        if isinstance(enabled, str):
            enabled = enabled.strip().lower() in ("1", "true", "yes", "on")
        return bool(enabled and row.get("pitr_source_dir"))

    def now_pending_fallback() -> float:
        return time.time()

    def _pitr_num_valid(value: Any) -> bool:
        try:
            return value is not None and not isinstance(value, bool) and math.isfinite(float(value))
        except (TypeError, ValueError, OverflowError):
            return False

    def _pitr_num(value: Any) -> float:
        if isinstance(value, bool):
            return 0.0
        try:
            num = float(value or 0.0)
        except (TypeError, ValueError, OverflowError):
            return 0.0
        return num if math.isfinite(num) else 0.0

    def pitr_pending(ds_id: str) -> Optional[float]:
        if ds_id not in {d["dataset_id"] for d in datasets}:
            return None
        ctx = pitr_context(ds_id)
        if ctx is None:
            return None
        row, vol = ctx
        ds_st = state["datasets"].setdefault(ds_id, {})
        snap = _pitr_num(vol.get("pitr_last_snapshot_ts"))
        marker = ds_st.get("pitr_pending")
        if isinstance(marker, dict):
            if marker.get("baseline_unknown"):
                # Baseline could not be read around the export. Only a snapshot taken
                # at or after the pending intent proves completion.
                since_ok = _pitr_num_valid(marker.get("since"))
                if snap and since_ok and snap >= _pitr_num(marker.get("since")):
                    ds_st.pop("pitr_pending", None)
                    ds_st.pop("pitr_retry_ts", None)
                    ds_st.pop("pitr_failures", None)
                    ds_st.pop("pitr_rc6_retries", None)
                    ds_st.pop("pitr_force_cold", None)
                else:
                    return _pitr_num(marker.get("since")) or now_pending_fallback()
            elif (
                snap > _pitr_num(marker.get("snapshot_before"))
                and _pitr_num_valid(marker.get("snapshot_before"))
            ):
                ds_st.pop("pitr_pending", None)
                ds_st.pop("pitr_retry_ts", None)
                ds_st.pop("pitr_failures", None)
                ds_st.pop("pitr_rc6_retries", None)
                ds_st.pop("pitr_force_cold", None)
            else:
                return _pitr_num(marker.get("since")) or now_pending_fallback()
        # Discover work left by the previous daemon, including already unmounted volumes.
        # A flush happens before its snapshot hook; flushed_at is truncated to seconds.
        try:
            flushed = vol.get("flushed_at")
            if flushed:
                ft = _pitr_datetime.datetime.fromisoformat(str(flushed)).timestamp()
                if not snap or ft > snap:
                    return ft
        except (ValueError, TypeError, OverflowError):
            pass
        return None

    def pitr_retry(ds_id: str, reason: str, rc: Optional[int] = None) -> None:
        ds_st = state["datasets"].setdefault(ds_id, {})
        n = int(ds_st.get("pitr_failures") or 0) + 1
        ds_st["pitr_failures"] = n
        delay = min(900, 60 * (2 ** min(n - 1, 4)))
        ds_st["pitr_retry_ts"] = time.time() + delay
        log_event(log_path, {"event": "pitr_deferred_retry", "dataset": ds_id, "reason": reason, "rc": rc, "retry_in_s": delay})
        save_state(state_path, state)

    def export_journal_open(ds_id: str) -> bool:
        # An interrupted export leaves in-progress.json until the next export rolls it back.
        try:
            override = os.environ.get("GRAIL_EXPORT_JOURNAL_DIR")
            root = Path(override) if override else Path(args.manifest).resolve().parent / "state" / "export-journal"
            base = root / ds_id / "in-progress.json"
            try:
                base.stat()
            except FileNotFoundError:
                return False
            return True
        except OSError:
            return True

    def pitr_budget_ok() -> bool:
        return pitr_cycle_budget



    def count_dead_mount_retry(ds_id: str, ds_st: Dict[str, Any]) -> bool:
        # Dead mount: rc=6 recovery keeps failing or finding the volume unmounted.
        tries = int(ds_st.get("pitr_rc6_retries") or 0) + 1
        ds_st["pitr_rc6_retries"] = tries
        if tries >= 5:
            ds_st["paused_reason"] = "not_mounted_rc6_retry_exhausted"
            ds_st["paused_at"] = int(time.time())
            save_state(state_path, state)
            log_event(log_path, {"event": "paused_fenced_after_flush", "dataset": ds_id, "reason": ds_st["paused_reason"]})
            return True
        save_state(state_path, state)
        return False

    def finish_pitr(ds_id: str, before_unmount: bool = False) -> bool:
        pending = pitr_pending(ds_id)
        if pending is None:
            return True
        ds_st = state["datasets"].setdefault(ds_id, {})
        if ds_st.get("paused_reason") or not pitr_budget_ok():
            return False
        if ds_st.get("pitr_export_inconsistent") or export_journal_open(ds_id):
            if not ds_st.get("pitr_export_inconsistent"):
                ds_st["pitr_export_inconsistent"] = True
                save_state(state_path, state)
            return False
        if ds_st.get("pitr_empty_hold"):
            return False
        if ds_id in priority_ids and priority_cadence().get("status") == "paused":
            return False
        now = time.time()
        if now < (_pitr_num(ds_st.get("pitr_retry_ts"))):
            return False
        ctx0 = pitr_context(ds_id)
        if ctx0 is None:
            pitr_retry(ds_id, "pitr_context_unavailable")
            return False
        row, vol = ctx0
        snap = _pitr_num(vol.get("pitr_last_snapshot_ts"))
        interval = int(_pitr_num(row.get("pitr_interval_secs", 0)))
        if not before_unmount and snap and now - snap < interval:
            return False
        ds_st.setdefault("pitr_pending", {"since": pending, "snapshot_before": snap})
        save_state(state_path, state)

        live_mounted = vol.get("status") == "mounted" and not ds_st.get("pitr_force_cold")
        if live_mounted and not before_unmount:
            probe_rc, probe = run_json_cmd([args.grailctl, "status", "--config", args.config, "--dataset", ds_id, "--json"], env=env, timeout=30)
            if probe_rc == 0 and probe.get("mounted") is False:
                live_mounted = False
                # Stale mounted registry entry: treat recovery like the rc=6 dead-mount case.
                ds_st["pitr_force_cold"] = True
        if not live_mounted:
            if before_unmount:
                return False
            nonlocal cold_recovery_done
            if cold_recovery_done:
                return False
            cold_recovery_done = True
            # Reuse the normal guarded promote/export path and hot-mount limits.
            ds = next(d for d in datasets if d["dataset_id"] == ds_id)
            res = sync_one(ds, now)
            if pitr_pending(ds_id) is None:
                return True
            if res.get("action") != "synced":
                if ds_st.get("pitr_force_cold") and res.get("action") == "export_failed":
                    if ds_st.get("paused_reason") == "not_mounted_rc6_retry_exhausted":
                        return False
                pitr_retry(ds_id, str(res.get("action") or "sync_failed"))
                return False
            # An unchanged export deliberately skips its flush hook.
            ctx = pitr_context(ds_id)
            if ctx is None:
                return False
            row, vol = ctx
            if vol.get("status") != "mounted":
                # Counted once by sync_one above.
                if ds_st.get("paused_reason") == "not_mounted_rc6_retry_exhausted":
                    return False
                pitr_retry(ds_id, "volume_not_mounted")
                return False
            snap = _pitr_num(vol.get("pitr_last_snapshot_ts"))
            ds_st.setdefault("pitr_pending", {"since": pending, "snapshot_before": snap})

        safe, reason, status = check_standby_epoch_guard(args.grailctl, args.config, ds_id, host_id, ds_st, env)
        if not safe and resume_accepts_epoch_move(ds_st, reason, status, host_id):
            safe = True
        if status.get("_adopt_own_epoch") is not None and safe:
            ds_st["known_epoch"] = status["_adopt_own_epoch"]
        if ds_st.get("resume_accept_epoch") and safe and status.get("r2_owner") in (None, host_id):
            if status.get("r2_epoch") is not None:
                ds_st["known_epoch"] = status.get("r2_epoch")
            clear_resume_authorization(ds_st)
        if not safe:
            if status.get("_transient"):
                pitr_retry(ds_id, reason)
            else:
                ds_st["paused_reason"] = reason
                ds_st["paused_at"] = int(now)
                save_state(state_path, state)
                log_event(log_path, {"event": "paused_epoch_guard", "dataset": ds_id, "reason": reason})
            return False
        epoch = vol.get("epoch")
        if (
            epoch is None
            or status.get("r2_epoch") != epoch
            or status.get("r2_owner") != host_id
            or vol.get("host_id") != host_id
        ):
            ds_st["paused_reason"] = f"pitr_epoch_mismatch:local={epoch},r2={status.get('r2_epoch')}"
            ds_st["paused_at"] = int(now)
            save_state(state_path, state)
            log_event(log_path, {"event": "paused_epoch_guard", "dataset": ds_id, "reason": ds_st["paused_reason"]})
            return False

        cmd = [args.grailctl, "flush", "--config", args.config, "--dataset", ds_id,
               "--epoch", str(int(epoch)), "--json"]
        if args.cheap_flags:
            cmd.append("--skip-owner-update")
        if before_unmount:
            # Bypass only the cadence gate; keep zero-delta suppression.
            cmd += ["--pitr-interval-secs", "0"]
        rc, out = run_json_cmd(cmd, env=env, timeout=60 if before_unmount else 300)
        flush_err = str(out.get("reason") or out.get("error") or "")
        flush_reason = str(out.get("reason") or "")
        stale_not_mounted = rc == 6
        specific_not_mounted = rc == 6 and flush_reason == "not_mounted"
        if specific_not_mounted:
            prc, pst = run_json_cmd([args.grailctl, "status", "--config", args.config, "--dataset", ds_id, "--json"], env=env, timeout=30)
            owner_ok = (
                prc == 0
                and not pst.get("_transient")
                and pst.get("r2_ok") is True
                and pst.get("r2_owner") == host_id
                and epoch is not None
                and pst.get("r2_epoch") == epoch
                and vol.get("host_id") == host_id
            )
            tries = int(ds_st.get("pitr_rc6_retries") or 0)
            if owner_ok and tries < 5:
                ds_st["pitr_rc6_retries"] = tries + 1
                ds_st["pitr_force_cold"] = True
                pitr_retry(ds_id, "not_mounted_rc6", rc)
                return False
            if owner_ok and tries >= 5:
                ds_st["paused_reason"] = "not_mounted_rc6_retry_exhausted"
                ds_st["paused_at"] = int(time.time())
                save_state(state_path, state)
                log_event(log_path, {"event": "paused_fenced_after_flush", "dataset": ds_id, "rc": rc, "reason": ds_st["paused_reason"]})
                return False
        if rc == 4 or stale_not_mounted:
            ds_st["paused_reason"] = "fenced_after_flush:pitr" if rc == 4 else "fenced_after_flush:not_mounted_rc6"
            ds_st["paused_at"] = int(time.time())
            save_state(state_path, state)
            log_event(log_path, {"event": "paused_fenced_after_flush", "dataset": ds_id, "rc": rc})
            return False
        pitr = out.get("pitr") or {}
        if rc == 0 and pitr.get("skipped") and pitr.get("reason") == "source_empty":
            # Empty source is a safety refusal, not a transient failure. Do not
            # remount and retry forever; wait until a later successful export.
            ds_st["pitr_empty_hold"] = True
            ds_st.pop("pitr_retry_ts", None)
            log_event(log_path, {"event": "pitr_deferred_empty_hold", "dataset": ds_id, "reason": "source_empty"})
            save_state(state_path, state)
            return False
        ctx = pitr_context(ds_id)
        after = _pitr_num(ctx[1].get("pitr_last_snapshot_ts") or 0.0) if ctx else 0.0
        ok = (
            rc == 0 and pitr.get("ok") is True
            and (not pitr.get("skipped") or pitr.get("reason") == "unchanged")
            and after > 0 and after >= now
        )
        if ok:
            ds_st.pop("pitr_pending", None)
            ds_st.pop("pitr_retry_ts", None)
            ds_st.pop("pitr_failures", None)
            ds_st.pop("pitr_rc6_retries", None)
            ds_st.pop("pitr_force_cold", None)
            if pitr_pending(ds_id) is not None:
                ok = False
                ds_st["pitr_pending"] = {"since": pending, "snapshot_before": after}
        if ok:
            log_event(log_path, {"event": "pitr_deferred_done", "dataset": ds_id,
                                 "before_unmount": before_unmount,
                                 "result": "unchanged" if pitr.get("skipped") else "snapshot"})
            save_state(state_path, state)
            return True
        pitr_retry(ds_id, str(pitr.get("reason") or "snapshot_failed"), rc)
        return False

    def unmount_ds(ds_id: str) -> bool:
        ds_st_u = state["datasets"].setdefault(ds_id, {})
        if args.mode == "watch" and (ds_st_u.get("pitr_export_inconsistent") or export_journal_open(ds_id)):
            # Do not flush or unmount a destination that a failed export may have left partial.
            log_event(log_path, {"event": "unmount_blocked_partial_export", "dataset": ds_id})
            probe_rc, probe = run_json_cmd([args.grailctl, "status", "--config", args.config, "--dataset", ds_id, "--json"], env=env, timeout=30)
            # Preserve the cached mount unless status explicitly confirms the volume is gone.
            if probe_rc == 0 and probe.get("mounted") is False:
                ds_st_u["mounted"] = False
            else:
                ds_st_u["mounted"] = True
            save_state(state_path, state)
            return False
        if args.mode == "watch":
            # Snapshot the current durable copy before losing access to a mounted volume.
            # A PITR failure remains pending and must not prevent required eviction;
            # grailctl unmount still performs its own mandatory durability checks.
            finish_pitr(ds_id, before_unmount=True)
        # Never pass --force: a failed flush must leave the volume mounted so data is not dropped.
        urc, ujson = run_json_cmd([args.grailctl, "unmount", "--config", args.config, "--dataset", ds_id, "--json"], env=env, timeout=60)
        reason = str(ujson.get("reason") or ujson.get("error") or "")
        if urc == 5 and "unmount_flush_failed" in reason:
            log_event(log_path, {"event": "unmount_flush_failed", "dataset": ds_id, "rc": urc, "retry": True})
            state["datasets"].setdefault(ds_id, {})["unmount_flush_unconfirmed"] = True
            state["datasets"].setdefault(ds_id, {})["mounted"] = True
            return False
        if urc != 0 or ujson.get("flushed") is False:
            log_event(log_path, {"event": "unmount_flush_unconfirmed", "dataset": ds_id, "rc": urc, "flushed": ujson.get("flushed"), "reason": reason[:120]})
            state["datasets"].setdefault(ds_id, {})["unmount_flush_unconfirmed"] = True
            if urc != 0:
                # Unmount did not complete; keep it counted as mounted and retry later.
                state["datasets"].setdefault(ds_id, {})["mounted"] = True
                return False
        else:
            state["datasets"].setdefault(ds_id, {}).pop("unmount_flush_unconfirmed", None)
        state["datasets"].setdefault(ds_id, {})["mounted"] = False
        return True

    def local_mount_ready(status):
        epoch = status.get("r2_epoch")
        return (status.get("mounted") is True and status.get("r2_owner") == host_id
                and type(epoch) is int and epoch > 0 and status.get("local_epoch", epoch) == epoch
                and status.get("healthy", True) is True and not status.get("degraded")
                and not status.get("remount_required") and not status.get("fenced"))

    def sync_one(ds: Dict[str, Any], now: float) -> Dict[str, Any]:
        ds_id = ds["dataset_id"]
        ds_st = state["datasets"].setdefault(ds_id, {})
        if ds_st.get("paused_reason"):
            return {"dataset_id": ds_id, "action": "skipped_paused", "reason": ds_st["paused_reason"]}
        if args.mode == "watch":
            pitr_initial = pitr_context(ds_id)
            legacy = pitr_pending(ds_id)
            if legacy is not None and pitr_initial is not None:
                ds_st.setdefault("pitr_pending", {
                    "since": legacy,
                    "snapshot_before": _pitr_num(pitr_initial[1].get("pitr_last_snapshot_ts") or 0.0),
                })
        if now < float(ds_st.get("next_retry_ts", 0) or 0):
            return {"dataset_id": ds_id, "action": "backoff", "next_retry_ts": ds_st.get("next_retry_ts")}

        # Standby epoch-move guard BEFORE any mount or write
        safe, reason, st_json = check_standby_epoch_guard(args.grailctl, args.config, ds_id, host_id, ds_st, env)
        if not safe and ds_st.get("resume_accept_epoch") and resume_epoch_matches(ds_st, st_json) and (reason.startswith("epoch_moved_externally") or (reason.startswith("standby_took_over") and st_json.get("r2_owner") == host_id)):
            safe = True
        resume_guard_passed = bool(
            ds_st.get("resume_accept_epoch") and safe and st_json.get("r2_owner") in (None, host_id)
        )
        if st_json.get("_adopt_own_epoch") is not None and safe:
            ds_st["known_epoch"] = st_json["_adopt_own_epoch"]
        if resume_guard_passed:
            ds_st["known_epoch"] = st_json.get("r2_epoch")
            if st_json.get("mounted"):
                clear_resume_authorization(ds_st)
        if not safe:
            if st_json.get("_transient"):
                f = int(ds_st.get("failures", 0)) + 1
                ds_st["failures"] = f
                ds_st["next_retry_ts"] = now + min(1800, 60 * (2 ** min(5, f - 1)))
                ds_st["last_transient_error"] = reason
                save_state(state_path, state)
                log_event(log_path, {"event": "transient_status_error", "dataset": ds_id, "reason": reason, "retry_in_s": ds_st["next_retry_ts"] - now})
                return {"dataset_id": ds_id, "action": "skipped_transient", "reason": reason}
            ds_st["paused_reason"] = reason
            ds_st["paused_at"] = int(now)
            ds_st["mounted"] = False
            save_state(state_path, state)
            return {"dataset_id": ds_id, "action": "paused_epoch_guard", "reason": reason}

        # Cold recovery of a pending deferred snapshot on an unmounted volume counts
        # toward the dead-mount bound even when pitr_force_cold was never set
        # (backlog discovered from flushed_at after a restart).
        reg_ctx = pitr_context(ds_id) if args.mode == "watch" else None
        registry_unmounted = reg_ctx is not None and reg_ctx[1].get("status") != "mounted"
        cold_pitr_recovery = (
            args.mode == "watch"
            and (not st_json.get("mounted") or bool(ds_st.get("pitr_force_cold")) or registry_unmounted)
            and bool(ds_st.get("pitr_pending") or pitr_pending(ds_id) is not None)
        )

        if args.require_mounted and not local_mount_ready(st_json):
            return {"dataset_id": ds_id, "action": "local_mount_required"}

        # Promote only if not currently mounted locally
        if not st_json.get("mounted"):
            if ds_st.get("mounted") and (ds_st.get("pitr_export_inconsistent") or export_journal_open(ds_id)):
                ds_st["mounted"] = False
            hot = active_mounts_map()
            blocked_lru = protected.intersection(hot)
            while len(hot) >= args.max_hot_mounts:
                candidates = {k: v for k, v in hot.items() if k not in blocked_lru}
                if not candidates:
                    _note_failure(ds_st, time.time())
                    save_state(state_path, state)
                    log_event(log_path, {"event": "hot_mount_eviction_blocked", "dataset": ds_id, "stuck_mounts": sorted(blocked_lru)})
                    return {"dataset_id": ds_id, "action": "deferred_hot_mount_full", "stuck_mounts": sorted(blocked_lru)}
                lru = min(candidates, key=lambda k: _evict_key(k, now))
                if unmount_ds(lru):
                    hot.pop(lru, None)
                else:
                    blocked_lru.add(lru)
            # Close the TOCTOU window: only promote if the epoch is still the one we checked.
            exp = st_json.get("r2_epoch")
            if exp is None:
                # New dataset with no owner.json: engine creates epoch 1 when expect-epoch is 0.
                exp = 0
            exp_args = ["--expect-epoch", str(int(exp))]
            if args.promote_profile != "default":
                exp_args += ["--profile", args.promote_profile]
            if args.cheap_flags:
                exp_args += ["--reuse-if-owner"]
            prc, pjson = run_json_cmd([args.grailctl, "promote", "--config", args.config, "--dataset", ds_id, *exp_args, "--json"], env=env, timeout=120)
            if prc == 7 and (candidates := [k for k in hot if k not in protected]):
                lru = min(candidates, key=lambda k: _evict_key(k, now))
                unmount_ds(lru)
                prc, pjson = run_json_cmd([args.grailctl, "promote", "--config", args.config, "--dataset", ds_id, *exp_args, "--json"], env=env, timeout=120)
            if prc == 4:
                ds_st["paused_reason"] = f"epoch_moved_during_promote:expected={exp}"
                ds_st["paused_at"] = int(now)
                ds_st["mounted"] = False
                save_state(state_path, state)
                log_event(log_path, {"event": "paused_epoch_guard", "dataset": ds_id, "reason": ds_st["paused_reason"]})
                return {"dataset_id": ds_id, "action": "paused_epoch_guard", "reason": ds_st["paused_reason"]}
            if prc != 0:
                reason = str(pjson.get("reason") or pjson.get("error") or "")
                _note_failure(ds_st, now)
                ds_st["mounted"] = False
                save_state(state_path, state)
                event = "promote_failed"
                if prc == 5 and ("owner_check_failed" in reason or "ro_password_check_failed" in reason):
                    event = "promote_transient_retry"
                # Timeouts and S3 errors are transient network conditions, not a dead mount.
                # A CAS/S3 failure inside promote is wrapped as rc=5 reason=epoch_promote_failed
                # (the timeout text stays in "error"), so that pair is transient storage too.
                # rc=4 epoch conflicts never reach here; they pause as an epoch guard above.
                # grailctl marks storage outages in other promote steps (ring fence rc=6,
                # mount rc=6) with the structured field "transient": true.
                transient_promote_net = (
                    prc == 124 or "s3_error" in reason or "command_timeout" in reason
                    or (prc == 5 and pjson.get("reason") == "epoch_promote_failed")
                    or pjson.get("transient") is True
                )
                if transient_promote_net and event == "promote_failed":
                    event = "promote_transient_retry"
                if (args.mode == "watch" and prc != 7 and event != "promote_transient_retry"
                        and not transient_promote_net
                        and (ds_st.get("pitr_force_cold") or cold_pitr_recovery)):
                    count_dead_mount_retry(ds_id, ds_st)
                log_event(log_path, {"event": event, "dataset": ds_id, "rc": prc, "reason": reason[:160]})
                return {"dataset_id": ds_id, "action": event, "rc": prc, "error": reason[:160]}
            ds_st["known_epoch"] = pjson.get("epoch")
            ds_st["mounted"] = True
            if resume_guard_passed:
                clear_resume_authorization(ds_st)
            ds_st["last_mount_ts"] = now
        else:
            if st_json.get("r2_epoch") is not None:
                ds_st["known_epoch"] = st_json.get("r2_epoch")
            ds_st["mounted"] = True

        # Fingerprint BEFORE export: changes made during export stay dirty for the next cycle.
        fp_before = dataset_fingerprint(ds, filter_rules)

        # Periodic cheap hash scrub (0 extra mounts; checks up to --scrub-hash-max unchanged files once per --scrub-interval-secs)
        scrub_args: List[str] = []
        did_scrub = False
        if args.scrub_interval_secs > 0 and args.scrub_hash_max > 0:
            last_scrub = float(ds_st.get("last_scrub_ts") or 0.0)
            if (now - last_scrub) >= args.scrub_interval_secs:
                scrub_args = ["--scrub-hash-max", str(args.scrub_hash_max)]
                did_scrub = True

        pitr_before = None
        if args.mode == "watch":
            # Preserve any legacy pending work before a no-op export or remount changes state.
            pitr_before = pitr_context(ds_id)
            legacy = pitr_pending(ds_id)
            if legacy is not None and pitr_before is not None:
                ds_st.setdefault("pitr_pending", {
                    "since": legacy,
                    "snapshot_before": _pitr_num(pitr_before[1].get("pitr_last_snapshot_ts") or 0.0),
                })

        # Incremental export + single flush after pointer
        flush_cmd = f"{args.grailctl} flush --config {args.config} --dataset {{dataset}} --json" + (" --skip-owner-update" if args.cheap_flags else "")
        erc, ejson = run_json_cmd([
            sys.executable, args.migrate_script, "export",
            "--manifest", args.manifest,
            "--target-root", args.target_root,
            "--dataset", ds_id,
            "--flush-cmd", flush_cmd,
            *scrub_args,
        ], env=env, timeout=300)
        if erc != 0:
            err = str(ejson.get("error") or "")
            # rc=6 not_mounted from a stale writer's flush means the writer was already
            # removed after fencing. Never treat it as success; pause like rc=4.
            stale_not_mounted = "flush_barrier_failed_rc=6" in err and "not_mounted" in err
            if "fenced_after_flush" in err or "flush_barrier_failed_rc=4" in err or stale_not_mounted:
                if args.mode == "watch":
                    ds_st["pitr_export_inconsistent"] = True
                ds_st["paused_reason"] = "fenced_after_flush" if not stale_not_mounted else "fenced_after_flush:not_mounted_rc6"
                ds_st["paused_at"] = int(now)
                ds_st["mounted"] = False
                save_state(state_path, state)
                log_event(log_path, {"event": "paused_fenced_after_flush", "dataset": ds_id, "rc": erc})
                return {"dataset_id": ds_id, "action": "paused_fenced_after_flush", "rc": erc}
            _note_failure(ds_st, now)
            save_state(state_path, state)
            clean_deferral = erc == 7 or "admission_control_rc7" in err
            published_flush_only = "flush_barrier_failed" in err and "fenced" not in err and "not_mounted" not in err
            # source_root_missing is refused before the destination is touched.
            pre_mutation = (
                "source_root_missing" in err
                or "shadow_guard_blocked" in err
                or "promote_failed_rc=" in err
            )
            if args.mode == "watch" and not clean_deferral and not published_flush_only and not pre_mutation:
                ds_st["pitr_export_inconsistent"] = True
                if pitr_pending(ds_id) is not None or ds_st.get("pitr_pending"):
                    ds_st.setdefault("pitr_pending", {"since": now, "snapshot_before": 0.0})
            save_state(state_path, state)
            transient_export = erc == 124 or "flush_timeout" in err or "s3_error" in err or "command_timeout" in err
            if (args.mode == "watch" and not clean_deferral and not transient_export
                    and (ds_st.get("pitr_force_cold") or cold_pitr_recovery)):
                count_dead_mount_retry(ds_id, ds_st)
            log_event(log_path, {"event": "export_failed", "dataset": ds_id, "rc": erc})
            return {"dataset_id": ds_id, "action": "export_failed", "rc": erc, "error": ejson.get("error")}

        # Record deferred/failed PITR snapshots before clearing source dirty flags.
        if args.mode == "watch":
            ds_st.pop("pitr_export_inconsistent", None)
            ds_st.pop("pitr_empty_hold", None)
            ctx = pitr_context(ds_id)
            if (pitr_before is None or ctx is None) and pitr_configured(ds_id):
                # Snapshot completion could not be verified; keep durable pending intent.
                marker = ds_st.get("pitr_pending")
                if not isinstance(marker, dict) or not marker.get("baseline_unknown"):
                    ds_st["pitr_pending"] = {"since": now, "snapshot_before": 0.0, "baseline_unknown": True}
            if ctx is not None and pitr_before is not None:
                snap = _pitr_num(ctx[1].get("pitr_last_snapshot_ts") or 0.0)
                before_snap = _pitr_num(pitr_before[1].get("pitr_last_snapshot_ts") or 0.0)
                flushed = ctx[1].get("flushed_at")
                flushed_changed = flushed != pitr_before[1].get("flushed_at")
                changed = bool(
                    ejson.get("files_copied") or ejson.get("files_deleted")
                    or fp_before != ds_st.get("last_fp") or flushed_changed
                )
                legacy_pending = False
                try:
                    if flushed and snap:
                        legacy_pending = _pitr_datetime.datetime.fromisoformat(str(flushed)).timestamp() > snap
                except (ValueError, TypeError, OverflowError):
                    pass
                if snap > before_snap and snap >= now and not legacy_pending:
                    ds_st.pop("pitr_pending", None)
                    ds_st.pop("pitr_retry_ts", None)
                    ds_st.pop("pitr_failures", None)
                    ds_st.pop("pitr_rc6_retries", None)
                    ds_st.pop("pitr_force_cold", None)
                elif snap > before_snap and snap >= now:
                    # The snapshot ran, but a later flush is still uncovered.
                    ds_st["pitr_pending"] = {"since": now, "snapshot_before": snap}
                elif changed or legacy_pending:
                    marker = ds_st.get("pitr_pending")
                    if not isinstance(marker, dict):
                        ds_st["pitr_pending"] = {"since": now, "snapshot_before": snap}
                    else:
                        marker["snapshot_before"] = snap
        ds_st["failures"] = 0
        ds_st.pop("next_retry_ts", None)
        ds_st["last_sync_ts"] = now
        hist = [t for t in (ds_st.get("recent_sync_ts") or []) if (now - float(t)) <= 3600.0]
        hist.append(now)
        ds_st["recent_sync_ts"] = hist[-30:]
        ds_st["last_fp"] = fp_before
        ds_st["last_sync_files_copied"] = ejson.get("files_copied", 0)
        if did_scrub:
            ds_st["last_scrub_ts"] = now
            ds_st["last_scrub_ok"] = ejson.get("files_scrubbed_ok", 0)
            ds_st["last_scrub_repaired"] = ejson.get("files_scrub_repaired", 0)
        log_event(log_path, {"event": "synced", "dataset": ds_id, "files_copied": ejson.get("files_copied", 0), "files_skipped": ejson.get("files_unchanged_skipped", 0), "scrubbed_ok": ejson.get("files_scrubbed_ok", 0) if did_scrub else 0, "scrub_repaired": ejson.get("files_scrub_repaired", 0) if did_scrub else 0, "epoch": ds_st.get("known_epoch"), "budget_tier": state.get("budget_tier")})
        ds_st.pop("first_dirty_ts", None)
        ds_st.pop("last_dirty_ts", None)
        ds_st.pop("pending_fp", None)
        if cold_pitr_recovery and not ds_st.get("paused_reason") and pitr_pending(ds_id) is not None:
            # The export reported success but the volume is still not mounted, so the
            # pending snapshot cannot be taken. Count it wherever cold recovery ran
            # (finish_pitr, dirty-source sync or partial-export repair).
            after_ctx = pitr_context(ds_id)
            if after_ctx is not None and after_ctx[1].get("status") != "mounted":
                count_dead_mount_retry(ds_id, ds_st)
        save_state(state_path, state)
        return {
            "dataset_id": ds_id,
            "action": "synced",
            "files_copied": ejson.get("files_copied", 0),
            "files_skipped": ejson.get("files_unchanged_skipped", 0),
            "known_epoch": ds_st.get("known_epoch"),
        }

    # Offline resume (daemon was stopped) only left resume_accept_epoch in the state file.
    # A resume already reconciled to resume_epoch is not reconciled again, so a restart
    # cannot silently adopt an epoch that moved after the operator resume.
    startup_reconciled = False
    for ds in datasets:
        ds_id = ds["dataset_id"]
        ds_st = state["datasets"].get(ds_id) or {}
        if (ds_st.get("resume_accept_epoch") and ds_id not in args.resume_dataset
                and "resume_epoch" not in ds_st):
            outcome, why = reconcile_resume_epoch(args.grailctl, args.config, ds_id, host_id, ds_st, env)
            release_resume_transient_pause(ds_st, outcome)
            startup_reconciled = True
            log_event(log_path, {"event": "resume_epoch_reconcile", "dataset": ds_id, "epoch_reconcile": outcome,
                                 "reason": str(why)[:160], "known_epoch": ds_st.get("known_epoch"), "startup": True})
    if args.mode == "once":
        # One retry of a reconciliation deferred by a transient status failure.
        for ds in datasets:
            ds_st = state["datasets"].get(ds["dataset_id"]) or {}
            if ds_st.get("resume_accept_epoch") and ds_st.get("resume_reconcile_pending"):
                outcome, _why = reconcile_resume_epoch(args.grailctl, args.config, ds["dataset_id"], host_id, ds_st, env)
                release_resume_transient_pause(ds_st, outcome)
                startup_reconciled = True
    if startup_reconciled or args.resume_dataset:
        # Persist resume reconciliation before any early exit (for example a budget abort).
        save_state(state_path, state)

    if args.mode == "once":
        now = time.time()
        ok_bud, used_a = check_budget_ok(now)
        results = []
        if not ok_bud:
            print(json.dumps({"ok": False, "error": "budget_abort_threshold_reached", "fleet_class_a": used_a, "abort_class_a": args.abort_class_a}, indent=2))
            return 7
        pc = priority_cadence()
        for ds in datasets:
            ds_id = ds["dataset_id"]
            ds_st = state["datasets"].setdefault(ds_id, {})
            if ds_id in priority_ids and pc.get("status") == "paused":
                results.append({"dataset_id": ds_id, "action": "skipped_priority_cadence_paused", "reason": pc.get("reason")})
                log_event(log_path, {"event": "priority_cadence_paused", "dataset": ds_id, "reason": pc.get("reason")})
                continue
            fp = dataset_fingerprint(ds, filter_rules)
            if ds_st.get("last_sync_ts") and ds_st.get("last_fp") == fp and not ds_st.get("paused_reason"):
                # Still run read-only epoch guard when explicitly checking in once mode?
                # If mounted locally or checking standby safety, verify epoch didn't move:
                if ds_st.get("resume_accept_epoch") and ds_st.get("resume_reconcile_pending"):
                    reconcile_resume_epoch(args.grailctl, args.config, ds_id, host_id, ds_st, env)
                safe, reason, pre_json = check_standby_epoch_guard(args.grailctl, args.config, ds_id, host_id, ds_st, env)
                if not safe and resume_accepts_epoch_move(ds_st, reason, pre_json, host_id):
                    safe = True
                if not safe and pre_json.get("_transient") and ds_st.get("resume_accept_epoch"):
                    # Status is still unavailable during a pending resume reconciliation:
                    # defer without turning a transient failure into a persistent pause.
                    results.append({"dataset_id": ds_id, "action": "skipped_transient", "reason": reason})
                    continue
                if not safe:
                    ds_st["paused_reason"] = reason
                    ds_st["mounted"] = False
                    save_state(state_path, state)
                    results.append({"dataset_id": ds_id, "action": "paused_epoch_guard", "reason": reason})
                elif args.require_mounted and not local_mount_ready(pre_json):
                    results.append({"dataset_id": ds_id, "action": "local_mount_required"})
                else:
                    results.append({"dataset_id": ds_id, "action": "unchanged_precheck_skip"})
                continue
            results.append(sync_one(ds, now))
        save_state(state_path, state)
        success = {"synced", "unchanged_precheck_skip"}
        if not args.require_mounted:
            success.update(("skipped_paused", "skipped_priority_cadence_paused"))
        once_ok = all(r.get("action") in success for r in results)
        print(json.dumps({"ok": once_ok, "mode": "once", "host_id": host_id, "fleet_class_a": used_a, "results": results}, ensure_ascii=False, indent=2))
        return 0 if once_ok else 1

    # Reconcile actual FUSE mounts on startup (covers kill -9 crash recovery)
    def reconcile_mounts() -> None:
        live_mounts = set()
        live_zfs_mounts = set()
        target_prefix = os.path.realpath(args.target_root).rstrip("/") + "/"
        try:
            with open("/proc/self/mountinfo", "r", encoding="utf-8") as mf_f:
                for line in mf_f:
                    parts = line.strip().split(" - ")
                    if len(parts) != 2:
                        continue
                    left, right = parts[0].split(), parts[1].split()
                    if len(left) >= 5 and right and (right[0].startswith("fuse") or "zerofs" in right[0].lower() or right[0] == "zfs"):
                        mp = left[4].replace("\\040", " ")
                        if mp.startswith(target_prefix):
                            name = mp[len(target_prefix):].split("/", 1)[0]
                            if right[0] == "zfs":
                                live_zfs_mounts.add(name)
                            else:
                                live_mounts.add(name)
        except OSError:
            pass
        for ds_id in [d["dataset_id"] for d in datasets] + sorted(protected):
            ds_st = state["datasets"].setdefault(ds_id, {})
            # S3 datasets keep the previous rule (FUSE/ZeroFS only); ZFS mounts count only for ZFS datasets.
            ds_st["mounted"] = ds_id in live_mounts or (
                ds_id in live_zfs_mounts and ds_backends.get(ds_id) == "zfs")

    # Continuous watch mode with debounce + max_dirty_age_secs
    reconcile_mounts()
    for ds in datasets:
        ds_id = ds["dataset_id"]
        ds_st = state["datasets"].setdefault(ds_id, {})
        if ds_st.get("last_sync_ts"):
            ds_st.setdefault("last_fp", dataset_fingerprint(ds, filter_rules))
    state["heartbeat_ts"] = time.time()
    save_state(state_path, state)

    resume_req_path = state_path.parent / "resume-requests.json"
    while True:
        now = time.time()
        state["heartbeat_ts"] = now
        # Process live resume requests written by keelstate-sync-daemon.sh resume <dataset>
        if resume_req_path.exists():
            try:
                reqs = json.loads(resume_req_path.read_text(encoding="utf-8"))
                resume_req_path.unlink(missing_ok=True)
                if isinstance(reqs, list):
                    for r_ds in reqs:
                        if r_ds in state["datasets"]:
                            state["datasets"][r_ds].pop("paused_reason", None)
                            state["datasets"][r_ds]["resume_accept_epoch"] = True
                            state["datasets"][r_ds].pop("resume_epoch", None)
                            state["datasets"][r_ds].pop("next_retry_ts", None)
                            state["datasets"][r_ds]["failures"] = 0
                            outcome, why = reconcile_resume_epoch(
                                args.grailctl, args.config, r_ds, host_id, state["datasets"][r_ds], env
                            )
                            log_event(log_path, {"event": "resumed_by_operator", "dataset": r_ds, "epoch_reconcile": outcome,
                                                 "reason": str(why)[:160], "known_epoch": state["datasets"][r_ds].get("known_epoch")})
                    save_state(state_path, state)
            except Exception:
                pass
        for ds in datasets:
            ds_id = ds["dataset_id"]
            ds_st = state["datasets"].get(ds_id) or {}
            if ds_st.get("resume_accept_epoch") and ds_st.get("resume_reconcile_pending"):
                outcome, why = reconcile_resume_epoch(args.grailctl, args.config, ds_id, host_id, ds_st, env)
                release_resume_transient_pause(ds_st, outcome)
                if outcome != "deferred_transient":
                    log_event(log_path, {"event": "resume_epoch_reconcile", "dataset": ds_id, "epoch_reconcile": outcome,
                                         "reason": str(why)[:160], "known_epoch": ds_st.get("known_epoch"), "retry": True})
        ok_bud, used_a = check_budget_ok(now)
        pitr_cycle_budget = bool(ok_bud)
        eff_interval = state.get("budget_effective_interval_secs") or args.min_sync_interval_secs
        pc = priority_cadence()
        if state.get("budget_tier") != state.get("budget_tier_logged"):
            state["budget_tier_logged"] = state.get("budget_tier")
            log_event(log_path, {"event": "budget_tier", "tier": state.get("budget_tier"), "used_class_a": used_a, "interval_secs": eff_interval})
        if ok_bud:
            for ds in datasets:
                ds_id = ds["dataset_id"]
                ds_st = state["datasets"].setdefault(ds_id, {})
                if ds_st.get("paused_reason"):
                    continue
                fp = dataset_fingerprint(ds, filter_rules)
                if fp != ds_st.get("last_fp"):
                    if not ds_st.get("first_dirty_ts"):
                        ds_st["first_dirty_ts"] = now
                    # Debounce measures quiet time since the last observed change,
                    # not since the last poll.
                    if ds_st.get("pending_fp") != fp:
                        ds_st["last_dirty_ts"] = now
                        ds_st["pending_fp"] = fp
                else:
                    ds_st.pop("first_dirty_ts", None)
                    ds_st.pop("last_dirty_ts", None)
                    ds_st.pop("pending_fp", None)

                first_d = ds_st.get("first_dirty_ts")
                last_d = ds_st.get("last_dirty_ts")
                last_sync = ds_st.get("last_sync_ts", 0.0)
                ds_eff_interval = adaptive_min_interval(ds, eff_interval, now)
                ds_debounce = args.debounce_secs
                ds_max_dirty = args.max_dirty_age_secs
                if ds_id in priority_ids and pc.get("status") == "paused":
                    # A paused priority cadence also holds retries of a failed export.
                    continue
                if (
                    ds_id in priority_ids
                    and state.get("budget_tier") == "normal"
                    and ds_st.get("mounted")
                    and int(ds.get("total_files") if ds.get("total_files") is not None else 999999) < 5000
                ):
                    if pc.get("status") == "paused":
                        continue
                    ds_eff_interval = min(ds_eff_interval, int(pc.get("interval_secs") or PRIORITY_FALLBACK_INTERVAL_SECS))
                    ds_debounce = min(ds_debounce, int(pc.get("debounce_secs") or PRIORITY_FALLBACK_DEBOUNCE_SECS))
                    ds_max_dirty = min(ds_max_dirty, int(pc.get("max_dirty_age_secs") or PRIORITY_FALLBACK_MAX_DIRTY_AGE_SECS))
                if first_d and (now - last_sync) >= ds_eff_interval:
                    debounced = (now - (last_d if last_d is not None else first_d)) >= ds_debounce
                    max_aged = (now - first_d) >= ds_max_dirty
                    if debounced or max_aged:
                        cur_now = time.time()
                        state["heartbeat_ts"] = cur_now
                        save_state(state_path, state)
                        sync_one(ds, cur_now)
                        state["heartbeat_ts"] = time.time()

        # Finish deferred snapshots even when the source has not changed again.
        if ok_bud:
            cold_recovery_done = False
            for ds in datasets:
                ds_id = ds["dataset_id"]
                ds_st = state["datasets"].setdefault(ds_id, {})
                if ds_st.get("paused_reason"):
                    continue
                if ds_st.get("pitr_export_inconsistent") or export_journal_open(ds_id):
                    # Repair independently of pending PITR work and of an empty-source hold.
                    if time.time() < float(ds_st.get("next_retry_ts") or 0.0):
                        continue
                    if ds_id in priority_ids and priority_cadence().get("status") == "paused":
                        continue
                    repair_ctx = pitr_context(ds_id)
                    repair_mounted = bool(repair_ctx and repair_ctx[1].get("status") == "mounted")
                    if not repair_mounted:
                        if cold_recovery_done:
                            continue
                        cold_recovery_done = True
                    sync_one(ds, time.time())
                    state["heartbeat_ts"] = time.time()
                    continue
                pending = pitr_pending(ds_id)
                if pending is None:
                    continue
                ctx_loop = pitr_context(ds_id)
                if ctx_loop is None:
                    continue
                row, vol = ctx_loop
                snap = _pitr_num(vol.get("pitr_last_snapshot_ts"))
                interval = int(_pitr_num(row.get("pitr_interval_secs", 0)))
                t = time.time()
                if snap and t - snap < interval:
                    continue
                if t < (_pitr_num(ds_st.get("pitr_retry_ts"))):
                    continue
                if ds_st.get("pitr_empty_hold"):
                    continue
                if vol.get("status") != "mounted":
                    if cold_recovery_done:
                        continue
                    if ds_st.get("first_dirty_ts"):
                        # Let the regular debounce path synchronize newer source data.
                        continue
                finish_pitr(ds_id)
                state["heartbeat_ts"] = time.time()

        # Idle unmount to cap Class B background polls (~96 Class B/min per warm mount).
        # Under budget pressure, unmount idle volumes sooner.
        # Keep the configured idle window. Shortening it under budget pressure
        # increases cold remounts, and each remount can restart a 256-LIST GC sweep.
        idle_limit = args.idle_unmount_secs
        now = time.time()
        state["heartbeat_ts"] = now
        for ds_id, last_ts in list(active_mounts_map().items()):
            if ds_id not in protected and (now - last_ts) >= idle_limit:
                if unmount_ds(ds_id):
                    log_event(log_path, {"event": "idle_unmount", "dataset": ds_id})
        # Hard cap on warm mounts (covers mounts left over from an earlier run with a larger cap).
        hot = active_mounts_map()
        while len(hot) > args.max_hot_mounts:
            candidates = [k for k in hot if k not in protected]
            if not candidates:
                break
            lru = min(candidates, key=lambda k: _evict_key(k, now))
            ok_u = unmount_ds(lru)
            hot.pop(lru, None)
            if ok_u:
                log_event(log_path, {"event": "hot_cap_unmount", "dataset": lru})
        save_state(state_path, state)
        time.sleep(args.poll_secs)


if __name__ == "__main__":
    sys.exit(main())

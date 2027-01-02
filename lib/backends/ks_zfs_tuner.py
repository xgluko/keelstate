#!/usr/bin/env python3
"""Keelstate ZFS ARC & Property Auto-Tuner CLI v2 (pure Python 3 stdlib, self-contained).

Target: OpenZFS 2.4.5 (with compatibility & version-gating for 2.2.x / 2.3.x / 2.4.x).
Zero external dependencies and zero hardcoded /workspace paths — runs on any Linux host.

Subcommands:
  probe    - Inspect target Linux host (RAM, CPU, disks, ZFS version, ARC params, pools)
  profile  - Sample a real data directory read-only and emit workload JSON (schema 1.0)
  bench    - Time-boxed scratch-pool ARC & primarycache/prefetch sweep (loop-dio default, >=3 repeats)
  plan     - Emit dry-run ARC + ZFS property plan derived from measured knee + host memory budget
  apply    - Apply a plan (dry-run by default; requires --execute) and write rollback state
  rollback - Restore prior ARC & dataset settings from rollback state (dry-run unless --execute)
  auto     - End-to-end probe -> [profile] -> bench -> plan (dry-run)
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import fcntl
import hashlib
import json
import math
import os
import platform
import random
import re
import signal
import sqlite3
import stat
import statistics
import subprocess
import sys
import tempfile
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

MIB = 1024 * 1024
GIB = 1024 * 1024 * 1024

ARC_SYSFS_DIR = Path("/sys/module/zfs/parameters")
ARCSTATS_PATH = Path("/proc/spl/kstat/zfs/arcstats")
MODPROBE_ZFS_CONF = Path("/etc/modprobe.d/99-ks-zfs-arc.conf")
DEFAULT_LOCK_FILE = Path("/tmp/kszfs-bench.lock")

WORKLOAD_SCHEMA_VERSION = "1.0"

# Parameters safe to tune at runtime via sysfs (RW in OpenZFS 2.2-2.4)
RUNTIME_RW_PARAMS = {
    "zfs_arc_max",
    "zfs_arc_min",
    "zfs_arc_meta_balance",
    "zfs_arc_dnode_limit",
    "zfs_arc_dnode_limit_percent",
    "zfs_arc_sys_free",
    "zfs_arc_pc_percent",
    "zfs_arc_shrinker_limit",
    "zfs_arc_evict_batches_limit",
    "zfs_compressed_arc_enabled",
    "zfs_prefetch_disable",
    "l2arc_noprefetch",
    "l2arc_mfuonly",
    "l2arc_write_max",
    "l2arc_meta_percent",
}

# Parameters that are read-only after module load (modprobe.d only in OpenZFS 2.4.5)
LOAD_TIME_ONLY_PARAMS = {
    "zfs_arc_shrinker_seeks",
    "zfs_arc_evict_threads",
}

ALLOWED_TUNER_DATASET_PROPS = frozenset({
    "recordsize", "compression", "atime", "relatime", "xattr", "dnodesize", "logbias",
    "redundant_metadata", "sync", "primarycache", "secondarycache", "prefetch", "direct",
    "dedup", "special_small_blocks", "checksum",
})
ALLOWED_MODPROBE_PARAMS = frozenset(RUNTIME_RW_PARAMS | LOAD_TIME_ONLY_PARAMS)
_ZFS_DS_SEG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}$")
_ZFS_PROP_VAL_RE = re.compile(r"^[A-Za-z0-9_.:/+,-]{1,128}$")
_SECRET_ENV = frozenset({
    "GRAIL_BUNDLE", "GRAIL_MASTER_KEY", "ZEROFS_PASSWORD", "BOT_WS_PASSWORD",
    "BOT_WS_ACCESS_KEY", "BOT_WS_SECRET_KEY", "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN",
})
_SECRET_ENV_PREFIX = ("ZEROFS_PASSWORD_", "BOT_WS_PASSWORD_")
_SECRET_ENV_SUFFIX = ("_PASSWORD", "_SECRET", "_SECRET_KEY", "_SECRET_ACCESS_KEY",
                      "_ACCESS_KEY_ID", "_MASTER_KEY", "_PRIVATE_KEY", "_TOKEN",
                      "_AUTHORIZATION_TOKEN")


def _sanitized_env(env=None):
    src_env = os.environ if env is None else env
    return {
        k: v for k, v in src_env.items()
        if not (k in _SECRET_ENV or k.startswith(_SECRET_ENV_PREFIX) or k.endswith(_SECRET_ENV_SUFFIX))
    }


def _validate_dataset_name(ds: str) -> str:
    if not isinstance(ds, str) or not ds or "@" in ds or "#" in ds:
        raise ValueError(f"Invalid ZFS dataset name: {ds!r}")
    for seg in ds.split("/"):
        if not seg or seg in (".", "..") or seg.startswith("-") or not _ZFS_DS_SEG_RE.match(seg):
            raise ValueError(f"Invalid ZFS dataset name: {ds!r}")
    return ds


def _validate_dataset_prop(prop: str, val: Any) -> Tuple[str, str]:
    p_s = str(prop)
    v_s = str(val)
    if p_s not in ALLOWED_TUNER_DATASET_PROPS:
        raise ValueError(f"Dataset property {p_s!r} is not allowlisted for tuner mutation")
    if p_s == "sync" and v_s.lower() == "disabled":
        raise ValueError("Refusing to set sync=disabled")
    if not _ZFS_PROP_VAL_RE.match(v_s):
        raise ValueError(f"Invalid property value for {p_s!r}: {v_s!r}")
    return p_s, v_s


def _check_dataset_scope(ds_name: str, allowed_prefixes: Optional[List[str]] = None) -> None:
    _validate_dataset_name(ds_name)
    if allowed_prefixes is None:
        return
    norm_prefixes = [_validate_dataset_name(px.rstrip("/")) for px in allowed_prefixes]
    if not any(ds_name == px or ds_name.startswith(px + "/") for px in norm_prefixes):
        raise ValueError(f"Dataset {ds_name!r} is outside allowed_prefixes {norm_prefixes!r}")


# ---------------------------------------------------------------------------
# Helpers & Version Parsing
# ---------------------------------------------------------------------------

ACTIVE_CHILDREN: Dict[int, Any] = {}


def _child_die_with_parent():
    try:
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        libc.prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG
    except Exception:
        pass


def run_cmd(cmd: List[str], check: bool = False, timeout: int = 60) -> Tuple[int, str, str]:
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_sanitized_env(),
            start_new_session=True,
            preexec_fn=_child_die_with_parent,
        )
        ACTIVE_CHILDREN[proc.pid] = proc
        try:
            out, err = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                proc.kill()
            out, err = proc.communicate()
            ACTIVE_CHILDREN.pop(proc.pid, None)
            raise
        ACTIVE_CHILDREN.pop(proc.pid, None)
        proc = subprocess.CompletedProcess(cmd, proc.returncode, out, err)
        if check and proc.returncode != 0:
            raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stderr.strip()}")
        return proc.returncode, proc.stdout, proc.stderr
    except FileNotFoundError:
        if check:
            raise
        return 127, "", f"command not found: {cmd[0]}"


def parse_zfs_version(raw: str) -> Dict[str, Any]:
    """Parse zfs --version output into structured version & capability flags."""
    userland = None
    kmod = None
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("zfs-kmod-"):
            kmod = line[len("zfs-kmod-"):]
        elif line.startswith("zfs-"):
            userland = line[len("zfs-"):]

    active = kmod or userland or "0.0.0"
    m = re.match(r"(\d+)\.(\d+)\.(\d+)", active)
    major, minor, patch = (int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else (0, 0, 0)
    is_pve = "pve" in active.lower()
    ver_tuple = (major, minor, patch)

    return {
        "userland": userland,
        "kmod": kmod,
        "active": active,
        "major": major,
        "minor": minor,
        "patch": patch,
        "is_pve": is_pve,
        "supports_prefetch_prop": ver_tuple >= (2, 2, 6),
        "supports_direct_prop": ver_tuple >= (2, 3, 0),
        "supports_fast_dedup": ver_tuple >= (2, 3, 0),
        "supports_shrinker_seeks": ver_tuple >= (2, 3, 0),
        "supports_evict_threads": ver_tuple >= (2, 3, 0),
        "supports_evict_batches_limit": ver_tuple >= (2, 4, 0),
        "default_arc_max_policy": "max(5/8 RAM, RAM - 1 GiB)" if ver_tuple >= (2, 3, 0) else "50% RAM",
    }


def parse_meminfo(text: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for line in text.splitlines():
        m = re.match(r"^(\w+):\s+(\d+)\s*(kB)?", line)
        if m:
            val = int(m.group(2))
            if m.group(3) == "kB":
                val *= 1024
            out[m.group(1)] = val
    return out


def parse_arcstats(text: str) -> Dict[str, int]:
    stats: Dict[str, int] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[2].lstrip("-").isdigit():
            stats[parts[0]] = int(parts[2])
    return stats


def read_arcstats(path: Optional[Path] = None) -> Dict[str, int]:
    # Resolve at call time so the watchdog, which overrides ARCSTATS_PATH, reads the right file.
    if path is None:
        path = ARCSTATS_PATH
    if not path.exists():
        return {}
    return parse_arcstats(path.read_text(encoding="utf-8", errors="replace"))


def read_mem_psi(path: Path = Path("/proc/pressure/memory")) -> Dict[str, float]:
    out: Dict[str, float] = {}
    if not path.exists():
        return out
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if not parts:
                continue
            kind = parts[0]
            for kv in parts[1:]:
                if "=" in kv:
                    k, v = kv.split("=", 1)
                    try:
                        out[f"{kind}_{k}"] = float(v)
                    except ValueError:
                        pass
    except OSError:
        pass
    return out


def parse_modprobe_zfs_conf(text: str) -> Dict[str, str]:
    params: Dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        m = re.match(r"^options\s+zfs\s+(.+)$", line)
        if m:
            for token in m.group(1).split():
                if "=" in token:
                    k, v = token.split("=", 1)
                    params[k.strip()] = v.strip()
    return params


def fmt_bytes(n: int) -> str:
    if n >= GIB:
        return f"{n / GIB:.2f} GiB"
    if n >= MIB:
        return f"{n / MIB:.1f} MiB"
    if n >= 1024:
        return f"{n / 1024:.1f} KiB"
    return f"{n} B"


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] + (s[c] - s[f]) * (k - f)


# ---------------------------------------------------------------------------
# Bundled Defaults & Self-Contained Loaders (JSON schema preferred over MD)
# ---------------------------------------------------------------------------

def default_workload_profile() -> Dict[str, Any]:
    return {
        "schema_version": WORKLOAD_SCHEMA_VERSION,
        "source": "bundled-default",
        "total_bytes": 512 * MIB,
        "total_files": 2500,
        "estimated_compression_ratio": 1.35,
        "sqlite_share_pct": 18.0,
        "small_file_share_pct": 80.0,
        "hot_working_set_mb": 512.0,
        "dedup_ratio_4k": 1.03,
        "dedup_ratio_16k": 1.02,
        "dedup_ratio_estimate": 1.03,
        "churn_24h_pct": 55.0,
        "churn_7d_pct": 74.0,
    }


def profile_data_directory(
    data_dir: Path,
    max_files: int = 5000,
    max_sample_mb: int = 64,
    seed: int = 42,
    metadata_only: bool = False,
) -> Dict[str, Any]:
    """Read-only statistical profiler for any user data directory.

    Emits aggregate statistics ONLY (zero file names, paths, or content).
    Estimates working set, file size mix, SQLite share, empirical compressibility (zlib),
    and 4 KiB / 16 KiB block duplication ratios.
    """
    if not data_dir.exists() or not data_dir.is_dir():
        raise FileNotFoundError(f"Data directory does not exist: {data_dir}")

    now = time.time()
    day_ago = now - 86400
    week_ago = now - 7 * 86400

    total_files = 0
    total_bytes = 0
    small_files = 0
    sqlite_bytes = 0
    bytes_24h = 0
    bytes_7d = 0
    candidates: List[Tuple[Path, int]] = []

    for root, _dirs, files in os.walk(data_dir, followlinks=False):
        for fn in files:
            p = Path(root) / fn
            try:
                st = p.lstat()
            except OSError:
                continue
            if not os.path.isfile(p) or os.path.islink(p):
                continue
            sz = st.st_size
            total_files += 1
            total_bytes += sz
            if sz <= 16 * 1024:
                small_files += 1
            low = fn.lower()
            if low.endswith((".db", ".sqlite", ".sqlite3", ".db-wal", ".db-shm", "-wal", "-shm")):
                sqlite_bytes += sz
            if st.st_mtime >= day_ago:
                bytes_24h += sz
            if st.st_mtime >= week_ago:
                bytes_7d += sz
            if sz > 0 and len(candidates) < max_files * 3:
                candidates.append((p, sz))
            if total_files >= max_files * 10:
                break
        if total_files >= max_files * 10:
            break

    # Deterministic reservoir / shuffle sample up to max_sample_mb
    rng = random.Random(seed)
    rng.shuffle(candidates)
    sample_budget = max_sample_mb * MIB
    sampled_bytes = 0
    compressed_bytes = 0
    chunks_4k_total = 0
    chunks_4k_uniq: set[bytes] = set()
    chunks_16k_total = 0
    chunks_16k_uniq: set[bytes] = set()

    for p, sz in ([] if metadata_only else candidates):
        if sampled_bytes >= sample_budget:
            break
        to_read = min(sz, 1 * MIB, sample_budget - sampled_bytes)
        if to_read <= 0:
            break
        try:
            fd = os.open(str(p), os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NOATIME", 0))
            with os.fdopen(fd, "rb") as f:
                data = f.read(to_read)
        except OSError:
            continue
        if not data:
            continue
        sampled_bytes += len(data)
        compressed_bytes += len(zlib.compress(data, level=3))

        # 4 KiB & 16 KiB non-zero chunk dedup estimate
        for off in range(0, len(data), 4096):
            blk = data[off:off + 4096]
            if len(blk) == 4096 and any(blk):
                chunks_4k_total += 1
                chunks_4k_uniq.add(hashlib.blake2b(blk, digest_size=16).digest())
        for off in range(0, len(data), 16384):
            blk = data[off:off + 16384]
            if len(blk) == 16384 and any(blk):
                chunks_16k_total += 1
                chunks_16k_uniq.add(hashlib.blake2b(blk, digest_size=16).digest())

    comp_ratio = round(sampled_bytes / compressed_bytes, 3) if compressed_bytes > 0 else 1.0
    dedup_4k = round(chunks_4k_total / len(chunks_4k_uniq), 4) if chunks_4k_uniq else 1.0
    dedup_16k = round(chunks_16k_total / len(chunks_16k_uniq), 4) if chunks_16k_uniq else 1.0

    # Hot working set: prefer 7-day active bytes if non-trivial, else 50% of total corpus (min 64 MiB)
    hot_bytes = bytes_7d if bytes_7d >= max(16 * MIB, int(total_bytes * 0.15)) else int(total_bytes * 0.50)
    hot_ws_mb = round(max(64.0, hot_bytes / MIB), 2)

    return {
        "schema_version": WORKLOAD_SCHEMA_VERSION,
        "profiled_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": "profile:sampled-directory",
        "truncated": total_files >= max_files * 10,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / MIB, 2),
        "total_files": total_files,
        "sampled_mb": round(sampled_bytes / MIB, 2),
        "estimated_compression_ratio": comp_ratio,
        "sqlite_share_pct": round((sqlite_bytes / total_bytes) * 100.0, 2) if total_bytes > 0 else 0.0,
        "small_file_share_pct": round((small_files / total_files) * 100.0, 2) if total_files > 0 else 0.0,
        "hot_working_set_mb": hot_ws_mb,
        "dedup_ratio_4k": dedup_4k,
        "dedup_ratio_16k": dedup_16k,
        "dedup_ratio_estimate": dedup_16k,
        "churn_24h_pct": round((bytes_24h / total_bytes) * 100.0, 2) if total_bytes > 0 else 0.0,
        "churn_7d_pct": round((bytes_7d / total_bytes) * 100.0, 2) if total_bytes > 0 else 0.0,
    }


def _normalize_workload_json(data: Dict[str, Any], base: Dict[str, Any], source: str) -> Dict[str, Any]:
    merged = {**base, "source": source}
    # Support nested workload.json schema: {default_profile: "...", profiles: {...}}
    if "profiles" in data and isinstance(data["profiles"], dict):
        def_key = data.get("default_profile") or next(iter(data["profiles"]), None)
        prof = data["profiles"].get(def_key, {}) if def_key else {}
        size_keys = ("total_bytes", "total_logical_bytes", "total_logical_mib", "total_mib", "total_mb")
        if isinstance(prof, dict) and not any(k in prof for k in size_keys):
            # default profile (e.g. v3_production_tier1_calibrated) carries only calibration; inherit corpus
            # stats from the newest kept profile that has them.
            for k in reversed(list(data["profiles"].keys())):
                cand = data["profiles"][k]
                if isinstance(cand, dict) and any(sk in cand for sk in size_keys):
                    prof = {**cand, **{kk: vv for kk, vv in prof.items() if kk not in cand}}
                    break
        if isinstance(prof, dict):
            if "total_bytes" in prof:
                merged["total_bytes"] = int(prof["total_bytes"])
            elif "total_logical_bytes" in prof:
                merged["total_bytes"] = int(prof["total_logical_bytes"])
            elif "total_logical_mib" in prof:
                merged["total_bytes"] = int(float(prof["total_logical_mib"]) * MIB)
            elif "total_mib" in prof:
                merged["total_bytes"] = int(float(prof["total_mib"]) * MIB)
            elif "total_mb" in prof:
                merged["total_bytes"] = int(float(prof["total_mb"]) * MIB)
            if "total_files" in prof:
                merged["total_files"] = int(prof["total_files"])
            if "sqlite_share_pct" in prof:
                merged["sqlite_share_pct"] = float(prof["sqlite_share_pct"])
            if "small_file_share_pct" in prof:
                merged["small_file_share_pct"] = float(prof["small_file_share_pct"])
            if "hot_working_set_mb" in prof:
                merged["hot_working_set_mb"] = float(prof["hot_working_set_mb"])
            elif merged.get("total_bytes"):
                merged["hot_working_set_mb"] = round(max(64.0, (merged["total_bytes"] / MIB) * 0.50), 2)
            # Compressibility & dedup nested objects
            comp = prof.get("compressibility") or prof.get("compression_ratio")
            if isinstance(comp, dict) and "aggregate_ratio" in comp:
                merged["estimated_compression_ratio"] = float(comp["aggregate_ratio"])
            elif isinstance(comp, (int, float)):
                merged["estimated_compression_ratio"] = float(comp)
            elif "estimated_compression_ratio" in prof:
                merged["estimated_compression_ratio"] = float(prof["estimated_compression_ratio"])
            dd = prof.get("observed_dedup_ratio")
            if isinstance(dd, dict):
                if "block_4k" in dd:
                    merged["dedup_ratio_4k"] = float(dd["block_4k"])
                if "block_16k" in dd:
                    merged["dedup_ratio_16k"] = float(dd["block_16k"])
                    merged["dedup_ratio_estimate"] = float(dd["block_16k"])
            merged["selected_profile"] = def_key
            return merged
    merged.update(data)
    merged["source"] = source
    if "dedup_ratio_estimate" not in data and "dedup_ratio_16k" in data:
        merged["dedup_ratio_estimate"] = data["dedup_ratio_16k"]
    return merged


def load_workload_profile(
    workload_json: Optional[Path] = None,
    shared_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Load workload profile: prefer JSON schema (--workload-json or WORKLOAD.json), fallback to WORKLOAD.md, else bundled defaults."""
    profile = default_workload_profile()

    # 1) Explicit JSON (fail loudly if missing/malformed) or WORKLOAD.json
    if workload_json is not None:
        if not workload_json.exists():
            raise FileNotFoundError(f"Explicit workload JSON not found: {workload_json}")
        data = json.loads(workload_json.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"Workload JSON must be an object: {workload_json}")
        return _normalize_workload_json(data, profile, str(workload_json))

    if shared_dir:
        for fname in ("workload.json", "WORKLOAD.json"):
            jp = shared_dir / fname
            if jp.exists():
                try:
                    data = json.loads(jp.read_text(encoding="utf-8"))
                    if isinstance(data, dict):
                        return _normalize_workload_json(data, profile, str(jp))
                except (OSError, json.JSONDecodeError):
                    pass

    # 2) Legacy Markdown fallback (WORKLOAD.md)
    if shared_dir:
        mp = shared_dir / "WORKLOAD.md"
        if mp.exists():
            text = mp.read_text(encoding="utf-8", errors="replace")
            profile["source"] = str(mp)
            patterns = [
                ("estimated_compression_ratio", r"(?:overall\s+aggregate\s+ratio|compression[ _-]*ratio)[^0-9]*([0-9]+\.?[0-9]*)x?", float),
                ("sqlite_share_pct", r"sqlite\s+share[^\n]*?([0-9]+\.?[0-9]*)\s*%", float),
                ("small_file_share_pct", r"small[^\n]*?([0-9]+\.?[0-9]*)\s*%\s*of\s+files|small[ _-]*files?:\s*([0-9]+\.?[0-9]*)\s*%", float),
                ("hot_working_set_mb", r"working[ _-]*set[^0-9]*([0-9]+\.?[0-9]*)\s*(?:MiB|MB)", float),
                ("dedup_ratio_estimate", r"(?:4\s*KiB\s+chunks|dedup(?:lication)?[ _-]*ratio)[^0-9]*([0-9]+\.?[0-9]*)x?", float),
            ]
            for key, pat, cast in patterns:
                m = re.search(pat, text, flags=re.IGNORECASE)
                if m:
                    val_str = next((g for g in m.groups() if g is not None), None)
                    if val_str is not None:
                        try:
                            profile[key] = cast(val_str)
                        except ValueError:
                            pass
            # Also extract total observed corpus size if present (MiB or GiB)
            m_gb = re.search(r"total\s+observed[^\n]*?([0-9]+\.?[0-9]*)\s*(GiB|GB|MiB|MB)", text, flags=re.IGNORECASE)
            if m_gb:
                val = float(m_gb.group(1))
                unit = m_gb.group(2).lower()
                total_mb = val * 1024.0 if "g" in unit else val
                profile["total_bytes"] = int(total_mb * MIB)
                if "working_set" not in text.lower():
                    profile["hot_working_set_mb"] = round(max(64.0, total_mb * 0.60), 2)
    return profile


def default_props_candidates() -> Dict[str, Any]:
    return {
        "source": "bundled-default",
        "workspace": {
            "compression": "zstd-3",
            "recordsize": "128K",
            "atime": "off",
            "xattr": "sa",
            "dnodesize": "auto",
            "redundant_metadata": "most",
            "logbias": "latency",
            "sync": "standard",
        },
        "sqlite": {
            "compression": "lz4",
            "recordsize": "16K",
            "atime": "off",
            "xattr": "sa",
            "dnodesize": "auto",
            "redundant_metadata": "most",
            "logbias": "latency",
            "sync": "standard",
        },
        "archive": {
            "compression": "zstd-6",
            "recordsize": "1M",
            "atime": "off",
            "xattr": "sa",
            "dnodesize": "auto",
            "redundant_metadata": "some",
            "logbias": "throughput",
            "sync": "standard",
        },
    }


def _props_candidates_path(shared_dir: Optional[Path]) -> Optional[Path]:
    """PROPS-CANDIDATES.json in shared_dir, else the in-repo vendored props_candidates.json next to this module."""
    if shared_dir:
        for name in ("PROPS-CANDIDATES.json", "props_candidates.json"):
            p = Path(shared_dir) / name
            if p.exists():
                return p
    p = Path(__file__).resolve().with_name("props_candidates.json")
    return p if p.exists() else None


def _load_props_schema(shared_dir: Optional[Path]) -> Dict[str, Any]:
    p = _props_candidates_path(shared_dir)
    try:
        raw = json.loads(p.read_text(encoding="utf-8")) if p else {}
    except (OSError, json.JSONDecodeError):
        raw = {}
    return raw if isinstance(raw, dict) else {}


def load_props_candidates(shared_dir: Optional[Path], has_slog: bool = False) -> Dict[str, Any]:
    defaults = default_props_candidates()
    if not shared_dir:
        return defaults
    p = _props_candidates_path(shared_dir)
    if p is None:
        return defaults
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return defaults

    merged = {
        "source": str(p),
        "workspace": dict(defaults["workspace"]),
        "sqlite": dict(defaults["sqlite"]),
        "archive": dict(defaults["archive"]),
    }
    if isinstance(data, dict):
        # v1.0 schema from ks-zfs/props: universal_defaults + pareto_candidates + auto_tuner_rules
        univ = data.get("universal_defaults")
        if isinstance(univ, dict):
            ds_univ = {k: str(v) for k, v in univ.items() if k != "ashift"}
            for cls in ("workspace", "sqlite", "archive"):
                merged[cls].update(ds_univ)

        pareto = data.get("pareto_candidates")
        if isinstance(pareto, list) and pareto and str(data.get("schema_version", "1.0")).startswith("2"):
            # schema 2.0: first entry is the stock reference; guidance prefers zstd-1 for space/replication.
            pick = next((c for c in pareto if isinstance(c, dict) and c.get("id") == "zstd1"), None)
            if pick and isinstance(pick.get("props"), dict):
                merged["workspace"].update({k: str(v) for k, v in pick["props"].items()})
                merged["selected_pareto_id"] = "zstd1"
            merged["schema_version"] = str(data.get("schema_version"))
            merged["guidance"] = data.get("auto_tuner_guidance", [])
            pareto = None
        if isinstance(pareto, list) and pareto:
            top = pareto[0]
            if isinstance(top, dict) and isinstance(top.get("props"), dict):
                merged["workspace"].update({k: str(v) for k, v in top["props"].items()})
                merged["selected_pareto_id"] = top.get("id", "top")

        # Apply SLOG rule and cold_media_archive rule from auto_tuner_rules.
        # Schema 4.0 publishes explicit per-class properties, which take precedence.
        schema4 = str(data.get("schema_version", "")).startswith("4")
        if not schema4:
            for cls in ("workspace", "sqlite"):
                merged[cls]["logbias"] = "latency" if has_slog else "throughput"
        for rule in data.get("auto_tuner_rules", []):
            if isinstance(rule, dict) and "cold_media_archive" in str(rule.get("condition", "")):
                if isinstance(rule.get("set"), dict):
                    merged["archive"].update({k: str(v) for k, v in rule["set"].items()})

        # Legacy/flat schemas
        src = data.get("profiles", data)
        if isinstance(src, dict):
            for cls in ("workspace", "sqlite", "archive"):
                if isinstance(src.get(cls), dict):
                    merged[cls].update(src[cls])
            if isinstance(src.get("recommended"), dict):
                merged["workspace"].update(src["recommended"])
        if isinstance(data.get("candidates"), list) and data["candidates"]:
            top = data["candidates"][0]
            if isinstance(top, dict) and isinstance(top.get("properties"), dict):
                merged["workspace"].update(top["properties"])
    return merged


def default_dedup_rules() -> Dict[str, Any]:
    return {
        "source": "bundled-default",
        "enable_by_default": False,
        "require_fast_dedup": True,
        "min_ram_gib": 16.0,
        "min_dedup_ratio": 2.0,
        "min_net_saved_gb": 20.0,
        "dedup_property": "blake3",
        "max_ddt_ram_fraction_of_arc_max": 0.25,
        "ddt_arc_meta_balance_boost": 1500,
    }


def load_dedup_rules(shared_dir: Optional[Path]) -> Dict[str, Any]:
    """Load DEDUP-RULES.json supporting both flat schema and DEDUP-RULES.json v1.0 schema."""
    defaults = default_dedup_rules()
    if shared_dir:
        p = Path(shared_dir) / "DEDUP-RULES.json"
        if not p.exists() and (Path(shared_dir) / "dedup_rules.json").exists():
            p = Path(shared_dir) / "dedup_rules.json"
    else:
        p = Path(__file__).resolve().with_name("dedup_rules.json")
    if not p.exists():
        return defaults
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return defaults
    except (OSError, json.JSONDecodeError):
        return defaults

    out = dict(defaults)
    out["source"] = str(p)

    # Support v1.0 nested schema from ks-zfs/dedup
    if "enable_conditions_all_required" in data:
        cond = data["enable_conditions_all_required"]
        out["enable_by_default"] = data.get("default_policy", {}).get("dedup", "off") != "off"
        def _num(v, default):
            # schema 2.0 wraps conditions as {"value": ...}; null means "no numeric gate"
            if isinstance(v, dict):
                v = v.get("value", default)
            if v is None:
                return default
            try:
                return float(v)
            except (TypeError, ValueError):
                return default
        rf = cond.get("require_fast_dedup_feature", True)
        out["require_fast_dedup"] = bool(rf.get("value", True) if isinstance(rf, dict) else rf)
        out["min_dedup_ratio"] = _num(cond.get("min_simulated_post_compression_dedup_ratio", cond.get("min_post_compression_dedup_ratio")), 2.0)
        out["min_net_saved_gb"] = _num(cond.get("min_net_saved_gb"), 20.0)
        out["max_ddt_ram_fraction_of_arc_max"] = _num(cond.get("max_ddt_ram_fraction_of_arc_max"), 0.25)
        out["dedup_rules_schema_version"] = str(data.get("schema_version", "1.0"))
        if "when_enabled_required_settings" in data:
            out["dedup_property"] = str(data["when_enabled_required_settings"].get("dedup_property", "blake3"))
    elif str(data.get("schema_version", "")).startswith("3"):
        # Schema 3.0: one per-dataset decision procedure, evaluated by dedup_rules_decision().
        out["schema3"] = data
        out["dedup_rules_schema_version"] = str(data.get("schema_version"))
        out["dedup_property"] = str((data.get("when_enabled_required_settings") or {}).get("dedup_property", "blake3"))
    else:
        out.update(data)
    return out


# ---------------------------------------------------------------------------
# Subcommand: probe
# ---------------------------------------------------------------------------

def probe_disks(sys_block: Path = Path("/sys/block")) -> List[Dict[str, Any]]:
    disks: List[Dict[str, Any]] = []
    if not sys_block.exists():
        return disks
    for dev in sorted(sys_block.iterdir()):
        name = dev.name
        if re.match(r"^(loop|ram|dm-|sr|fd|zram)", name):
            continue
        size_p = dev / "size"
        rot_p = dev / "queue" / "rotational"
        model_p = dev / "device" / "model"
        try:
            sectors = int(size_p.read_text().strip()) if size_p.exists() else 0
            rotational = int(rot_p.read_text().strip()) if rot_p.exists() else 1
            model = model_p.read_text().strip() if model_p.exists() else ""
        except (OSError, ValueError):
            continue
        if sectors == 0:
            continue
        kind = "nvme" if name.startswith("nvme") else ("ssd" if rotational == 0 else "hdd")
        disks.append({
            "name": name,
            "size_bytes": sectors * 512,
            "size_gib": round((sectors * 512) / GIB, 2),
            "rotational": bool(rotational),
            "kind": kind,
            "model": model,
        })
    return disks


def probe_sysfs_arc_params(param_dir: Path = ARC_SYSFS_DIR) -> Dict[str, str]:
    params: Dict[str, str] = {}
    if not param_dir.exists():
        return params
    for p in sorted(param_dir.iterdir()):
        if any(tok in p.name for tok in ("arc", "l2arc", "prefetch", "dnode", "bclone")):
            try:
                params[p.name] = p.read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                pass
    return params


def probe_host() -> Dict[str, Any]:
    meminfo = parse_meminfo(Path("/proc/meminfo").read_text(encoding="utf-8")) if Path("/proc/meminfo").exists() else {}
    os_release: Dict[str, str] = {}
    if Path("/etc/os-release").exists():
        for line in Path("/etc/os-release").read_text(encoding="utf-8", errors="replace").splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                os_release[k] = v.strip().strip('"')

    cpu_model = ""
    if Path("/proc/cpuinfo").exists():
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.lower().startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break

    rc_v, out_v, _ = run_cmd(["zfs", "--version"])
    zfs_ver = parse_zfs_version(out_v if rc_v == 0 else "")
    is_proxmox = Path("/etc/pve").exists() or zfs_ver["is_pve"]

    modprobe_parsed: Dict[str, str] = {}
    if MODPROBE_ZFS_CONF.exists():
        try:
            modprobe_parsed = parse_modprobe_zfs_conf(MODPROBE_ZFS_CONF.read_text(encoding="utf-8", errors="replace"))
        except OSError:
            pass

    rc_p, out_p, _ = run_cmd(["zpool", "list", "-Hp", "-o", "name,size,alloc,free,health"])
    pools: List[Dict[str, Any]] = []
    if rc_p == 0:
        for line in out_p.splitlines():
            cols = line.split("\t")
            if len(cols) >= 5:
                pools.append({
                    "name": cols[0],
                    "size_bytes": int(cols[1]) if cols[1].isdigit() else 0,
                    "alloc_bytes": int(cols[2]) if cols[2].isdigit() else 0,
                    "free_bytes": int(cols[3]) if cols[3].isdigit() else 0,
                    "health": cols[4],
                })

    has_l2arc = False
    has_slog = False
    if pools:
        rc_s, out_s, _ = run_cmd(["zpool", "status"])
        if rc_s == 0:
            if re.search(r"^\s+cache\s*$", out_s, flags=re.MULTILINE):
                has_l2arc = True
            if re.search(r"^\s+logs\s*$", out_s, flags=re.MULTILINE):
                has_slog = True

    arcstats = read_arcstats()
    mem_total = meminfo.get("MemTotal", 0)
    mem_avail = meminfo.get("MemAvailable", 0)
    arc_cur = arcstats.get("size", 0)
    non_arc_used = max(0, mem_total - mem_avail - arc_cur)

    return {
        "probed_at_utc": datetime.now(timezone.utc).isoformat(),
        "hostname": platform.node(),
        "kernel": platform.release(),
        "arch": platform.machine(),
        "os": os_release.get("PRETTY_NAME", platform.platform()),
        "is_proxmox": is_proxmox,
        "cpu": {"count": os.cpu_count() or 1, "model": cpu_model},
        "memory": {
            "total_bytes": mem_total,
            "available_bytes": mem_avail,
            "non_arc_used_bytes": non_arc_used,
            "swap_total_bytes": meminfo.get("SwapTotal", 0),
            "swap_free_bytes": meminfo.get("SwapFree", 0),
            "total_gib": round(mem_total / GIB, 2),
        },
        "memory_psi": read_mem_psi(),
        "disks": probe_disks(),
        "zfs_version": zfs_ver,
        "modprobe_zfs_conf": {
            "exists": MODPROBE_ZFS_CONF.exists(),
            "path": str(MODPROBE_ZFS_CONF),
            "params": modprobe_parsed,
        },
        "sysfs_arc_params": probe_sysfs_arc_params(),
        "arcstats_snapshot": {
            k: arcstats.get(k, 0)
            for k in (
                "size", "c", "c_min", "c_max", "data_size", "metadata_size",
                "dnode_size", "compressed_size", "uncompressed_size",
                "hits", "misses", "mru_ghost_hits", "mfu_ghost_hits",
                "memory_throttle_count", "memory_direct_count",
            )
            if k in arcstats
        },
        "pools": pools,
        "has_l2arc": has_l2arc,
        "has_slog": has_slog,
    }


# ---------------------------------------------------------------------------
# Subcommand: bench (Direct-I/O Loop Vdev Default, >=3 Repeats, Flock + Restore)
# ---------------------------------------------------------------------------

def write_sysfs_param(name: str, value: str) -> None:
    (ARC_SYSFS_DIR / name).write_text(f"{value}\n", encoding="utf-8")


def read_sysfs_param(name: str) -> Optional[str]:
    p = ARC_SYSFS_DIR / name
    return p.read_text(encoding="utf-8").strip() if p.exists() else None


def open_lock_file(lock_path: Path):
    """Open lock file safely even under Linux fs.protected_regular=2 in sticky /tmp."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(lock_path), os.O_RDONLY | nofollow)
    except FileNotFoundError:
        try:
            fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_RDWR | nofollow, 0o600)
        except FileExistsError:
            fd = os.open(str(lock_path), os.O_RDONLY | nofollow)
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        os.close(fd)
        raise OSError(f"Lock path is not a regular file: {lock_path}")
    fh = os.fdopen(fd, "r", encoding="utf-8")
    timeout = lock_timeout_sec()
    deadline = time.monotonic() + timeout
    while True:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except BlockingIOError:
            if time.monotonic() >= deadline:
                fh.close()
                raise RuntimeError(
                    "Timed out after %.0f s waiting for lock %s held by another tuner, benchmark or outer flock; "
                    "not waiting indefinitely. Do not wrap this command in flock on the same file." % (timeout, lock_path))
            time.sleep(0.5)


def lock_timeout_sec() -> float:
    try:
        v = float(os.environ.get("KS_ZFS_LOCK_TIMEOUT_SEC", "120"))
    except ValueError:
        v = 120.0
    return max(0.0, v)


def generate_synthetic_dataset(root: Path, working_set_mb: int, sqlite_share_pct: float = 17.7, seed: int = 42) -> Dict[str, Any]:
    """Generate deterministic Keelstate bimodal dataset (~55% incompressible media, ~27% text, ~18% SQLite WAL)."""
    rng = random.Random(seed)
    root.mkdir(parents=True, exist_ok=True)
    files_dir = root / "workspace"
    files_dir.mkdir(exist_ok=True)

    total_bytes = working_set_mb * MIB
    sqlite_target = int(total_bytes * (sqlite_share_pct / 100.0))
    media_target = int(total_bytes * 0.55)
    text_target = max(MIB, total_bytes - sqlite_target - media_target)

    words = (
        "keelstate", "dataset", "snapshot", "epoch", "journal", "memory", "agent",
        "session", "transcript", "checkpoint", "sync", "replication", "manifest",
        "volume", "block", "record", "cache", "index", "query", "vector", "state",
    )

    written = 0
    file_paths: List[Path] = []
    idx = 0

    text_written = 0
    text_sizes = [16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024, 256 * 1024]
    while text_written < text_target:
        sz = min(text_sizes[idx % len(text_sizes)], max(4096, text_target - text_written))
        subdir = files_dir / f"t{idx % 16:02d}"
        subdir.mkdir(exist_ok=True)
        fp = subdir / f"txt_{idx:05d}.jsonl"
        lines = []
        cur = 0
        while cur < sz:
            w1, w2, w3 = words[rng.randrange(len(words))], words[rng.randrange(len(words))], words[rng.randrange(len(words))]
            ln = f'{{"id":{idx},"n":{cur},"op":"{w1}.{w2}","tag":"{w3}","v":{rng.randint(0,999999)}}}\n'.encode("ascii")
            lines.append(ln)
            cur += len(ln)
        fp.write_bytes(b"".join(lines)[:sz])
        file_paths.append(fp)
        text_written += sz
        written += sz
        idx += 1

    media_written = 0
    media_sizes = [512 * 1024, 1024 * 1024, 2 * 1024 * 1024]
    while media_written < media_target:
        sz = min(media_sizes[idx % len(media_sizes)], max(65536, media_target - media_written))
        subdir = files_dir / f"m{idx % 8:02d}"
        subdir.mkdir(exist_ok=True)
        fp = subdir / f"blob_{idx:05d}.bin"
        fp.write_bytes(rng.randbytes(sz))
        file_paths.append(fp)
        media_written += sz
        written += sz
        idx += 1

    db_path = root / "state.db"
    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA page_size=4096;")
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, k TEXT, v BLOB);")
    rows_needed = max(500, sqlite_target // 2200)
    batch = []
    for i in range(rows_needed):
        payload = f"row:{i}:keelstate:epoch:{i % 97}:".encode("ascii") + rng.randbytes(1024) + (b"keelstate_state_kv_" * 48)
        batch.append((i, f"key_{i:07d}", payload[:2048]))
        if len(batch) >= 500:
            conn.executemany("INSERT INTO kv VALUES (?, ?, ?)", batch)
            batch.clear()
    if batch:
        conn.executemany("INSERT INTO kv VALUES (?, ?, ?)", batch)
    conn.execute("CREATE INDEX idx_kv_k ON kv(k);")
    conn.commit()
    conn.close()

    return {
        "files_count": len(file_paths),
        "files_bytes": written,
        "sqlite_rows": rows_needed,
        "sqlite_bytes": db_path.stat().st_size if db_path.exists() else 0,
        "file_paths": [str(p) for p in file_paths],
        "db_path": str(db_path),
    }


def run_read_pass(
    file_paths: List[str],
    db_path: str,
    sqlite_rows: int,
    ops_files: int = 450,
    ops_sqlite: int = 250,
    seed: int = 101,
) -> Dict[str, Any]:
    rng = random.Random(seed)
    lat_us: List[float] = []
    bytes_read = 0
    n_files = len(file_paths)

    t0 = time.perf_counter()
    hot_n = max(1, int(n_files * 0.30))
    for _ in range(ops_files):
        fp = file_paths[rng.randrange(hot_n)] if rng.random() < 0.70 else file_paths[rng.randrange(n_files)]
        ts = time.perf_counter()
        with open(fp, "rb") as f:
            data = f.read()
        te = time.perf_counter()
        bytes_read += len(data)
        lat_us.append((te - ts) * 1e6)

    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    hot_rows = max(1, int(sqlite_rows * 0.25))
    for _ in range(ops_sqlite):
        rid = rng.randrange(hot_rows) if rng.random() < 0.70 else rng.randrange(sqlite_rows)
        ts = time.perf_counter()
        row = cur.execute("SELECT v FROM kv WHERE id = ?", (rid,)).fetchone()
        te = time.perf_counter()
        if row and row[0]:
            bytes_read += len(row[0])
        lat_us.append((te - ts) * 1e6)
    conn.close()

    elapsed = max(1e-6, time.perf_counter() - t0)
    total_ops = ops_files + ops_sqlite
    return {
        "elapsed_sec": round(elapsed, 4),
        "total_ops": total_ops,
        "bytes_read": bytes_read,
        "iops": round(total_ops / elapsed, 2),
        "throughput_mb_s": round((bytes_read / MIB) / elapsed, 2),
        "p50_us": round(percentile(lat_us, 50), 1),
        "p95_us": round(percentile(lat_us, 95), 1),
        "p99_us": round(percentile(lat_us, 99), 1),
        "mean_us": round(statistics.mean(lat_us) if lat_us else 0.0, 1),
    }


def arcstats_delta(before: Dict[str, int], after: Dict[str, int]) -> Dict[str, Any]:
    def d(k: str) -> int:
        return max(0, after.get(k, 0) - before.get(k, 0))

    hits, misses = d("hits"), d("misses")
    dd_h, dd_m = d("demand_data_hits"), d("demand_data_misses")
    dm_h, dm_m = d("demand_metadata_hits"), d("demand_metadata_misses")
    pd_h, pd_m = d("prefetch_data_hits"), d("prefetch_data_misses")
    comp, uncomp = after.get("compressed_size", 0), after.get("uncompressed_size", 0)

    return {
        "hits": hits,
        "misses": misses,
        "hit_ratio": round(hits / (hits + misses), 4) if (hits + misses) > 0 else 0.0,
        "demand_data_hits": dd_h,
        "demand_data_misses": dd_m,
        "demand_data_hit_ratio": round(dd_h / (dd_h + dd_m), 4) if (dd_h + dd_m) > 0 else 0.0,
        "demand_meta_hits": dm_h,
        "demand_meta_misses": dm_m,
        "demand_meta_hit_ratio": round(dm_h / (dm_h + dm_m), 4) if (dm_h + dm_m) > 0 else 0.0,
        "prefetch_data_hits": pd_h,
        "prefetch_data_misses": pd_m,
        "total_data_misses": dd_m + pd_m,
        "mru_ghost_hits": d("mru_ghost_hits"),
        "mfu_ghost_hits": d("mfu_ghost_hits"),
        "memory_throttle_count": d("memory_throttle_count"),
        "memory_direct_count": d("memory_direct_count"),
        "arc_size_mb_end": round(after.get("size", 0) / MIB, 2),
        "arc_c_max_mb_end": round(after.get("c_max", 0) / MIB, 2),
        "arc_compression_ratio": round(uncomp / comp, 3) if comp > 0 else 1.0,
    }


def drop_linux_pagecache() -> None:
    try:
        subprocess.run(["sync"], check=False, timeout=15)
        Path("/proc/sys/vm/drop_caches").write_text("3\n", encoding="utf-8")
    except OSError:
        pass


def aggregate_repeats(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Group raw repeat rows by configuration and compute median/min/max/IQR."""
    groups: Dict[Tuple[Any, ...], List[Dict[str, Any]]] = {}
    for r in rows:
        key = (r["sweep"], r["vdev_mode"], r["working_set_mb"], r["arc_max_mb"], r["primarycache"], r["prefetch"])
        groups.setdefault(key, []).append(r)

    summary: List[Dict[str, Any]] = []
    for key, grp in groups.items():
        sweep, vdev_mode, ws_mb, arc_mb, pc, pf = key
        hits = [x["hit_ratio"] for x in grp]
        dd_hits = [x["demand_data_hit_ratio"] for x in grp]
        dm_hits = [x["demand_meta_hit_ratio"] for x in grp]
        p50s = [x["p50_us"] for x in grp]
        p95s = [x["p95_us"] for x in grp]
        p99s = [x["p99_us"] for x in grp]
        mbs = [x["throughput_mb_s"] for x in grp]
        summary.append({
            "sweep": sweep,
            "vdev_mode": vdev_mode,
            "working_set_mb": ws_mb,
            "arc_max_mb": arc_mb,
            "primarycache": pc,
            "prefetch": pf,
            "repeats": len(grp),
            "hit_ratio_median": round(statistics.median(hits), 4),
            "demand_data_hit_median": round(statistics.median(dd_hits), 4),
            "demand_meta_hit_median": round(statistics.median(dm_hits), 4),
            "p50_us_median": round(statistics.median(p50s), 1),
            "p95_us_median": round(statistics.median(p95s), 1),
            "p95_us_iqr": round(percentile(p95s, 75) - percentile(p95s, 25), 1),
            "p99_us_median": round(statistics.median(p99s), 1),
            "throughput_mb_s_median": round(statistics.median(mbs), 2),
            "throughput_mb_s_min": round(min(mbs), 2),
            "throughput_mb_s_max": round(max(mbs), 2),
            "memory_throttle_total": sum(x.get("memory_throttle_count", 0) for x in grp),
        })
    return summary


def detect_arc_knee_mb(bench_rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Find smallest ARC size on largest tested WS achieving >=95% of peak hit ratio & <=1.15x min p95 (using medians across repeats)."""
    arc_rows = [r for r in bench_rows if r.get("sweep") == "arc_size"]
    if not arc_rows:
        return None
    max_ws = max(r["working_set_mb"] for r in arc_rows)
    # Aggregate by arc_max_mb using median across repeats
    by_arc: Dict[int, List[Dict[str, Any]]] = {}
    for r in arc_rows:
        if r["working_set_mb"] == max_ws:
            by_arc.setdefault(int(r["arc_max_mb"]), []).append(r)
    if not by_arc:
        return None

    agg = []
    for arc_mb, grp in sorted(by_arc.items()):
        agg.append({
            "arc_max_mb": arc_mb,
            "hit_ratio": statistics.median(x.get("hit_ratio", 0.0) for x in grp),
            "p95_us": statistics.median(x.get("p95_us", 1e9) for x in grp),
            "throttles": sum(x.get("memory_throttle_count", 0) for x in grp),
        })

    unthrottled = [r for r in agg if r["throttles"] == 0]
    candidates = unthrottled or agg
    best_hit = max(r["hit_ratio"] for r in candidates)
    best_p95 = min(r["p95_us"] for r in candidates)

    knee = candidates[-1]
    for r in candidates:
        if r["hit_ratio"] >= best_hit * 0.95 and r["p95_us"] <= best_p95 * 1.15:
            knee = r
            break

    return {
        "tested_max_ws_mb": max_ws,
        "knee_arc_mb": knee["arc_max_mb"],
        "knee_hit_ratio": round(knee["hit_ratio"], 4),
        "knee_p95_us": round(knee["p95_us"], 1),
        "peak_hit_ratio": round(best_hit, 4),
        "best_p95_us": round(best_p95, 1),
    }


def _recordsize_bytes(value: Any) -> int:
    s = str(value or "128K").strip().upper().replace("IB", "").replace("B", "")
    mult = {"K": 1024, "M": 1024 * 1024, "G": 1024 * 1024 * 1024}.get(s[-1:], 1)
    try:
        return int(float(s[:-1] if mult != 1 else s) * mult)
    except ValueError:
        return 128 * 1024


def schema3_dedup_decision(
    workload: Dict[str, Any],
    props_cand: Dict[str, Any],
    dedup_rules: Dict[str, Any],
    host_ram_bytes: int,
    zfs_ver: Dict[str, Any],
) -> Dict[str, Any]:
    """Apply dedup rules schema 3.0 (the zfs-dedup-advisor procedure) to the tuner workload estimate.

    The tuner has no block scan, so the inputs are estimated from the workload profile:
      R = dedup_ratio_estimate; compressed = total_bytes / estimated_compression_ratio;
      saved = compressed * (1 - 1/R); unique_nonzero_blocks = ceil((compressed / R) / recordsize).
    The recordsize is the workspace class recordsize (default 128K). A workload without a dedup
    ratio estimate counts as unmeasured, which the rules decide as off.
    """
    try:
        from dedup_advisor import dedup_rules_decision  # type: ignore
    except ImportError:  # imported as a package
        from backends.dedup_advisor import dedup_rules_decision  # type: ignore
    ws = props_cand.get("workspace") if isinstance(props_cand.get("workspace"), dict) else {}
    recordsize = _recordsize_bytes(workload.get("recordsize") or ws.get("recordsize") or "128K")
    total = float(workload.get("total_bytes", 0) or 0)
    comp_ratio = max(1.0, float(workload.get("estimated_compression_ratio", 1.35) or 1.0))
    measured = "dedup_ratio_estimate" in workload and workload.get("dedup_ratio_estimate") is not None and total > 0
    ratio = max(1.0, float(workload.get("dedup_ratio_estimate") or 1.0))
    compressed = total / comp_ratio
    saved = max(0.0, compressed * (1.0 - 1.0 / ratio))
    count = float(math.ceil((compressed / ratio) / recordsize)) if compressed > 0 else 0.0
    d = dedup_rules_decision(
        measured=measured, ratio=ratio, saved=saved, count=count, recordsize=recordsize,
        host_ram=float(host_ram_bytes), openzfs_version=str(zfs_ver.get("active") or "0.0.0"),
        fast_dedup=bool(zfs_ver.get("supports_fast_dedup")),
        incomplete_reason="not_measured",
    )
    return {
        "enabled": d["dedup"] == "blake3",
        "rules_schema": str((dedup_rules.get("schema3") or {}).get("schema_version", "3.0")),
        "measured": measured,
        "recordsize_bytes": recordsize,
        "threshold": d["threshold"],
        "estimated_compressed_bytes": round(compressed),
        "estimated_saved_bytes": round(saved),
        "estimated_unique_nonzero_blocks": int(count),
        "est_net_saved_bytes": round(d["net"]),
        "est_net_saved_gb": round(d["net"] / GIB, 4),
        "estimated_ddt_core_bytes": round(d["core"]),
        "reasons": list(d["reasons"]),
    }


def pareto_score(candidate: Dict[str, Any]) -> Tuple[float, float]:
    """Score of a measured property candidate: (space saved %, worst of read / mixed throughput delta %)."""
    return (
        candidate["space_saved_pct"],
        min(candidate["read"]["median_delta_pct"], candidate["mixed_rw"]["median_delta_pct"]),
    )


def pareto_front(candidates: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Non-dominated candidates on (space saved, worst throughput delta), both maximised.

    A candidate is dominated only by another candidate whose two scores are both >= and whose
    score pair differs, so candidates with identical scores all stay on the front.
    """
    out = []
    for r in candidates:
        sr = pareto_score(r)
        dominated = any(
            o is not r and pareto_score(o)[0] >= sr[0] and pareto_score(o)[1] >= sr[1] and pareto_score(o) != sr
            for o in candidates
        )
        if not dominated:
            out.append(r)
    return out


def build_plan(
    probe: Dict[str, Any],
    bench: Optional[Dict[str, Any]] = None,
    workload_json: Optional[Path] = None,
    shared_dir: Optional[Path] = None,
    host_role: Optional[str] = None,
    other_workloads_gb: Optional[float] = None,
    headroom_factor: float = 2.5,
    target_dataset: str = "tank/keelstate",
) -> Dict[str, Any]:
    mem_total = probe["memory"]["total_bytes"]
    if mem_total <= 0:
        raise ValueError("Probe reported 0 bytes of total RAM; cannot size ARC safely.")
    mem_gib = mem_total / GIB
    zfs_ver = probe["zfs_version"]
    is_proxmox = probe.get("is_proxmox", False)
    has_l2arc = probe.get("has_l2arc", False)
    has_slog = probe.get("has_slog", False)

    role = host_role or ("proxmox" if is_proxmox else "mixed")
    workload = load_workload_profile(workload_json=workload_json, shared_dir=shared_dir)
    props_cand = load_props_candidates(shared_dir, has_slog=has_slog)
    dedup_rules = load_dedup_rules(shared_dir)

    # 1) Host memory budget: account for OS reserve + memory actually used by non-ZFS workloads
    observed_other_bytes = probe["memory"].get("non_arc_used_bytes", 0)
    other_bytes = int(other_workloads_gb * GIB) if other_workloads_gb is not None else observed_other_bytes

    if role == "dedicated":
        os_reserve = min(mem_total // 2, max(int(0.75 * GIB) if mem_total >= 4 * GIB else 64 * MIB, int(mem_total * 0.15)))
        role_cap = int(mem_total * 0.75)
        sys_free = max(256 * MIB, int(mem_total * 0.04))
    elif role == "proxmox":
        os_reserve = min(mem_total // 2, max(1 * GIB if mem_total >= 4 * GIB else 64 * MIB, int(mem_total * 0.15)))
        # On Proxmox, leave headroom for VMs/LXCs (cap at 35% RAM or 32 GiB unless explicitly overridden)
        role_cap = min(int(mem_total * 0.35), 32 * GIB)
        sys_free = max(512 * MIB, int(mem_total * 0.06))
    else:
        # Mixed host (bots, Python, SQLite + ZFS)
        os_reserve = min(mem_total // 2, max(1 * GIB if mem_total >= 4 * GIB else 64 * MIB, int(mem_total * 0.20)))
        role_cap = int(mem_total * 0.55)
        sys_free = max(256 * MIB, int(mem_total * 0.05))

    raw_avail_for_arc = mem_total - os_reserve - max(0, other_bytes)
    small_ram_floor = max(32 * MIB, min(128 * MIB, mem_total // 4))
    avail_for_arc = max(small_ram_floor, raw_avail_for_arc)
    host_arc_budget = max(small_ram_floor, min(role_cap, avail_for_arc, int(mem_total * 0.75)))

    # 2) Workload-justified ARC sizing from measured knee (+ corpus scaling + headroom) OR analytical WS model
    hot_ws_mb = float(workload.get("hot_working_set_mb", 512.0))
    comp_ratio = max(1.0, float(workload.get("estimated_compression_ratio", 1.35)))
    metadata_reserve_bytes = max(128 * MIB, int(hot_ws_mb * MIB * 0.15))

    knee_info = None
    best_pc = "all"
    best_pf = "all"
    if bench and isinstance(bench.get("rows"), list):
        knee_info = detect_arc_knee_mb(bench["rows"])
        policy_rows = [r for r in bench["rows"] if r.get("sweep") == "cache_policy"]
        if policy_rows:
            eligible = [r for r in policy_rows if r.get("primarycache") == "all" or r.get("demand_data_hit_ratio", r.get("hit_ratio", 0.0)) >= 0.20]
            pool_rows = eligible or policy_rows
            best_row = min(
                pool_rows,
                key=lambda r: (
                    -round(r.get("hit_ratio", 0.0), 2),
                    r.get("p50_us", r.get("p95_us", 1e9)),
                    r.get("p95_us", 1e9),
                ),
            )
            best_pc = best_row.get("primarycache", "all")
            best_pf = best_row.get("prefetch", "all")

    if knee_info:
        # Scale measured knee if actual corpus hot working set is larger than tested scratch WS
        scale = max(1.0, hot_ws_mb / max(1.0, float(knee_info["tested_max_ws_mb"])))
        effective_knee_bytes = int(knee_info["knee_arc_mb"] * MIB * scale)
        justified_raw = int(effective_knee_bytes * headroom_factor) + metadata_reserve_bytes
        sizing_basis = "measured_knee_plus_headroom"
    else:
        effective_knee_bytes = int((hot_ws_mb * MIB) / comp_ratio)
        justified_raw = int(effective_knee_bytes * headroom_factor) + metadata_reserve_bytes
        sizing_basis = "analytical_working_set_model"

    # zfs_arc_max is a CEILING (not a target): set from host memory budget so ARC can absorb
    # working-set growth when RAM is free, without ever capping below stock c_min (RAM/32).
    # zfs_arc_min is the FLOOR: set from the measured knee (or RAM/32, whichever is larger, up to arc_max/2).
    stock_c_min = max(32 * MIB, mem_total // 32)
    arc_max = host_arc_budget
    binding_constraint = "host_memory_budget" if avail_for_arc <= role_cap else "role_cap"

    # Align to 64 MiB boundaries on normal hosts, 32 MiB on tiny-RAM hosts, never exceeding 75% RAM
    align_step = 64 * MIB if host_arc_budget >= 128 * MIB else 32 * MIB
    arc_max = max(32 * MIB, min(int(mem_total * 0.75), (arc_max // align_step) * align_step or align_step))
    # Anti-starvation cap on zfs_arc_min: floor tracks the measured knee, but NEVER exceeds
    # 25% of total RAM, 1/3 of non-app available RAM, or arc_max / 2, so ARC floor cannot starve the host.
    safe_min_ceiling = max(16 * MIB, min(arc_max // 2, avail_for_arc // 3, mem_total // 4))
    recommended_knee_floor = max(min(stock_c_min, safe_min_ceiling), effective_knee_bytes)
    raw_min = min(safe_min_ceiling, max(16 * MIB, recommended_knee_floor))
    min_step = 32 * MIB if safe_min_ceiling >= 32 * MIB else 16 * MIB
    arc_min = max(min_step, min(safe_min_ceiling, (raw_min // min_step) * min_step or min_step))
    sys_free_cap = max(16 * MIB, mem_total // 8)
    sys_free = min(sys_free_cap, max(min(64 * MIB, sys_free_cap), (sys_free // (32 * MIB)) * (32 * MIB)))

    # 3) Dedup decision. Schema 3.0 rules (the vendored dedup_rules.json, same procedure as
    # zfs-dedup-advisor) unless an older rules file was supplied explicitly via --shared-dir.
    corpus_gb = float(workload.get("total_bytes", 0)) / GIB
    dedup_ratio = float(workload.get("dedup_ratio_estimate", 1.0))
    if "schema3" in dedup_rules or (not shared_dir and dedup_rules.get("source") == "bundled-default"):
        dedup_eval = schema3_dedup_decision(workload, props_cand, dedup_rules, mem_total, zfs_ver)
        dedup_eligible = dedup_eval["enabled"]
    else:
        est_net_saved_gb = corpus_gb * (1.0 - (1.0 / max(1.0, dedup_ratio)))
        est_blocks_128k = max(1, int(float(workload.get("total_bytes", 0)) / (128 * 1024)))
        est_ddt_ram_bytes = est_blocks_128k * 216
        max_ddt_ram_bytes = int(arc_max * float(dedup_rules.get("max_ddt_ram_fraction_of_arc_max", 0.25)))
        dedup_eligible = (
            (not dedup_rules.get("require_fast_dedup", True) or zfs_ver["supports_fast_dedup"])
            and mem_gib >= float(dedup_rules.get("min_ram_gib", 16.0))
            and dedup_ratio >= float(dedup_rules.get("min_dedup_ratio", 2.0))
            and est_net_saved_gb >= float(dedup_rules.get("min_net_saved_gb", 20.0))
            and est_ddt_ram_bytes <= max_ddt_ram_bytes
        )
        dedup_eval = {
            "enabled": dedup_eligible,
            "rules_schema": dedup_rules.get("dedup_rules_schema_version", "legacy"),
            "est_net_saved_gb": round(est_net_saved_gb, 2),
            "reasons": [] if dedup_eligible else ["legacy_thresholds_not_met"],
        }

    meta_balance = 1000 if workload.get("small_file_share_pct", 50.0) >= 50.0 else 500
    if dedup_eligible:
        meta_balance = max(meta_balance, int(dedup_rules.get("ddt_arc_meta_balance_boost", 1500)))
    dnode_pct = 15 if workload.get("small_file_share_pct", 50.0) >= 50.0 else 10

    global_params: Dict[str, int] = {
        "zfs_arc_max": arc_max,
        "zfs_arc_min": arc_min,
        "zfs_arc_meta_balance": meta_balance,
        "zfs_arc_dnode_limit_percent": dnode_pct,
        "zfs_arc_sys_free": sys_free,
        "zfs_compressed_arc_enabled": 1,
        "zfs_prefetch_disable": 0,
    }
    if (zfs_ver["major"], zfs_ver["minor"]) >= (2, 3):
        global_params["zfs_arc_shrinker_limit"] = 0
        global_params["zfs_arc_shrinker_seeks"] = 2
        global_params["zfs_arc_evict_threads"] = 0
    if zfs_ver["supports_evict_batches_limit"]:
        global_params["zfs_arc_evict_batches_limit"] = 5

    l2arc_advice = "No L2ARC cache vdev detected; do not add L2ARC on hosts with <=16 GiB RAM or when working set fits in ARC."
    if has_l2arc:
        l2arc_advice = "L2ARC cache vdev detected; tuning l2arc_noprefetch=1 and l2arc_mfuonly=1 to prevent scan churn."
        global_params["l2arc_noprefetch"] = 1
        global_params["l2arc_mfuonly"] = 1
        global_params["l2arc_write_max"] = 32 * MIB

    dedup_prop_val = str(dedup_rules.get("dedup_property", "blake3")) if dedup_eligible else "off"
    dataset_profiles: Dict[str, Dict[str, str]] = {}
    for cls in ("workspace", "sqlite", "archive"):
        base = dict(props_cand[cls])
        base["primarycache"] = "metadata" if cls == "archive" else best_pc
        base["secondarycache"] = "metadata" if cls == "archive" else "all"
        if zfs_ver["supports_prefetch_prop"]:
            base["prefetch"] = "metadata" if cls == "sqlite" else best_pf
        if zfs_ver["supports_direct_prop"]:
            base["direct"] = "standard"
        base["dedup"] = dedup_prop_val if cls == "workspace" else "off"
        dataset_profiles[cls] = base

    modprobe_lines = [
        "# Generated by Keelstate ZFS ARC Auto-Tuner v2 (ks_zfs_tuner.py)",
        f"# Host: {probe['hostname']} | RAM: {mem_gib:.2f} GiB | Role: {role} | ZFS: {zfs_ver['active']}",
        f"# Sizing basis: {sizing_basis} (binding: {binding_constraint})",
    ]
    for k, v in global_params.items():
        modprobe_lines.append(f"options zfs {k}={v}")
    modprobe_text = "\n".join(modprobe_lines) + "\n"

    runtime_cmds = [f"echo {v} > /sys/module/zfs/parameters/{k}" for k, v in global_params.items() if k in RUNTIME_RW_PARAMS]
    load_only_notes = [
        f"{k}={v} (load-time RO; takes effect via /etc/modprobe.d/zfs.conf after module reload/reboot)"
        for k, v in global_params.items()
        if k in LOAD_TIME_ONLY_PARAMS
    ]
    zfs_set_cmds = {
        cls: "zfs set " + " ".join(f"{k}={v}" for k, v in props.items()) + f" {target_dataset}"
        for cls, props in dataset_profiles.items()
    }

    warnings: List[str] = []
    if (zfs_ver["major"], zfs_ver["minor"]) >= (2, 3) and not probe["modprobe_zfs_conf"]["params"].get("zfs_arc_max"):
        warnings.append(
            f"OpenZFS {zfs_ver['active']} defaults zfs_arc_max to {zfs_ver['default_arc_max_policy']} "
            f"(~{max(0.0, mem_gib - 1.0):.1f} GiB on this host); explicit cap of {fmt_bytes(arc_max)} recommended."
        )
    if mem_gib <= 4.5:
        warnings.append(
            f"Small-RAM host ({mem_gib:.2f} GiB): ARC tightly bounded to {fmt_bytes(arc_max)} to prevent host OOM/reclaim stalls."
        )
    if not zfs_ver["supports_prefetch_prop"]:
        warnings.append(f"OpenZFS {zfs_ver['active']}: per-dataset 'prefetch' property omitted (requires >= 2.2.6 / 2.3+ / 2.4.5).")

    return {
        "planned_at_utc": datetime.now(timezone.utc).isoformat(),
        "dry_run": True,
        "hostname": probe["hostname"],
        "host_role": role,
        "host_ram_bytes": mem_total,
        "host_ram_gib": round(mem_gib, 2),
        "zfs_version": zfs_ver,
        "inputs": {
            "workload_source": workload["source"],
            "props_source": props_cand["source"],
            "dedup_rules_source": dedup_rules["source"],
            "benchmark_used": bench is not None,
        },
        "sizing_rationale": {
            "basis": sizing_basis,
            "binding_constraint": binding_constraint,
            "headroom_factor": headroom_factor,
            "hot_working_set_mb": hot_ws_mb,
            "estimated_compression_ratio": comp_ratio,
            "effective_knee_bytes": effective_knee_bytes,
            "effective_knee_human": fmt_bytes(effective_knee_bytes),
            "justified_raw_bytes": justified_raw,
            "justified_raw_human": fmt_bytes(justified_raw),
            "os_reserve_bytes": os_reserve,
            "other_workloads_bytes": other_bytes,
            "host_arc_budget_bytes": host_arc_budget,
            "host_arc_budget_human": fmt_bytes(host_arc_budget),
        },
        "benchmark_knee": knee_info,
        "dedup_decision": {
            "enabled": dedup_eligible,
            "property": dedup_prop_val,
            "dedup_ratio_estimate": dedup_ratio,
            **{k: v for k, v in dedup_eval.items() if k != "enabled"},
            "reason": ("Meets all dedup rules schema %s gates" % dedup_eval.get("rules_schema", "3.0")) if dedup_eligible
                      else "Disabled: " + ", ".join(dedup_eval.get("reasons") or ["rules not met"]),
        },
        "global_arc_params": global_params,
        "global_arc_human": {
            "zfs_arc_max": fmt_bytes(arc_max),
            "zfs_arc_min": fmt_bytes(arc_min),
            "zfs_arc_sys_free": fmt_bytes(sys_free),
        },
        "l2arc_advice": l2arc_advice,
        "dataset_profiles": dataset_profiles,
        "modprobe_zfs_conf": modprobe_text,
        "dry_run_commands": {
            "runtime_sysfs": runtime_cmds,
            "load_time_only_notes": load_only_notes,
            "zfs_set_examples": zfs_set_cmds,
        },
        "warnings": warnings,
    }


# ---------------------------------------------------------------------------
# Subcommand: apply & rollback
# ---------------------------------------------------------------------------

def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def detect_early_zfs_load() -> Dict[str, Any]:
    """Detect whether ZFS is loaded from the initramfs (root on ZFS / ZFS in initrd) and whether this is Proxmox."""
    rc, out, _ = run_cmd(["findmnt", "-no", "FSTYPE", "/"])
    root_fs = out.strip() if rc == 0 else "unknown"
    in_initrd = False
    checked = None
    try:
        rel = platform.release()
        for img in (Path(f"/boot/initrd.img-{rel}"), Path("/boot/initrd.img")):
            if img.exists():
                checked = str(img)
                rc2, out2, _ = run_cmd(["lsinitramfs", str(img)], timeout=60)
                if rc2 == 0 and "zfs.ko" in out2:
                    in_initrd = True
                break
    except Exception:
        pass
    import shutil as _sh
    pve = _sh.which("proxmox-boot-tool") is not None or Path("/etc/pve").is_dir()
    early = root_fs == "zfs" or in_initrd
    cmds: List[str] = []
    if early:
        cmds.append("update-initramfs -u -k all")
        if pve:
            cmds.append("proxmox-boot-tool refresh")
    return {
        "root_fstype": root_fs,
        "zfs_in_initramfs": in_initrd,
        "initramfs_checked": checked,
        "proxmox": pve,
        "zfs_loaded_early": early,
        "required_after_modprobe_change": cmds,
        "note": (
            "ZFS loads from the initramfs: rebuild it (and refresh proxmox-boot-tool on PVE) or the modprobe.d change is ignored at boot."
            if early else
            "ZFS is not loaded from the initramfs on this host; modprobe.d options apply when the module loads later. Rebuild anyway if root is moved to ZFS."
        ),
    }


def render_modprobe_conf(global_params: Dict[str, Any]) -> str:
    lines = [
        "# Generated by ks_zfs_tuner.py — verified OpenZFS ARC persistence",
        "# Rollback via: ks_zfs_tuner.py rollback --state <rollback.json> --execute",
    ]
    for k, v in global_params.items():
        if k not in ALLOWED_MODPROBE_PARAMS:
            raise ValueError(f"Refusing non-allowlisted modprobe parameter: {k!r}")
        iv = int(v)
        if iv < 0:
            raise ValueError(f"Refusing negative modprobe parameter value for {k!r}: {iv}")
        lines.append(f"options zfs {k}={iv}")
    return "\n".join(lines) + "\n"


def apply_plan(
    plan: Dict[str, Any],
    execute: bool = False,
    write_modprobe: bool = False,
    dataset: Optional[str] = None,
    dataset_class: str = "workspace",
    rollback_out: Optional[Path] = None,
    sysfs_dir: Path = ARC_SYSFS_DIR,
    modprobe_path: Path = MODPROBE_ZFS_CONF,
    force: bool = False,
    allowed_prefixes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    verification = plan.get("verification")
    if verification and verification.get("verdict") != "RECOMMEND_APPLY" and not force:
        return {
            "executed": False,
            "skipped": True,
            "verdict": verification.get("verdict"),
            "reason": verification.get("reason", "Plan did not pass verification; pass --force to override."),
            "planned_actions": [],
        }

    verified = plan.get("verified_changes")
    if verified is not None:
        global_params: Dict[str, Any] = dict(verified.get("global_arc_params", {}))
        multi_ds_props: Dict[str, Dict[str, str]] = {
            ds: dict(props) for ds, props in verified.get("dataset_props", {}).items() if props
        }
    else:
        global_params = dict(plan.get("global_arc_params", {}))
        multi_ds_props = {}

    if dataset:
        ds_props = plan.get("dataset_profiles", {}).get(dataset_class, {})
        if ds_props:
            multi_ds_props.setdefault(dataset, {}).update(ds_props)

    actions: List[str] = []
    prior_sysfs: Dict[str, str] = {}
    for k in global_params:
        p = sysfs_dir / k
        if k in RUNTIME_RW_PARAMS and p.exists():
            try:
                prior_sysfs[k] = p.read_text(encoding="utf-8").strip()
            except OSError:
                pass
            actions.append(f"sysfs: {k} {prior_sysfs.get(k, '?')} -> {global_params[k]}")

    prior_arcstats = read_arcstats()
    do_modprobe = bool(write_modprobe and global_params)
    prior_modprobe = {
        "modified": do_modprobe,
        "existed": modprobe_path.exists(),
        "path": str(modprobe_path),
        "content": modprobe_path.read_text(encoding="utf-8", errors="replace") if (do_modprobe and modprobe_path.exists()) else None,
    }
    if do_modprobe:
        actions.append(f"modprobe: atomic write {modprobe_path}")

    for ds_name, ds_props in multi_ds_props.items():
        _check_dataset_scope(ds_name, allowed_prefixes)
        for prop, target_val in ds_props.items():
            _validate_dataset_prop(prop, target_val)

    prior_datasets_props: Dict[str, Dict[str, Dict[str, str]]] = {}
    for ds_name, ds_props in multi_ds_props.items():
        prior_datasets_props[ds_name] = {}
        for prop, target_val in ds_props.items():
            rc, out, _ = run_cmd(["zfs", "get", "-H", "-o", "value,source", prop, ds_name])
            if rc == 0 and "\t" in out:
                val, src_kind = out.strip().split("\t", 1)
                prior_datasets_props[ds_name][prop] = {"value": val, "source": src_kind}
            actions.append(
                f"zfs set {prop}={target_val} {ds_name} (was {prior_datasets_props[ds_name].get(prop, {}).get('value', '?')})"
            )

    if not execute:
        return {
            "executed": False,
            "mode": "dry-run",
            "planned_actions": actions,
            "note": "Re-run with --execute to apply changes.",
        }

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if rollback_out:
        rb_path = rollback_out
    else:
        _fd, _rb_name = tempfile.mkstemp(prefix=f"ks-zfs-rollback-{ts}-", suffix=".json", dir="/tmp")
        os.close(_fd)
        rb_path = Path(_rb_name)
    rollback_state = {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "hostname": platform.node(),
        "sysfs_dir": str(sysfs_dir),
        "prior_sysfs": prior_sysfs,
        "prior_effective_arc": {"c_max": prior_arcstats.get("c_max"), "c_min": prior_arcstats.get("c_min")},
        "prior_modprobe": prior_modprobe,
        "dataset": dataset,
        "prior_dataset_props": prior_datasets_props.get(dataset, {}) if dataset else {},
        "prior_datasets_props": prior_datasets_props,
    }
    _atomic_write_text(rb_path, json.dumps(rollback_state, indent=2) + "\n")

    applied_sysfs: Dict[str, str] = {}
    ordered_keys = list(global_params.keys())
    if "zfs_arc_min" in ordered_keys and "zfs_arc_max" in ordered_keys:
        ordered_keys.remove("zfs_arc_min")
        ordered_keys.remove("zfs_arc_max")
        cur_max = int(prior_sysfs.get("zfs_arc_max", "0") or 0)
        new_max = int(global_params["zfs_arc_max"])
        ordered_keys = (["zfs_arc_min", "zfs_arc_max"] if (cur_max > 0 and new_max < cur_max) else ["zfs_arc_max", "zfs_arc_min"]) + ordered_keys

    for k in ordered_keys:
        if k not in RUNTIME_RW_PARAMS:
            continue
        p = sysfs_dir / k
        if p.exists():
            p.write_text(f"{global_params[k]}\n", encoding="utf-8")
            applied_sysfs[k] = p.read_text(encoding="utf-8").strip()

    if do_modprobe:
        conf_text = render_modprobe_conf(global_params)
        _atomic_write_text(modprobe_path, conf_text)

    applied_datasets: Dict[str, Dict[str, str]] = {}
    for ds_name, ds_props in multi_ds_props.items():
        applied_datasets[ds_name] = {}
        for prop, val in ds_props.items():
            run_cmd(["zfs", "set", f"{prop}={val}", ds_name], check=True)
            rc, out, _ = run_cmd(["zfs", "get", "-H", "-o", "value", prop, ds_name])
            applied_datasets[ds_name][prop] = out.strip() if rc == 0 else val

    post_arcstats = read_arcstats()
    return {
        "executed": True,
        "rollback_state_file": str(rb_path),
        "applied_sysfs": applied_sysfs,
        "effective_arc_after": {
            "c_max": post_arcstats.get("c_max"),
            "c_min": post_arcstats.get("c_min"),
            "size": post_arcstats.get("size"),
        },
        "wrote_modprobe": do_modprobe,
        "modprobe_path": str(modprobe_path) if do_modprobe else None,
        "initramfs_note": "Run 'sudo update-initramfs -u' on Debian/Ubuntu/Proxmox if ZFS is on root." if do_modprobe else None,
        "persistence": detect_early_zfs_load() if do_modprobe else None,
        "applied_dataset": dataset,
        "applied_dataset_props": applied_datasets.get(dataset, {}) if dataset else {},
        "applied_datasets": applied_datasets,
    }


def rollback_from_state(
    state: Dict[str, Any],
    execute: bool = False,
    allowed_prefixes: Optional[List[str]] = None,
    sysfs_dir_override: Optional[Path] = None,
    allowed_modprobe_dir: Path = Path("/etc/modprobe.d"),
) -> Dict[str, Any]:
    sysfs_dir = sysfs_dir_override if sysfs_dir_override is not None else Path(state.get("sysfs_dir", str(ARC_SYSFS_DIR)))
    if sysfs_dir_override is None and sysfs_dir.resolve() != ARC_SYSFS_DIR.resolve():
        raise ValueError(f"Refusing rollback sysfs_dir outside {ARC_SYSFS_DIR}: {sysfs_dir}")
    prior_sysfs: Dict[str, str] = state.get("prior_sysfs", {})
    prior_eff: Dict[str, Any] = state.get("prior_effective_arc", {})
    prior_modprobe: Dict[str, Any] = state.get("prior_modprobe", {})
    dataset: Optional[str] = state.get("dataset")
    prior_ds: Dict[str, Any] = state.get("prior_dataset_props", {})
    prior_datasets: Dict[str, Dict[str, Any]] = dict(state.get("prior_datasets_props") or {})
    if dataset and prior_ds and dataset not in prior_datasets:
        prior_datasets[dataset] = prior_ds

    def resolved_sysfs_val(k: str, v: str) -> str:
        if v == "0":
            if k == "zfs_arc_max" and prior_eff.get("c_max"):
                return str(prior_eff["c_max"])
            if k == "zfs_arc_min" and prior_eff.get("c_min"):
                return str(prior_eff["c_min"])
        return v

    actions: List[str] = [f"restore sysfs {k}={resolved_sysfs_val(k, v)}" for k, v in prior_sysfs.items()]
    if prior_modprobe and prior_modprobe.get("modified"):
        actions.append(f"restore modprobe {prior_modprobe.get('path')} (existed={prior_modprobe.get('existed')})")
    for ds_name, ds_map in prior_datasets.items():
        for k, meta in ds_map.items():
            if isinstance(meta, dict) and meta.get("source") != "local":
                actions.append(f"restore zfs inherit {k} {ds_name}")
            else:
                val = meta["value"] if isinstance(meta, dict) else str(meta)
                actions.append(f"restore zfs set {k}={val} {ds_name}")

    if not execute:
        return {"executed": False, "mode": "dry-run", "planned_actions": actions, "note": "Re-run with --execute to perform rollback."}

    restored_sysfs: Dict[str, str] = {}
    keys = list(prior_sysfs.keys())
    if "zfs_arc_max" in keys and "zfs_arc_min" in keys:
        keys.remove("zfs_arc_max")
        keys.remove("zfs_arc_min")
        cur_eff = read_arcstats()
        cur_min = cur_eff.get("c_min", 0)
        target_max = int(resolved_sysfs_val("zfs_arc_max", prior_sysfs["zfs_arc_max"]) or 0)
        keys = (["zfs_arc_min", "zfs_arc_max"] if (cur_min > 0 and target_max > 0 and target_max < cur_min) else ["zfs_arc_max", "zfs_arc_min"]) + keys
    for k in keys:
        if k not in RUNTIME_RW_PARAMS:
            continue
        p = sysfs_dir / k
        if p.exists():
            p.write_text(f"{resolved_sysfs_val(k, prior_sysfs[k])}\n", encoding="utf-8")
            restored_sysfs[k] = p.read_text(encoding="utf-8").strip()

    restored_modprobe: Optional[str] = None
    if prior_modprobe and prior_modprobe.get("modified") and prior_modprobe.get("path"):
        mp = Path(prior_modprobe["path"])
        allowed_mp_root = allowed_modprobe_dir.resolve()
        mp_resolved = mp.resolve()
        if mp_resolved.parent != allowed_mp_root or not mp_resolved.name.endswith(".conf"):
            raise ValueError(f"Refusing rollback modprobe path outside {allowed_mp_root}: {mp}")
        if prior_modprobe.get("existed") and prior_modprobe.get("content") is not None:
            _atomic_write_text(mp, prior_modprobe["content"])
            restored_modprobe = f"restored:{mp}"
        elif not prior_modprobe.get("existed") and mp.exists():
            mp.unlink()
            restored_modprobe = f"removed:{mp}"

    restored_datasets: Dict[str, Dict[str, str]] = {}
    for ds_name, ds_map in prior_datasets.items():
        _check_dataset_scope(ds_name, allowed_prefixes)
        restored_datasets[ds_name] = {}
        for k, meta in ds_map.items():
            val_check = meta["value"] if isinstance(meta, dict) else str(meta)
            _validate_dataset_prop(k, val_check)
            if isinstance(meta, dict) and meta.get("source") == "received":
                run_cmd(["zfs", "inherit", "-S", k, ds_name], check=True)
            elif isinstance(meta, dict) and meta.get("source") != "local":
                run_cmd(["zfs", "inherit", k, ds_name], check=True)
            else:
                val = meta["value"] if isinstance(meta, dict) else str(meta)
                run_cmd(["zfs", "set", f"{k}={val}", ds_name], check=True)
            rc, out, _ = run_cmd(["zfs", "get", "-H", "-o", "value", k, ds_name])
            restored_datasets[ds_name][k] = out.strip() if rc == 0 else str(meta)

    return {
        "executed": True,
        "restored_sysfs": restored_sysfs,
        "restored_modprobe": restored_modprobe,
        "restored_dataset": dataset,
        "restored_dataset_props": restored_datasets.get(dataset, {}) if dataset else {},
        "restored_datasets": restored_datasets,
    }




# ---------------------------------------------------------------------------
# Subcommand: verify (Compare Tuned vs Current/Stock; recommend NO_CHANGE within noise)
# ---------------------------------------------------------------------------

_T95 = {2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776, 6: 2.571, 7: 2.447, 8: 2.365, 9: 2.306, 10: 2.262,
        11: 2.228, 12: 2.201, 13: 2.179, 14: 2.160, 15: 2.145, 16: 2.131, 17: 2.120, 18: 2.110, 19: 2.101, 20: 2.093}


def paired_mean_ci95(deltas: List[float]) -> Optional[List[float]]:
    """Two-sided 95% Student-t CI of the mean paired gain. None if < 2 samples."""
    n = len(deltas)
    if n < 2:
        return None
    m = statistics.mean(deltas)
    sd = statistics.stdev(deltas)
    tcrit = _T95.get(n, 1.96)
    half = tcrit * sd / math.sqrt(n)
    return [round(m - half, 2), round(m + half, 2)]


def verify_ab_results(
    ab_data: Dict[str, Any],
    baseline_arm: str = "stock",
    candidate_arm: str = "both",
    min_throughput_gain_pct: float = 3.0,
    min_p95_gain_pct: float = 5.0,
    min_space_gain_pct: float = 5.0,
    max_cold_regression_pct: float = 15.0,
) -> Dict[str, Any]:
    """Compare candidate vs baseline across paired runs using strict positive=better paired ratios.

    Objectives: throughput (+% = faster), p95 latency (+% = lower latency), and physical space (+% = less disk used).
    Emits NO_CHANGE when gains are within noise, and REGRESSION_DO_NOT_APPLY if throughput or p95 regresses.
    """
    rows = ab_data.get("rows", [])
    by_pair: Dict[Any, Dict[str, Dict[str, Any]]] = {}
    for r in rows:
        arm = r.get("arm")
        if arm in (baseline_arm, candidate_arm):
            by_pair.setdefault(r.get("pair"), {})[arm] = r

    paired = [(p, d[baseline_arm], d[candidate_arm]) for p, d in sorted(by_pair.items()) if baseline_arm in d and candidate_arm in d]
    if not paired:
        raise ValueError(f"No matched pairs found for baseline={baseline_arm!r} vs candidate={candidate_arm!r}")

    # Strict positive=better paired ratios:
    # throughput: (cand - base) / base * 100
    # p95 latency: (base - cand) / base * 100 (positive => lower latency)
    # space saved: (base_used - cand_used) / base_used * 100 (positive => less disk used)
    tp_deltas_pct = [((c["throughput_mb_s"] - b["throughput_mb_s"]) / max(1e-6, b["throughput_mb_s"])) * 100.0 for _, b, c in paired]
    p95_deltas_pct = [((b["p95_us"] - c["p95_us"]) / max(1e-6, b["p95_us"])) * 100.0 for _, b, c in paired]
    space_deltas_pct = [
        ((b["dataset_used_mb"] - c["dataset_used_mb"]) / max(1e-6, b["dataset_used_mb"])) * 100.0
        for _, b, c in paired
        if b.get("dataset_used_mb") and c.get("dataset_used_mb")
    ]
    cold_deltas_pct = [
        ((c["cold_throughput_mb_s"] - b["cold_throughput_mb_s"]) / max(1e-6, b["cold_throughput_mb_s"])) * 100.0
        for _, b, c in paired
        if (b.get("cold_throughput_mb_s") is not None and c.get("cold_throughput_mb_s") is not None and b["cold_throughput_mb_s"] > 0)
    ]

    med_tp_pct = round(statistics.median(tp_deltas_pct), 2)
    med_p95_pct = round(statistics.median(p95_deltas_pct), 2)
    med_space_pct = round(statistics.median(space_deltas_pct), 2) if space_deltas_pct else 0.0
    med_cold_pct = round(statistics.median(cold_deltas_pct), 2) if cold_deltas_pct else None

    tp_wins = sum(1 for x in tp_deltas_pct if x > 0)
    p95_wins = sum(1 for x in p95_deltas_pct if x > 0)
    space_wins = sum(1 for x in space_deltas_pct if x > 0)
    cold_wins = sum(1 for x in cold_deltas_pct if x > 0)
    n_pairs = len(paired)
    win_thresh = math.ceil(n_pairs * 0.75)

    cold_str = f", cold_scan {med_cold_pct:+.2f}%" if med_cold_pct is not None else ""
    ci_tp = paired_mean_ci95(tp_deltas_pct)
    ci_p95 = paired_mean_ci95(p95_deltas_pct)
    ci_space = paired_mean_ci95(space_deltas_pct)

    # Any median hot throughput, hot p95, or cold-dataset cost regression worse than threshold blocks apply
    if (
        med_tp_pct <= -min_throughput_gain_pct
        or med_p95_pct <= -min_p95_gain_pct
        or (med_cold_pct is not None and med_cold_pct <= -max_cold_regression_pct)
    ):
        verdict = "REGRESSION_DO_NOT_APPLY"
        reason = (
            f"Candidate regressed vs {baseline_arm} (positive=better: "
            f"throughput {med_tp_pct:+.2f}%, p95 latency reduction {med_p95_pct:+.2f}%, space {med_space_pct:+.2f}%{cold_str})."
        )
    elif n_pairs >= 2 and (
        (med_tp_pct >= min_throughput_gain_pct and tp_wins >= win_thresh and ci_tp is not None and ci_tp[0] > 0)
        or (med_p95_pct >= min_p95_gain_pct and p95_wins >= win_thresh and ci_p95 is not None and ci_p95[0] > 0)
        or (med_space_pct >= min_space_gain_pct and space_wins >= win_thresh and ci_space is not None and ci_space[0] > 0)
    ):
        verdict = "RECOMMEND_APPLY"
        reason = (
            f"Consistent above-noise gain over {n_pairs} pairs (positive=better): "
            f"throughput {med_tp_pct:+.2f}% ({tp_wins}/{n_pairs}), "
            f"p95 latency reduction {med_p95_pct:+.2f}% ({p95_wins}/{n_pairs}), "
            f"space {med_space_pct:+.2f}% ({space_wins}/{len(space_deltas_pct) or n_pairs}){cold_str}."
        )
    else:
        verdict = "NO_CHANGE"
        reason = (
            f"Gain within noise or inconsistent across {n_pairs} pairs (positive=better: "
            f"throughput {med_tp_pct:+.2f}% [{tp_wins}/{n_pairs}], "
            f"p95 latency reduction {med_p95_pct:+.2f}% [{p95_wins}/{n_pairs}], "
            f"space {med_space_pct:+.2f}%{cold_str})."
        )

    return {
        "verdict": verdict,
        "convention": "positive_is_better",
        "metric_meaning": {
            "median_paired_throughput_gain_pct": "positive = candidate throughput higher (better)",
            "median_paired_p95_gain_pct": "positive = candidate p95 latency LOWER (better); negative = p95 latency higher (worse)",
            "median_paired_space_gain_pct": "positive = candidate uses less disk space (better)",
            "median_paired_cold_throughput_gain_pct": "positive = candidate cold sequential scan faster (better)",
        },
        "reason": reason,
        "baseline_arm": baseline_arm,
        "candidate_arm": candidate_arm,
        "pairs": n_pairs,
        "median_paired_throughput_gain_pct": med_tp_pct,
        "median_paired_p95_gain_pct": med_p95_pct,
        "median_paired_space_gain_pct": med_space_pct,
        "median_paired_cold_throughput_gain_pct": med_cold_pct,
        "ci95_mean_paired_throughput_gain_pct": ci_tp,
        "ci95_mean_paired_p95_gain_pct": ci_p95,
        "ci95_mean_paired_space_gain_pct": ci_space,
        "throughput_pair_wins": f"{tp_wins}/{n_pairs}",
        "p95_pair_wins": f"{p95_wins}/{n_pairs}",
        "space_pair_wins": f"{space_wins}/{len(space_deltas_pct)}" if space_deltas_pct else "n/a",
        "cold_throughput_pair_wins": f"{cold_wins}/{len(cold_deltas_pct)}" if cold_deltas_pct else "n/a",
    }




# ---------------------------------------------------------------------------
# Round 5: Automatic Dataset Role Classification, Candidate Generation &
#          Time-Budgeted Paired Auto-Verification (Verified-Changes-Only)
# ---------------------------------------------------------------------------

def parse_dataset_roles_arg(role_specs: Optional[List[str]]) -> Dict[str, str]:
    roles: Dict[str, str] = {}
    for spec in role_specs or []:
        if "=" not in spec:
            raise ValueError(f"Invalid --dataset-role {spec!r}; expected DATASET=hot|cold")
        ds, role = spec.split("=", 1)
        role_l = role.strip().lower()
        if role_l not in ("hot", "cold"):
            raise ValueError(f"Invalid role {role!r} for {ds!r}; expected 'hot' or 'cold'")
        roles[ds.strip()] = role_l
    return roles


def _zfs_dataset_mountpoint(dataset: str) -> Optional[Path]:
    rc, out, _ = run_cmd(["zfs", "get", "-H", "-o", "value", "mountpoint", dataset])
    if rc == 0:
        mp = out.strip()
        if mp and mp not in ("none", "legacy", "-"):
            p = Path(mp)
            if p.is_dir():
                return p
    return None


def _zfs_dataset_used_mb(dataset: str) -> Optional[float]:
    rc, out, _ = run_cmd(["zfs", "get", "-Hp", "-o", "value", "used", dataset])
    if rc == 0:
        try:
            return round(int(out.strip()) / MIB, 2)
        except ValueError:
            return None
    return None


OBJSET_KSTAT_ROOT = Path("/proc/spl/kstat/zfs")


def read_objset_counters(datasets: List[str], kstat_root: Path = OBJSET_KSTAT_ROOT) -> Dict[str, Dict[str, int]]:
    """Read per-dataset objset kstats (/proc/spl/kstat/zfs/<pool>/objset-0x*).

    Returns {dataset: {"reads", "nread", "writes", "nwritten"}}. Missing/unreadable -> absent.
    """
    want = set(datasets)
    pools = sorted({ds.split("/")[0] for ds in datasets})
    out: Dict[str, Dict[str, int]] = {}
    for pool in pools:
        pdir = kstat_root / pool
        if not pdir.is_dir():
            continue
        for f in sorted(pdir.glob("objset-*")):
            try:
                text = f.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            name = None
            vals: Dict[str, int] = {}
            for line in text.splitlines()[2:]:
                parts = line.split()
                if len(parts) < 3:
                    continue
                if parts[0] == "dataset_name":
                    name = parts[2]
                elif parts[0] in ("reads", "nread", "writes", "nwritten"):
                    try:
                        vals[parts[0]] = int(parts[2])
                    except ValueError:
                        pass
            if name in want:
                out[name] = {k: vals.get(k, 0) for k in ("reads", "nread", "writes", "nwritten")}
    return out


def observe_dataset_access(
    datasets: List[str],
    observe_sec: float,
    kstat_root: Path = OBJSET_KSTAT_ROOT,
) -> Dict[str, Any]:
    """Sample per-dataset objset counters before/after an observation window (read-only, no file reads)."""
    before = read_objset_counters(datasets, kstat_root)
    t0 = time.monotonic()
    if observe_sec > 0:
        time.sleep(observe_sec)
    after = read_objset_counters(datasets, kstat_root)
    elapsed = max(1e-6, time.monotonic() - t0)
    deltas: Dict[str, Dict[str, Any]] = {}
    for ds in datasets:
        if ds not in before or ds not in after:
            deltas[ds] = {"available": False}
            continue
        d = {k: max(0, after[ds][k] - before[ds][k]) for k in ("reads", "nread", "writes", "nwritten")}
        d["available"] = True
        d["avg_read_bytes"] = int(d["nread"] / d["reads"]) if d["reads"] > 0 else 0
        deltas[ds] = d
    return {"observe_sec": round(elapsed, 2), "datasets": deltas}


def classify_datasets(
    datasets: List[str],
    explicit_roles: Optional[Dict[str, str]] = None,
    dataset_profiles: Optional[Dict[str, Dict[str, Any]]] = None,
    effective_arc_max_bytes: int = 2 * GIB,
    max_profile_files: int = 2000,
    observed: Optional[Dict[str, Any]] = None,
    allow_profile_roles: bool = False,
    metadata_only: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """Classify datasets as hot / cold / unknown.

    Priority: explicit --dataset-role > observed access (per-dataset objset kstat deltas) >
    (optional, off by default) directory-listing profile > unknown.
    Unknown is the SAFE fallback: unknown datasets are never given cold-only policies
    (primarycache=metadata) and never trigger per-dataset isolation.
    Directory listings describe content, not access, so they are hints only unless
    allow_profile_roles=True.
    """
    explicit_roles = explicit_roles or {}
    dataset_profiles = dataset_profiles or {}
    obs_map: Dict[str, Dict[str, Any]] = (observed or {}).get("datasets", {}) if observed else {}
    classified: Dict[str, Dict[str, Any]] = {}

    for ds in datasets:
        mp = _zfs_dataset_mountpoint(ds)
        prof = dataset_profiles.get(ds)
        if prof is None and mp is not None:
            prof = profile_data_directory(mp, max_files=max_profile_files, max_sample_mb=16, metadata_only=metadata_only)

        total_bytes = int((prof or {}).get("total_bytes", 0) or 0)
        file_count = int((prof or {}).get("total_files", (prof or {}).get("file_count", 0)) or 0)
        mean_sz = (total_bytes / file_count) if file_count > 0 else 0.0
        sqlite_pct = float((prof or {}).get("sqlite_share_pct", (prof or {}).get("sqlite_bytes_pct", 0.0)) or 0.0)
        small_pct = float((prof or {}).get("small_file_share_pct", (prof or {}).get("files_lt_16k_pct", 0.0)) or 0.0)

        obs = obs_map.get(ds)
        hint = None
        if sqlite_pct >= 2.0 or small_pct >= 25.0 or (file_count > 0 and mean_sz <= 256 * 1024):
            hint = "hot"
        elif file_count > 0 and mean_sz >= 2 * MIB and sqlite_pct < 1.0 and small_pct < 15.0:
            hint = "cold"

        if ds in explicit_roles:
            role, source = explicit_roles[ds], "explicit"
            reasons = [f"explicit user role={role}"]
        elif obs and obs.get("available") and obs.get("reads", 0) > 0:
            reads = int(obs["reads"])
            nread = int(obs["nread"])
            avg = int(obs.get("avg_read_bytes", 0))
            used = max(1, total_bytes)
            reread = nread / used
            if avg >= 256 * 1024:
                # Large sequential reads are scans/streams even when the dataset is re-read
                # (repeated backups, media playback); never call them hot.
                role = "cold"
                reasons = [f"observed reads={reads}, avg_read={avg // 1024}KiB, nread/used={reread:.2f} (large sequential scan/stream)"]
            elif avg <= 64 * 1024 or reread >= 1.5:
                role = "hot"
                reasons = [f"observed reads={reads}, avg_read={avg // 1024}KiB, nread/used={reread:.2f} (small random or re-read)"]
            else:
                role = "unknown"
                reasons = [f"observed access ambiguous: reads={reads}, avg_read={avg // 1024}KiB, nread/used={reread:.2f}"]
            source = "observed_objset"
        elif allow_profile_roles and hint is not None:
            role, source = hint, "profile_listing"
            reasons = [f"directory-listing hint={hint} (content, not access)"]
        else:
            role, source = "unknown", "fallback_unknown"
            if obs is None:
                why = "no observation window"
            elif not obs.get("available"):
                why = "objset kstats unavailable"
            else:
                why = "no reads observed in window"
            reasons = [f"{why}; safe fallback=unknown (no cold-only policy)" + (f"; listing hint={hint} ignored" if hint else "")]

        classified[ds] = {
            "role": role,
            "source": source,
            "reasons": reasons,
            "listing_hint": hint,
            "observed": obs,
            "mountpoint": str(mp) if mp else None,
            "total_bytes": total_bytes,
            "file_count": file_count,
            "sqlite_bytes_pct": sqlite_pct,
            "files_lt_16k_pct": small_pct,
            "mean_file_size_bytes": int(mean_sz),
        }
    return classified


def detect_promised_guest_memory_bytes(
    qemu_dir: Path = Path("/etc/pve/qemu-server"),
    lxc_dir: Path = Path("/etc/pve/lxc"),
) -> Dict[str, Any]:
    """Sum memory configured (promised) for Proxmox VMs/CTs, in bytes. Read-only."""
    total = 0
    guests: List[Dict[str, Any]] = []
    unreadable = 0
    for d, kind in ((qemu_dir, "qemu"), (lxc_dir, "lxc")):
        if not d.is_dir():
            continue
        for conf in sorted(d.glob("*.conf")):
            try:
                text = conf.read_text(encoding="utf-8", errors="replace")
            except OSError:
                unreadable += 1
                continue
            mem_mb = None
            for line in text.splitlines():
                line = line.strip()
                if line.startswith("memory:"):
                    try:
                        mem_mb = int(float(line.split(":", 1)[1].strip()))
                    except ValueError:
                        pass
                    break
            if mem_mb:
                total += mem_mb * MIB
                guests.append({"id": conf.stem, "kind": kind, "memory_mb": mem_mb})
    return {"promised_bytes": total, "guests": guests, "unreadable_configs": unreadable}


GLOBAL_ARC_KEYS = ("zfs_arc_max", "zfs_arc_min", "zfs_arc_meta_balance", "zfs_arc_dnode_limit_percent")


def dataset_space_bytes(ds: str) -> Dict[str, Optional[int]]:
    """Compressed (used) and logical (logicalused) bytes from dataset metadata only."""
    out: Dict[str, Optional[int]] = {"used": None, "logicalused": None}
    for prop in ("used", "logicalused"):
        rc, val, _ = run_cmd(["zfs", "get", "-Hp", "-o", "value", prop, ds])
        try:
            out[prop] = int(val.strip()) if rc == 0 else None
        except ValueError:
            out[prop] = None
    return out


def loop_backing_file(loop_dev: Optional[str]) -> Optional[str]:
    if not loop_dev:
        return None
    rc, out, _ = run_cmd(["losetup", "-n", "-O", "BACK-FILE", loop_dev])
    return out.strip() or None if rc == 0 else None


def backing_is_rotational(path: Optional[str]) -> Optional[bool]:
    """True/False from the backing block device's rotational flag; None if unknown."""
    if not path:
        return None
    try:
        st = os.stat(path)
        dev = st.st_dev
        sysdev = Path("/sys/dev/block/%d:%d" % (os.major(dev), os.minor(dev)))
        if (sysdev / "partition").exists():
            sysdev = sysdev.resolve().parent
        flag = (sysdev / "queue" / "rotational").read_text().strip()
        return flag == "1"
    except OSError:
        return None


def read_vdev_bytes_read(pool: str, kstat_root: Path = OBJSET_KSTAT_ROOT) -> Optional[int]:
    """Cumulative monotonic bytes read from the pool's vdevs via OpenZFS pool iostats kstat.

    Note: 'zpool iostat -Hp -v' without an interval reports average bytes/sec since pool
    import rather than cumulative bytes, so subtracting two snapshots can go negative.
    OpenZFS 2.3+ exposes exact cumulative counters in /proc/spl/kstat/zfs/<pool>/iostats.
    """
    iostats_path = kstat_root / pool / "iostats"
    try:
        text = iostats_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    total = 0
    seen = False
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[0] in ("arc_read_bytes", "direct_read_bytes"):
            try:
                total += int(parts[2])
                seen = True
            except ValueError:
                continue
    return total if seen else None


def observed_read_profile(observed: Optional[Dict[str, Any]], dataset_roles: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Average read size per dataset role from objset counters, used to shape the replay workload."""
    obs = (observed or {}).get("datasets", {}) if observed else {}
    per_role: Dict[str, List[int]] = {}
    for ds, info in dataset_roles.items():
        o = obs.get(ds) or {}
        if o.get("reads"):
            per_role.setdefault(info.get("role", "unknown"), []).append(int(o.get("avg_read_bytes", 0) or 0))
    hot = per_role.get("hot", []) + per_role.get("unknown", [])
    avg_hot = int(statistics.median(hot)) if hot else None
    return {"avg_hot_read_bytes": avg_hot, "per_role": per_role}


def assess_arc_pressure(rows: List[Dict[str, Any]], baseline_arm: str, cand: Dict[str, Any],
                        scratch_compressed_bytes: Optional[int], baseline_c_max: int) -> Dict[str, Any]:
    """Decide whether the benchmark actually exercised ARC capacity.

    Evidence: ARC misses during the hot measurement, vdev bytes read, ARC size relative to its ceiling,
    and ghost hits (blocks evicted because ARC was full)."""
    base = [r for r in rows if r.get("arm") == baseline_arm]
    cand_rows = [r for r in rows if r.get("arm") != baseline_arm]
    def med(rs, k):
        vals = [r.get(k) for r in rs if isinstance(r.get(k), (int, float))]
        return statistics.median(vals) if vals else None
    b_miss = med(base, "demand_data_misses")
    c_miss = med(cand_rows, "demand_data_misses")
    b_dev = med(base, "vdev_read_bytes")
    c_dev = med(cand_rows, "vdev_read_bytes")
    b_size = med(base, "arc_size_mb_end")
    b_cmax = med(base, "arc_c_max_mb_end")
    ghosts = (med(base, "mru_ghost_hits") or 0) + (med(base, "mfu_ghost_hits") or 0)
    raises = "zfs_arc_max" in (cand.get("global_arc_params") or {})
    at_ceiling = bool(b_size is not None and b_cmax and b_size >= 0.90 * b_cmax)
    ws_over_cap = bool(scratch_compressed_bytes and baseline_c_max and scratch_compressed_bytes > baseline_c_max)
    reasons = []
    if not base:
        reasons.append("no baseline rows")
    if b_miss is None:
        reasons.append("ARC miss counters unavailable")
    elif b_miss <= 0 and not (b_dev and b_dev > 0):
        reasons.append("baseline hot measurement had no demand-data misses and no vdev reads")
    if raises and not at_ceiling:
        reasons.append("baseline ARC size %s MiB was not near its ceiling %s MiB and no ghost hits: ARC capacity was not the limit"
                       % (b_size, b_cmax))
    if raises and scratch_compressed_bytes and baseline_c_max and not ws_over_cap:
        reasons.append("scratch compressed working set %.0f MiB does not exceed baseline ARC ceiling %.0f MiB"
                       % (scratch_compressed_bytes / MIB, baseline_c_max / MIB))
    return {
        "trusted": not reasons,
        "reasons": reasons,
        "baseline_demand_data_misses_median": b_miss,
        "candidate_demand_data_misses_median": c_miss,
        "baseline_vdev_read_bytes_median": b_dev,
        "candidate_vdev_read_bytes_median": c_dev,
        "baseline_arc_size_mb_median": b_size,
        "baseline_arc_c_max_mb_median": b_cmax,
        "baseline_ghost_hits_median": ghosts,
        "baseline_arc_at_ceiling": at_ceiling,
        "scratch_compressed_bytes": scratch_compressed_bytes,
        "scratch_compressed_exceeds_baseline_cap": ws_over_cap,
    }



def setup_scratch_throttle(sc, mb_s):
    """Put a device-mapper linear device with a read throttle is not available in dm; use dm-ioband? Not standard.
    Instead use cgroup v2 io.max on the loop device for this process."""
    if not mb_s or mb_s <= 0:
        return None
    dev = sc.get("loop_dev")
    if not dev:
        raise RuntimeError("Throttle requires a loop-backed scratch device")
    st = os.stat(dev)
    maj, minor = os.major(st.st_rdev), os.minor(st.st_rdev)
    cg = Path("/sys/fs/cgroup/ks-zfs-arc-throttle")
    if not Path("/sys/fs/cgroup/cgroup.controllers").exists():
        raise RuntimeError("cgroup v2 is required for --scratch-throttle-mb-s")
    controllers = Path("/sys/fs/cgroup/cgroup.controllers").read_text().split()
    if "io" not in controllers:
        raise RuntimeError("cgroup v2 io controller is not available")
    subtree = Path("/sys/fs/cgroup/cgroup.subtree_control")
    if "io" not in subtree.read_text().split():
        subtree.write_text("+io")
    cg.mkdir(exist_ok=True)
    (cg / "io.max").write_text("%d:%d rbps=%d wbps=max\n" % (maj, minor, int(mb_s * MIB)))
    (cg / "cgroup.procs").write_text(str(os.getpid()))
    return cg


def clear_scratch_throttle(cg):
    if not cg:
        return
    try:
        Path("/sys/fs/cgroup/cgroup.procs").write_text(str(os.getpid()))
        cg.rmdir()
    except OSError as exc:
        print("Warning: throttle cleanup failed: %s" % exc, file=sys.stderr)


def generate_candidate_policies(
    probe: Dict[str, Any],
    dataset_roles: Dict[str, Dict[str, Any]],
    host_role: Optional[str] = None,
    other_workloads_gb: Optional[float] = None,
    promised_guest_bytes: int = 0,
) -> List[Dict[str, Any]]:
    """Generate targeted ARC + per-dataset candidate policies for paired verification."""
    total_ram = int(probe["memory"]["total_bytes"])
    arcstats = probe.get("arcstats_snapshot") or probe.get("arcstats") or {}
    cur_c_max = int(arcstats.get("c_max", 0) or (total_ram // 2))
    zfs_ver = probe.get("zfs_version", {})
    supports_prefetch = bool(zfs_ver.get("supports_prefetch_prop", True))

    role = host_role or ("proxmox" if probe.get("is_proxmox") else "mixed")
    if total_ram >= 4 * GIB:
        os_reserve = max(1 * GIB, min(2 * GIB, int(total_ram * 0.12)))
    else:
        os_reserve = min(total_ram // 2, max(64 * MIB, int(total_ram * 0.20)))
    if other_workloads_gb is not None:
        other_bytes = max(0, int(other_workloads_gb * GIB))
    elif role == "dedicated":
        other_bytes = int(total_ram * 0.10)
    elif role == "proxmox":
        other_bytes = int(total_ram * 0.40)
    else:
        other_bytes = int(total_ram * 0.35)

    # Memory promised to VMs/CTs is never available to ARC: reserve at least that much.
    other_bytes = max(other_bytes, int(promised_guest_bytes or 0))
    raw_avail_for_arc = total_ram - os_reserve - other_bytes
    ram_oversubscribed = raw_avail_for_arc <= 0
    host_budget_arc_max = max(0, min(int(total_ram * 0.75), raw_avail_for_arc))
    anti_starve_min_cap = max(16 * MIB, min(host_budget_arc_max // 2, max(0, raw_avail_for_arc) // 3, total_ram // 4)) if host_budget_arc_max >= 32 * MIB else max(16 * MIB, host_budget_arc_max // 2)
    safe_arc_min = min(1024 * MIB, anti_starve_min_cap)

    hot_ds = [ds for ds, info in dataset_roles.items() if info["role"] == "hot"]
    cold_ds = [ds for ds, info in dataset_roles.items() if info["role"] == "cold"]
    total_ws_bytes = sum(int(info.get("total_bytes", 0)) for info in dataset_roles.values())
    compressed = [info.get("compressed_bytes") for info in dataset_roles.values()]
    # ARC stores compressed blocks, so compare the compressed footprint with the ARC ceiling when known.
    ws_for_arc_bytes = sum(int(c) for c in compressed) if compressed and all(c is not None for c in compressed) else total_ws_bytes

    candidates: List[Dict[str, Any]] = []

    # Candidate 1: Per-dataset isolation under current ARC budget (protects hot from cold scans)
    if hot_ds and cold_ds:
        ds_props: Dict[str, Dict[str, str]] = {}
        for ds in cold_ds:
            ds_props[ds] = {"primarycache": "metadata"}
        for ds in hot_ds:
            if supports_prefetch:
                ds_props[ds] = {"prefetch": "metadata"}
        candidates.append({
            "name": "per_ds_isolation",
            "description": "Isolate hot datasets from cold sequential scans (cold primarycache=metadata, hot prefetch=metadata, meta_balance=1500, dnode=20%)",
            "global_arc_params": {
                "zfs_arc_meta_balance": 1500,
                "zfs_arc_dnode_limit_percent": 20,
            },
            "dataset_props": ds_props,
        })

    # Candidate 1b: same isolation using only per-dataset properties (no global ARC change)
    if hot_ds and cold_ds:
        ds_props = {}
        for ds in cold_ds:
            ds_props[ds] = {"primarycache": "metadata"}
        for ds in hot_ds:
            if supports_prefetch:
                ds_props[ds] = {"prefetch": "metadata"}
        candidates.append({
            "name": "per_ds_isolation_dataset_only",
            "description": "Isolate hot datasets from cold sequential scans using only per-dataset properties (cold primarycache=metadata, hot prefetch=metadata)",
            "global_arc_params": {},
            "dataset_props": ds_props,
        })

    # Candidate 2: Raise artificial ARC ceiling (e.g. Proxmox 10% RAM cap when WS > 65% of current cap)
    if (
        not ram_oversubscribed
        and host_budget_arc_max > cur_c_max
        and cur_c_max < int(0.75 * host_budget_arc_max)
        and (ws_for_arc_bytes == 0 or ws_for_arc_bytes > int(0.65 * cur_c_max))
    ):
        candidates.append({
            "name": "raise_arc_ceiling",
            "description": f"Raise ARC ceiling from {fmt_bytes(cur_c_max)} to host-budget {fmt_bytes(host_budget_arc_max)} (anti-starvation arc_min={fmt_bytes(safe_arc_min)})",
            "global_arc_params": {
                "zfs_arc_max": host_budget_arc_max,
                "zfs_arc_min": safe_arc_min,
                "zfs_arc_meta_balance": 1000,
                "zfs_arc_dnode_limit_percent": 15,
            },
            "dataset_props": {},
        })

    # Candidate 3: Fallback light metadata tuning when WS fits comfortably in RAM (expected NO_CHANGE)
    if not candidates:
        candidates.append({
            "name": "light_meta_tune",
            "description": "Light metadata balance adjustment (expected NO_CHANGE when working set fits in ARC)",
            "global_arc_params": {
                "zfs_arc_meta_balance": 1000,
                "zfs_arc_dnode_limit_percent": 15,
            },
            "dataset_props": {},
        })

    return candidates


def _collect_dataset_files(mountpoint: Path, max_files: int = 4000) -> Dict[str, List[Path]]:
    small_files: List[Path] = []
    large_files: List[Path] = []
    sqlite_files: List[Path] = []
    for root, dirs, files in os.walk(mountpoint):
        dirs.sort()
        for fn in files:
            p = Path(root) / fn
            try:
                st = os.lstat(p)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            if fn.endswith((".db", ".sqlite", ".sqlite3")) and st.st_size >= 4096:
                sqlite_files.append(p)
            elif st.st_size >= 256 * 1024:
                if len(large_files) < max_files:
                    large_files.append(p)
            else:
                if len(small_files) < max_files:
                    small_files.append(p)
    return {"small": small_files, "large": large_files, "sqlite": sqlite_files}


def _measure_cold_scan(cold_files: List[Path], max_scan_bytes: int = 3 * GIB) -> Tuple[float, float, int]:
    """Run a sequential scan over cold files and return (cold_throughput_mb_s, elapsed_sec, bytes_read)."""
    if not cold_files:
        return (0.0, 0.0, 0)
    t0 = time.perf_counter()
    total_b = 0
    for fp in cold_files:
        try:
            with open(fp, "rb") as f:
                while True:
                    chunk = f.read(4 * MIB)
                    if not chunk:
                        break
                    total_b += len(chunk)
                    if total_b >= max_scan_bytes:
                        break
        except OSError:
            continue
        if total_b >= max_scan_bytes:
            break
    elapsed = max(1e-6, time.perf_counter() - t0)
    return (round((total_b / MIB) / elapsed, 2), round(elapsed, 3), total_b)


def _measure_hot_workload_once(
    hot_inventory: Dict[str, List[Path]],
    seed: int,
    read_ops: int = 120,
    stat_ops: int = 600,
    sql_ops: int = 120,
    _collect=None,
) -> Dict[str, Any]:
    """Measure hot random reads (random offsets across large files + small files), stat(), and SQLite SELECTs."""
    rng = random.Random(seed)
    lat_us: List[float] = []
    sql_lat_us: List[float] = []
    bytes_r = 0
    t0 = time.perf_counter()

    # 1. Small file stat() pass
    small = hot_inventory["small"]
    if small:
        for _ in range(min(stat_ops, len(small) * 2)):
            fp = small[rng.randrange(len(small))]
            try:
                os.stat(fp)
            except OSError:
                pass

    # 2. Random reads across large hot files (random offsets to exercise full WS, not just offset 0!)
    large = hot_inventory["large"]
    if large:
        sizes: List[int] = []
        for fp in large:
            try:
                sizes.append(fp.stat().st_size)
            except OSError:
                sizes.append(0)
        chunk_sz = HOT_READ_CHUNK_BYTES
        for _ in range(read_ops):
            idx = rng.randrange(len(large))
            fp = large[idx]
            fsz = sizes[idx]
            if fsz <= 0:
                continue
            off = 0 if fsz <= chunk_sz else rng.randrange(0, max(1, fsz - chunk_sz), 4096)
            ts = time.perf_counter()
            try:
                with open(fp, "rb") as f:
                    if off:
                        f.seek(off)
                    d = f.read(min(chunk_sz, fsz))
                bytes_r += len(d)
                lat_us.append((time.perf_counter() - ts) * 1e6)
            except OSError:
                pass

    # 3. Small file reads if few/no large files
    if small and (not large or len(lat_us) < read_ops):
        extra = read_ops if not large else max(20, read_ops // 3)
        for _ in range(extra):
            fp = small[rng.randrange(len(small))]
            ts = time.perf_counter()
            try:
                d = fp.read_bytes()
                bytes_r += len(d)
                lat_us.append((time.perf_counter() - ts) * 1e6)
            except OSError:
                pass

    # 4. SQLite indexed SELECTs if any SQLite DB exists in hot datasets
    for dbp in hot_inventory["sqlite"][:2]:
        try:
            conn = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True)
            cur = conn.cursor()
            tbl = cur.execute("SELECT name FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()
            if tbl:
                tname = tbl[0]
                row_range = cur.execute(f"SELECT min(rowid), max(rowid) FROM \"{tname}\"").fetchone()
                if row_range and row_range[0] is not None and row_range[1] is not None:
                    lo, hi = int(row_range[0]), int(row_range[1])
                    for _ in range(sql_ops):
                        rid = rng.randint(lo, max(lo, hi))
                        ts = time.perf_counter()
                        row = cur.execute(f"SELECT * FROM \"{tname}\" WHERE rowid = ?", (rid,)).fetchone()
                        dt = (time.perf_counter() - ts) * 1e6
                        sql_lat_us.append(dt)
                        lat_us.append(dt)
                        if row:
                            bytes_r += 4096
            conn.close()
        except sqlite3.Error:
            pass

    elapsed = max(1e-6, time.perf_counter() - t0)
    if _collect is not None:
        _collect["lat"].extend(lat_us)
        _collect["sql"].extend(sql_lat_us)
        _collect["elapsed"] += elapsed
    return {
        "elapsed_sec": round(elapsed, 3),
        "bytes_read": bytes_r,
        "throughput_mb_s": round((bytes_r / MIB) / elapsed, 2),
        "p50_us": round(percentile(lat_us, 50), 1),
        "p95_us": round(percentile(lat_us, 95), 1),
        "p99_us": round(percentile(lat_us, 99), 1),
        "sql_p95_us": round(percentile(sql_lat_us, 95), 1) if sql_lat_us else None,
    }


HOT_FIXED_PASSES = 12
HOT_READ_CHUNK_BYTES = 1 * MIB
HOT_MAX_PASSES = 400


def _measure_hot_workload(hot_inventory, seed, min_seconds=None):
    """Run a fixed number of identical-seed passes per arm and aggregate raw latency samples."""
    passes = 0
    bytes_r = 0
    collected = {"lat": [], "sql": [], "elapsed": 0.0}
    while True:
        ops = max(120, min(20000, (120 * MIB) // max(4096, HOT_READ_CHUNK_BYTES)))
        m = _measure_hot_workload_once(hot_inventory, seed + passes * 7919, read_ops=ops, _collect=collected)
        passes += 1
        bytes_r += m["bytes_read"]
        if min_seconds is None:
            if passes >= HOT_FIXED_PASSES:
                break
        elif collected["elapsed"] >= min_seconds or passes >= HOT_MAX_PASSES:
            break
    elapsed = max(1e-6, collected["elapsed"])
    return {
        "elapsed_sec": round(elapsed, 3),
        "passes": passes,
        "bytes_read": bytes_r,
        "throughput_mb_s": round((bytes_r / MIB) / elapsed, 2),
        "p50_us": round(percentile(collected["lat"], 50), 1),
        "p95_us": round(percentile(collected["lat"], 95), 1),
        "p99_us": round(percentile(collected["lat"], 99), 1),
        "sql_p95_us": round(percentile(collected["sql"], 95), 1) if collected["sql"] else None,
    }


def _apply_live_arm(
    global_params: Dict[str, Any],
    dataset_props: Dict[str, Dict[str, str]],
    sysfs_dir: Optional[Path] = None,
) -> None:
    if sysfs_dir is None:
        sysfs_dir = ARC_SYSFS_DIR
    keys = list(global_params.keys())
    if "zfs_arc_min" in keys and "zfs_arc_max" in keys:
        keys.remove("zfs_arc_min")
        keys.remove("zfs_arc_max")
        cur_eff = read_arcstats()
        cur_max = cur_eff.get("c_max", 0)
        new_max = int(global_params["zfs_arc_max"])
        keys = (["zfs_arc_min", "zfs_arc_max"] if (cur_max > 0 and new_max < cur_max) else ["zfs_arc_max", "zfs_arc_min"]) + keys
    for k in keys:
        if k in RUNTIME_RW_PARAMS:
            p = sysfs_dir / k
            if p.exists():
                p.write_text(f"{global_params[k]}\n", encoding="utf-8")
    for ds_name, props in dataset_props.items():
        _validate_dataset_name(ds_name)
        for prop, val in props.items():
            prop_s, val_s = _validate_dataset_prop(prop, val)
            run_cmd(["zfs", "set", f"{prop_s}={val_s}", ds_name], check=True)


def _warm_hot(hot_inv, has_cold):
    """Read the hot set once (bounded to 8 GiB) so the measured passes start from a warmed ARC."""
    warm_budget = int(8.0 * GIB)
    warmed = 0
    files = list(hot_inv["large"]) + list(hot_inv["sqlite"][:2])
    if not has_cold:
        files += list(hot_inv["small"])
    for fp in files:
        if warmed >= warm_budget:
            break
        try:
            with open(fp, "rb") as f:
                while warmed < warm_budget:
                    chunk = f.read(4 * MIB)
                    if not chunk:
                        break
                    warmed += len(chunk)
        except OSError:
            pass


def _prepare_arm(hot_inv, has_cold, seed):
    """Identical cache state for every arm: sequential warm read, then one discarded workload pass."""
    _warm_hot(hot_inv, has_cold)
    try:
        _measure_hot_workload_once(hot_inv, seed)
    except Exception:
        pass


def aa_noise_floors(aa):
    """Noise floor per metric: max(SD, |bias|) of A/A paired deltas. None when A/A is unusable."""
    aa = aa or {}
    def floor(sd, vals):
        if sd is None or not vals:
            return None
        return max(float(sd), abs(statistics.mean(vals)))
    tp = floor(aa.get("throughput_sd_pct"), aa.get("throughput_paired_delta_pct"))
    p95 = floor(aa.get("p95_sd_pct"), aa.get("p95_paired_delta_pct"))
    limit = 2 * float(aa.get("max_aa_noise_pct") or 8.0)
    return {
        "throughput_noise_floor_pct": round(tp, 2) if tp is not None else None,
        "p95_noise_floor_pct": round(p95, 2) if p95 is not None else None,
        "p95_guard_usable": bool(p95 is not None and p95 <= limit),
        "aa_pairs": aa.get("pairs"),
    }


def apply_primary_metric(verdict, aa, min_throughput_gain_pct=3.0, max_cold_regression_pct=15.0):
    """Throughput is primary. Recommend only when the throughput gain clearly exceeds measured A/A noise.
    p95 is only a guard, and only when its own A/A noise is acceptable."""
    v = dict(verdict)
    floors = aa_noise_floors(aa)
    v["noise_floors"] = floors
    tp = float(v.get("median_paired_throughput_gain_pct") or 0.0)
    p95 = float(v.get("median_paired_p95_gain_pct") or 0.0)
    cold = v.get("median_paired_cold_throughput_gain_pct")
    ci = v.get("ci95_mean_paired_throughput_gain_pct")
    n = int(v.get("pairs") or 0)
    wins = v.get("throughput_pair_wins") or "0/0"
    try:
        w = int(str(wins).split("/")[0])
    except ValueError:
        w = 0
    nf = floors["throughput_noise_floor_pct"]
    if v.get("verdict") == "INVALID_COLD_SCAN":
        return v
    if nf is None or n < 3:
        v["verdict"] = "NO_CHANGE"
        v["reason"] = "A/A noise could not be measured or fewer than 3 pairs; no recommendation. " + str(v.get("reason", ""))
        return v
    need = max(min_throughput_gain_pct, nf)
    tp_reg = tp <= -max(min_throughput_gain_pct, nf)
    cold_reg = cold is not None and cold <= -max_cold_regression_pct
    p95_reg = floors["p95_guard_usable"] and p95 <= -max(5.0, floors["p95_noise_floor_pct"])
    guard = "p95 guard %s (p95 %+.2f%%, p95 noise floor %s)" % (
        "active" if floors["p95_guard_usable"] else "ignored: p95 noise too high", p95, floors["p95_noise_floor_pct"])
    if tp_reg or cold_reg or p95_reg:
        v["verdict"] = "REGRESSION_DO_NOT_APPLY"
        v["reason"] = "Regression vs baseline: throughput %+.2f%%, cold %s; %s." % (tp, cold, guard)
        return v
    clear = tp >= need and w >= math.ceil(n * 0.75) and ci is not None and ci[0] > nf
    if clear:
        if v.get("verdict") == "INCONCLUSIVE_NO_ARC_PRESSURE":
            return v
        v["verdict"] = "RECOMMEND_APPLY"
        v["reason"] = ("Throughput gain %+.2f%% over %d pairs (%s wins, 95%% CI %s) clearly exceeds A/A noise floor %.2f%%; %s."
                       % (tp, n, wins, ci, nf, guard))
        return v
    if v.get("verdict") == "INCONCLUSIVE_NO_ARC_PRESSURE":
        return v
    v["verdict"] = "NO_CHANGE"
    v["reason"] = ("Throughput gain %+.2f%% over %d pairs (%s wins, 95%% CI %s) does not clearly exceed A/A noise floor %.2f%% (need >= %.2f%% and CI low > noise); %s."
                   % (tp, n, wins, ci, nf, need, guard))
    return v


def summarize_aa(rows, max_noise_pct=8.0):
    by = {}
    for r in rows:
        by.setdefault(r["pair"], {})[r["arm"]] = r
    tp, p95, cold = [], [], []
    reasons = []

    def valid(v):
        return isinstance(v, (int, float)) and math.isfinite(v) and v > 0

    if not math.isfinite(max_noise_pct) or max_noise_pct <= 0:
        reasons.append("invalid noise threshold")
    for _, d in sorted(by.items()):
        if "baseline" not in d or "aa" not in d:
            reasons.append("incomplete A/A pair")
            continue
        b, c = d["baseline"], d["aa"]
        if not all(valid(x.get(k)) for x in (b, c) for k in ("throughput_mb_s", "p95_us")):
            reasons.append("invalid A/A measurement")
            continue
        tp.append((c["throughput_mb_s"] - b["throughput_mb_s"]) / b["throughput_mb_s"] * 100)
        p95.append((b["p95_us"] - c["p95_us"]) / b["p95_us"] * 100)
        if "cold_throughput_mb_s" in b or "cold_throughput_mb_s" in c:
            if valid(b.get("cold_throughput_mb_s")) and valid(c.get("cold_throughput_mb_s")):
                cold.append((c["cold_throughput_mb_s"] - b["cold_throughput_mb_s"]) / b["cold_throughput_mb_s"] * 100)
            else:
                reasons.append("invalid cold-scan A/A measurement")
    tp_sd = round(statistics.stdev(tp), 2) if len(tp) >= 2 else None
    p95_sd = round(statistics.stdev(p95), 2) if len(p95) >= 2 else None
    cold_sd = round(statistics.stdev(cold), 2) if len(cold) >= 2 else None
    if len(tp) < 3:
        reasons.append("fewer than 3 valid A/A pairs")
    # Latency and cold scans use a limit twice as wide as throughput.
    for name, vals, sd, limit in (
        ("throughput", tp, tp_sd, max_noise_pct),
        ("p95", p95, p95_sd, 2 * max_noise_pct),
        ("cold_scan", cold, cold_sd, 2 * max_noise_pct),
    ):
        if sd is not None and sd > limit:
            reasons.append("%s noise %.2f%% exceeds %.2f%%" % (name, sd, limit))
        if vals and abs(statistics.mean(vals)) > limit:
            reasons.append("%s bias %.2f%% exceeds %.2f%%" % (name, statistics.mean(vals), limit))
    return {
        "pairs": len(tp),
        "throughput_paired_delta_pct": [round(x, 2) for x in tp],
        "p95_paired_delta_pct": [round(x, 2) for x in p95],
        "cold_paired_delta_pct": [round(x, 2) for x in cold],
        "throughput_sd_pct": tp_sd,
        "p95_sd_pct": p95_sd,
        "cold_sd_pct": cold_sd,
        "max_abs_throughput_delta_pct": round(max((abs(x) for x in tp), default=0.0), 2),
        "aa_noise_pct": tp_sd,
        "max_aa_noise_pct": max_noise_pct,
        "noise_too_high": bool(reasons),
        "reasons": reasons,
    }



LEGACY_RECOVERY_JOURNAL = Path("/var/tmp/ks-zfs-arc-recovery.json")
RECOVERY_JOURNAL = Path("/var/lib/ks-zfs-arc/recovery.json")
SCRATCH_MARKER = "ks_zfs_tuner:scratch"
RECOVERY_PARAMS = ("zfs_arc_max", "zfs_arc_min", "zfs_arc_meta_balance", "zfs_arc_dnode_limit_percent")


@contextlib.contextmanager
def tuner_locks(lock_file=DEFAULT_LOCK_FILE, blocking=True):
    """Always take the host-wide lock first, even when a custom lock path is supplied."""
    paths = [Path(DEFAULT_LOCK_FILE)]
    if Path(lock_file).resolve() != Path(DEFAULT_LOCK_FILE).resolve():
        paths.append(Path(lock_file))
    handles = []
    try:
        for p in paths:
            if blocking:
                handles.append(open_lock_file(p))
            else:
                p.parent.mkdir(parents=True, exist_ok=True)
                try:
                    fd = os.open(str(p), os.O_RDONLY)
                except FileNotFoundError:
                    fd = os.open(str(p), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o666)
                fh = os.fdopen(fd, "r", encoding="utf-8")
                handles.append(fh)
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise RuntimeError("Another tuner or benchmark is active; refusing concurrent recovery")
        yield
    finally:
        for fh in reversed(handles):
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()


def _check_journal_dir(path, create=False):
    d = Path(path).parent
    if create:
        d.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not os.path.lexists(d):
        return
    st = os.lstat(d)
    if not stat.S_ISDIR(st.st_mode):
        raise RuntimeError("Recovery journal directory is not a real directory: %s" % d)
    if d == RECOVERY_JOURNAL.parent:
        if st.st_uid != os.geteuid() or st.st_mode & 0o077:
            raise RuntimeError("Recovery journal directory must be private (0700) and owned by the current user: %s" % d)
    elif (st.st_mode & 0o022) and not (st.st_mode & stat.S_ISVTX):
        raise RuntimeError("Refusing writable recovery journal directory: %s" % d)
    elif st.st_uid not in (0, os.geteuid()):
        raise RuntimeError("Recovery journal directory has an untrusted owner: %s" % d)


def _check_journal_file(st, path):
    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o077:
        raise RuntimeError("Unsafe recovery journal (must be a private regular file owned by current user): %s" % path)


def journal_exists(path):
    return os.path.lexists(path)


def read_recovery_journal(path):
    path = Path(path)
    _check_journal_dir(path)
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "r", encoding="utf-8") as f:
        _check_journal_file(os.fstat(f.fileno()), path)
        state = json.load(f)
    if not isinstance(state, dict) or state.get("version") != 2:
        raise RuntimeError("Unsupported recovery journal; inspect it manually: %s" % path)
    prior = state.get("prior_sysfs")
    if not isinstance(prior, dict):
        raise RuntimeError("Invalid recovery journal parameters")
    for k, v in prior.items():
        if k not in RECOVERY_PARAMS or not re.fullmatch(r"-?\d+", str(v)):
            raise RuntimeError("Invalid recovery journal parameter: %s" % k)
    if not isinstance(state.get("scratch_pools"), list):
        raise RuntimeError("Invalid recovery journal scratch list")
    return state


def _fsync_dir(d):
    fd = os.open(str(d), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_recovery_journal(path, state):
    path = Path(path)
    _check_journal_dir(path, create=True)
    if os.path.lexists(path):
        old = read_recovery_journal(path)
        if old.get("transaction") != state.get("transaction"):
            raise RuntimeError("Refusing to overwrite another transaction's recovery journal: %s" % path)
    tmp = path.parent / (".%s.tmp.%s" % (path.name, os.urandom(8).hex()))
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(state, indent=2) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    finally:
        if os.path.lexists(tmp):
            os.unlink(tmp)


def new_recovery_state(prior=None):
    if prior is None:
        prior = {}
        for k in RECOVERY_PARAMS:
            v = read_sysfs_param(k)
            if v is not None:
                prior[k] = v
    arc = read_arcstats()
    return {
        "version": 2,
        "transaction": os.urandom(16).hex(),
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "pid": os.getpid(),
        "prior_sysfs": dict(prior),
        "prior_effective_arc": {"c_max": arc.get("c_max"), "c_min": arc.get("c_min")},
        "scratch_pools": [],
    }


def _pool_imported(pool):
    rc, out, err = run_cmd(["zpool", "list", "-H", "-o", "name"])
    if rc != 0:
        raise RuntimeError("Cannot determine imported pools; refusing cleanup: %s" % err.strip())
    return pool in out.split()


def _image_exists_checked(sc):
    img = Path(sc["img"])
    try:
        st = os.lstat(img)
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(st.st_mode) or [st.st_dev, st.st_ino] != list(sc.get("image_id") or []):
        raise RuntimeError("Scratch image identity changed; refusing to touch %s" % img)
    return True


def _image_loops(sc):
    if not _image_exists_checked(sc):
        return []
    rc, out, err = run_cmd(["losetup", "-j", str(sc["img"]), "-O", "NAME", "-n"])
    if rc != 0:
        raise RuntimeError("Cannot inspect loop devices: %s" % err.strip())
    return [line.strip() for line in out.splitlines() if line.strip()]


def _pool_vdevs(pool):
    rc, out, err = run_cmd(["zpool", "status", "-P", pool])
    if rc != 0:
        raise RuntimeError("Cannot inspect pool devices: %s" % err.strip())
    vdevs = []
    active = False
    for line in out.splitlines():
        parts = line.split()
        if not parts:
            if active:
                break
            continue
        if not active:
            if parts[0] == pool and len(parts) > 1:
                active = True
            continue
        if parts[0] == "errors:":
            break
        vdevs.append(parts[0])
    return vdevs


def scratch_owned(sc, reconcile_missing_guid=False):
    pool = sc["pool"]
    token = sc.get("token")
    if not token or not sc.get("image_id"):
        return False
    rc, out, _ = run_cmd(["zfs", "get", "-H", "-o", "value,source", SCRATCH_MARKER, pool])
    if rc != 0 or out.strip() != token + "\tlocal":
        return False
    rc, guid, _ = run_cmd(["zpool", "get", "-H", "-o", "value", "guid", pool])
    if rc != 0 or not guid.strip():
        return False
    if sc.get("guid"):
        if guid.strip() != str(sc["guid"]):
            return False
    elif not reconcile_missing_guid:
        return False
    if not _image_exists_checked(sc):
        return False
    vdevs = _pool_vdevs(pool)
    if sc.get("loop_dev"):
        loops = _image_loops(sc)
        return len(vdevs) == 1 and vdevs[0] in loops and vdevs[0] == sc["loop_dev"]
    try:
        return len(vdevs) == 1 and os.path.samefile(vdevs[0], sc["img"])
    except OSError:
        return False


def _require_scratch(sc):
    if not sc or not _pool_imported(sc["pool"]) or not scratch_owned(sc):
        raise RuntimeError("Scratch pool ownership could not be verified; refusing to modify or export it")


def flush_owned_scratch(sc):
    """Export/import only the verified scratch pool. Does not drop host-wide Linux caches."""
    pool = sc["pool"]
    subprocess.run(["sync"], check=False, timeout=15)
    err = ""
    for attempt in range(6):
        _require_scratch(sc)
        rc, _, err = run_cmd(["zpool", "export", pool], timeout=30)
        if rc == 0:
            break
        time.sleep(1.0 + attempt)
    else:
        raise RuntimeError("Cannot export scratch pool %s: %s" % (pool, err.strip()))
    device = sc.get("loop_dev") or str(Path(sc["img"]).parent)
    run_cmd(["zpool", "import", "-d", device, str(sc["guid"])], check=True, timeout=30)
    _require_scratch(sc)
    for sds in (sc.get("mapping") or {}).values():
        verify_scratch_mount(sds)


def _scan_exported_pools(sc):
    rc, out, err = run_cmd(["zpool", "import", "-d",
                            sc.get("loop_dev") or str(Path(sc["img"]).parent)])
    combined = out + "\n" + err
    pools = []
    cur = None
    for line in out.splitlines():
        m = re.match(r"\s*pool:\s*(\S+)", line)
        if m:
            cur = {"pool": m.group(1), "guid": None}
            pools.append(cur)
            continue
        m = re.match(r"\s*id:\s*(\d+)", line)
        if m and cur is not None:
            cur["guid"] = m.group(1)
    if rc != 0 and not pools and "no pools available to import" not in combined.lower():
        raise RuntimeError("Cannot scan exported scratch pools: %s" % combined.strip())
    return pools


def destroy_scratch_replay(sc, execute=True):
    """Remove only resources created by this transaction. Return False on any ambiguity."""
    try:
        pool = sc["pool"]
        if "img" not in sc or not sc.get("token"):
            return False
        _image_exists_checked(sc)
        if not _pool_imported(pool):
            if _image_exists_checked(sc):
                if sc.get("loop_dev"):
                    loops = _image_loops(sc)
                    if sc["loop_dev"] not in loops:
                        if not execute:
                            return True
                        if loops:
                            return False  # another mapping of this image exists; ambiguous ownership
                        else:
                            _, out, _ = run_cmd(["losetup", "--direct-io=on", "--show", "-f", str(sc["img"])], check=True)
                            sc["loop_dev"] = out.strip()
                # Never import by name: without a recorded GUID an exported pool is left for manual inspection.
                exported = [p for p in _scan_exported_pools(sc) if sc.get("guid") and p["guid"] == str(sc["guid"])]
                if not sc.get("guid"):
                    return False
                if exported:
                    if not execute:
                        return True
                    device = sc.get("loop_dev") or str(Path(sc["img"]).parent)
                    rc, _, _ = run_cmd(["zpool", "import", "-N", "-d", device, str(exported[0]["guid"])])
                    if rc != 0:
                        return False
        if _pool_imported(pool):
            if not scratch_owned(sc):
                return False
            if not execute:
                return True
            rc, _, _ = run_cmd(["zpool", "destroy", sc["pool"]])
            if rc != 0 or _pool_imported(pool):
                return False
        if not execute:
            return True
        # Remove the empty mountpoint directory this transaction created, so the next run is not refused.
        mp = Path("/") / pool
        try:
            if mp.is_dir() and not mp.is_symlink() and not os.path.ismount(mp) and not any(mp.iterdir()):
                mp.rmdir()
        except OSError:
            pass
        loops = _image_loops(sc)
        if sc.get("loop_dev") and sc["loop_dev"] in loops:
            rc, _, _ = run_cmd(["losetup", "-d", sc["loop_dev"]])
            if rc != 0:
                return False
            loops = _image_loops(sc)
        if loops:
            return False
        if _image_exists_checked(sc):
            Path(sc["img"]).unlink()
        return True
    except Exception as exc:
        print("Warning: scratch cleanup for %s failed: %s" % (sc.get("pool"), exc), file=sys.stderr)
        return False


def recover_from_journal(path=RECOVERY_JOURNAL, execute=True):
    path = Path(path)
    state = read_recovery_journal(path)
    if state is None:
        return {"journal": str(path), "found": False}
    actions, restored, destroyed, errors = [], {}, [], []
    sysfs = state["prior_sysfs"]
    eff = state.get("prior_effective_arc", {})
    keys = [k for k in ("zfs_arc_max", "zfs_arc_min") if k in sysfs] + [
        k for k in sysfs if k not in ("zfs_arc_min", "zfs_arc_max")]
    cur = read_arcstats()
    tgt_max = int(sysfs.get("zfs_arc_max", "0") or 0) or int(eff.get("c_max") or 0)
    if "zfs_arc_max" in keys and "zfs_arc_min" in keys and tgt_max and cur.get("c_min", 0) > tgt_max:
        keys = ["zfs_arc_min", "zfs_arc_max"] + [k for k in keys if k not in ("zfs_arc_min", "zfs_arc_max")]
    for k in keys:
        v = str(sysfs[k])
        actions.append("restore sysfs %s=%s" % (k, v))
        if not execute:
            continue
        p = ARC_SYSFS_DIR / k
        try:
            p.write_text(v + "\n", encoding="utf-8")
            actual = p.read_text(encoding="utf-8").strip()
            restored[k] = actual
            if actual != v:
                errors.append("%s read back as %s, expected %s" % (k, actual, v))
        except OSError as exc:
            errors.append("restore %s failed: %s" % (k, exc))
            # If the kernel cannot restore an automatic (zero) ARC limit, at least restore its effective value.
            if v == "0" and k in ("zfs_arc_max", "zfs_arc_min"):
                fallback = eff.get("c_max" if k == "zfs_arc_max" else "c_min")
                if fallback:
                    try:
                        p.write_text(str(fallback) + "\n", encoding="utf-8")
                        actions.append("temporary effective restore %s=%s" % (k, fallback))
                    except OSError:
                        pass
    if execute and any(k in sysfs for k in ("zfs_arc_max", "zfs_arc_min")):
        now = read_arcstats()
        for k, ck in (("zfs_arc_max", "c_max"), ("zfs_arc_min", "c_min")):
            if k in sysfs:
                if ck not in now:
                    errors.append("effective %s unavailable; restoration not confirmed" % ck)
                    continue
                expected = int(sysfs[k]) or int(eff.get(ck) or 0)
                if expected and int(now[ck]) != expected:
                    errors.append("effective %s is %s, expected %s" % (ck, now[ck], expected))
    for sc in state.get("scratch_pools", []):
        pool = sc.get("pool")
        actions.append("destroy scratch pool %s" % pool)
        if destroy_scratch_replay(sc, execute=execute):
            if execute:
                destroyed.append(pool)
        else:
            errors.append("scratch cleanup %s unresolved" % pool)
    if execute and not errors:
        path.unlink()
        _fsync_dir(path.parent)
    return {
        "journal": str(path),
        "found": True,
        "executed": execute,
        "complete": not errors,
        "actions": actions,
        "restored_sysfs": restored,
        "destroyed_scratch": destroyed,
        "errors": errors,
    }


def recover_or_raise(path=RECOVERY_JOURNAL, expect_transaction=None):
    path = Path(path)
    if path == RECOVERY_JOURNAL and os.path.lexists(LEGACY_RECOVERY_JOURNAL):
        raise RuntimeError("Legacy recovery journal exists at %s; inspect and resolve it manually" % LEGACY_RECOVERY_JOURNAL)
    if expect_transaction is not None:
        state = read_recovery_journal(path)
        if state is None:
            raise RuntimeError("Recovery journal disappeared before cleanup; refusing to treat recovery as complete")
        if state.get("transaction") != expect_transaction:
            raise RuntimeError("Recovery journal belongs to another transaction; refusing to continue")
    res = recover_from_journal(path, execute=True)
    if expect_transaction is not None and not res.get("found"):
        raise RuntimeError("Recovery journal disappeared before cleanup; refusing to treat recovery as complete")
    if res.get("found") and (not res.get("complete") or journal_exists(path)):
        raise RuntimeError("Recovery incomplete; journal retained at %s: %s" % (path, "; ".join(res.get("errors", []))))
    return res


def _watchdog_main(fd, path, lock_file, transaction, sysfs_dir, arcstats, default_lock):
    global ARC_SYSFS_DIR, ARCSTATS_PATH, DEFAULT_LOCK_FILE
    ARC_SYSFS_DIR = Path(sysfs_dir)
    ARCSTATS_PATH = Path(arcstats)
    DEFAULT_LOCK_FILE = Path(default_lock)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)
    os.write(1, b"R")
    try:
        data = os.read(fd, 1)
    finally:
        os.close(fd)
    if data == b"D":
        return 0
    # Parent terminated unexpectedly. Its lock is released by the OS.
    for attempt in range(3):
        try:
            with tuner_locks(Path(lock_file)):
                state = read_recovery_journal(Path(path))
                if state is None or state.get("transaction") != transaction:
                    return 0
                res = recover_from_journal(Path(path), execute=True)
                if res.get("complete"):
                    return 0
        except Exception as exc:
            print("Warning: watchdog recovery failed: %s" % exc, file=sys.stderr)
        time.sleep(1)
    return 1


def start_recovery_watchdog(path, lock_file, state):
    rfd, wfd = os.pipe()
    boot = (
        "import sys; sys.path.insert(0, sys.argv.pop(1)); import ks_zfs_tuner as t; "
        "a=sys.argv[1:]; raise SystemExit(t._watchdog_main(int(a[0]), *a[1:]))"
    )
    args = [sys.executable, "-c", boot, str(Path(__file__).resolve().parent),
            str(rfd), str(Path(path).absolute()), str(Path(lock_file).absolute()),
            state["transaction"], str(ARC_SYSFS_DIR), str(ARCSTATS_PATH), str(DEFAULT_LOCK_FILE)]
    try:
        proc = subprocess.Popen(args, pass_fds=(rfd,), stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, start_new_session=True)
    except Exception:
        os.close(rfd)
        os.close(wfd)
        raise
    os.close(rfd)
    import select
    ready, _, _ = select.select([proc.stdout], [], [], 10)
    msg = proc.stdout.read(1) if ready else b""
    proc.stdout.close()
    if msg != b"R":
        proc.kill()
        proc.wait()
        os.close(wfd)
        raise RuntimeError("Could not start recovery watchdog; refusing to change ARC settings")
    return proc, wfd


def release_recovery_watchdog(wd):
    """Close the watchdog pipe without disarming it, so it retries recovery after this process exits."""
    if not wd:
        return
    proc, fd = wd
    try:
        os.close(fd)
    except OSError:
        pass


def stop_recovery_watchdog(wd):
    if not wd:
        return
    proc, fd = wd
    try:
        os.write(fd, b"D")
    except OSError:
        pass
    finally:
        os.close(fd)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


class TunerInterrupted(BaseException):
    def __init__(self, signum):
        self.signum = signum
        super().__init__(128 + signum)


def _install_crash_handlers(path):
    prev = {}
    fired = [False]

    def handler(signum, frame):
        if not fired[0]:
            fired[0] = True
            raise TunerInterrupted(signum)

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            prev[sig] = signal.signal(sig, handler)
        except (ValueError, OSError):
            pass
    return prev


def _defer_cleanup_signals(handlers):
    for sig in handlers:
        try:
            signal.signal(sig, signal.SIG_IGN)
        except (ValueError, OSError):
            pass


def _restore_crash_handlers(prev):
    for sig, h in prev.items():
        try:
            signal.signal(sig, h)
        except (ValueError, OSError):
            pass


def _pool_props(pool):
    out = {}
    for prop in ("compression", "recordsize", "atime"):
        rc, val, _ = run_cmd(["zfs", "get", "-H", "-o", "value", prop, pool])
        if rc == 0:
            out[prop] = val.strip()
    return out


def _mount_info(path):
    p = str(Path(path).resolve())
    best = None
    for line in Path("/proc/self/mountinfo").read_text(encoding="utf-8").splitlines():
        left, sep, right = line.partition(" - ")
        if not sep:
            continue
        a, b = left.split(), right.split()
        mp = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), a[4])
        if p == mp or mp == "/" or p.startswith(mp.rstrip("/") + "/"):
            if best is None or len(mp) >= len(best[0]):
                best = (mp, b[0], b[1])
    if best is None:
        raise RuntimeError("Cannot determine filesystem for %s" % path)
    return best


def check_scratch_storage(directory, protected_datasets=(), min_free_bytes: Optional[int] = None):
    directory = Path(directory).absolute()
    if directory.is_symlink():
        raise RuntimeError("Refusing symlinked scratch directory: %s" % directory)
    existing = directory
    while not existing.exists():
        existing = existing.parent
    mp, fstype, source = _mount_info(existing)
    if fstype == "zfs":
        raise RuntimeError("Scratch storage %s is on ZFS dataset %s; choose --scratch-dir on a non-ZFS filesystem" % (directory, source))
    if min_free_bytes is not None and min_free_bytes > 0:
        stvfs = os.statvfs(existing)
        avail_bytes = stvfs.f_bavail * stvfs.f_frsize
        if avail_bytes < min_free_bytes:
            raise RuntimeError(
                "Insufficient free space in scratch directory %s: %.2f GiB available, need at least %.2f GiB"
                % (directory, avail_bytes / GIB, min_free_bytes / GIB)
            )
    resolved = directory.resolve()
    return resolved


def verify_scratch_mount(ds):
    rc, out, err = run_cmd(["zfs", "get", "-H", "-o", "property,value", "mounted,mountpoint", ds])
    props = dict(line.split("\t", 1) for line in out.splitlines() if "\t" in line)
    expected = "/" + ds
    if rc != 0 or props.get("mounted") != "yes" or props.get("mountpoint") != expected:
        raise RuntimeError("Scratch dataset %s is not mounted at %s" % (ds, expected))
    mp, fstype, source = _mount_info(expected)
    if Path(expected).is_symlink() or mp != expected or fstype != "zfs" or source != ds:
        raise RuntimeError("Filesystem identity mismatch for scratch dataset %s; refusing to write" % ds)
    return Path(expected)


SCRATCH_COPY_REAL = False


def estimate_scratch_free_bytes(dataset_roles, virtual_bytes: int, tune_props: bool = False) -> int:
    """Estimate physical space needed by the sparse scratch image, not its virtual capacity."""
    sizes = []
    file_count = 0
    for info in dataset_roles.values():
        mp = info.get("mountpoint")
        if not mp:
            size = max(0, int(info.get("total_bytes", 0) or 0))
            file_count += max(0, int(info.get("file_count", 0) or 0))
            sizes.append(size)
            continue
        size = 0
        root = Path(mp)
        if SCRATCH_COPY_REAL:
            for src_dir, _dirs, fnames in os.walk(root):
                for fn in fnames:
                    try:
                        st = (Path(src_dir) / fn).lstat()
                    except OSError:
                        continue
                    if stat.S_ISREG(st.st_mode):
                        size += st.st_size
                        file_count += 1
        else:
            inv = _collect_dataset_files(root)

            def length(fp):
                try:
                    st = fp.lstat()
                    return st.st_size if stat.S_ISREG(st.st_mode) else None
                except OSError:
                    return None

            for fp in inv["small"] + inv["large"]:
                n = length(fp)
                if n is not None:
                    size += n
                    file_count += 1
            sql = [n for n in (length(fp) for fp in inv["sqlite"]) if n is not None]
            for n in sql[:2]:
                # SQLite replay writes at least 100 records of roughly 1700 bytes.
                size += max(n, 100 * 1700)
                file_count += 1
        sizes.append(size)
    total = sum(sizes)
    required = 128 * MIB + total + total // 8 + file_count * 4096
    if tune_props and SCRATCH_COPY_REAL:
        largest = max(sizes or [0])
        # One rewritten arm is resident at a time; allow for COW rewrites and metadata.
        required += 128 * MIB + largest + total // 4
    return min(required, virtual_bytes + 128 * MIB)


def create_scratch_replay(dataset_roles, scratch_pool, scratch_dir, journal_path, journal_state, max_scratch_gb=12, tune_props: bool = False):
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", scratch_pool):
        raise RuntimeError("Invalid scratch pool name: %s" % scratch_pool)
    user_pools = {ds.split("/")[0] for ds in dataset_roles}
    if scratch_pool in user_pools or _pool_imported(scratch_pool):
        raise RuntimeError("Scratch pool name %s already exists; refusing to reuse or destroy it" % scratch_pool)
    root_mount = Path("/" + scratch_pool)
    if os.path.lexists(root_mount):
        raise RuntimeError("Scratch mountpoint %s already exists; refusing to reuse it" % root_mount)
    sizes = {ds: int(info.get("total_bytes", 0) or 0) for ds, info in dataset_roles.items()}
    need_gb = int(sum(sizes.values()) / GIB * 1.6) + 2
    if need_gb > max_scratch_gb:
        raise RuntimeError("Replay needs ~%d GiB scratch, above limit %d GiB" % (need_gb, max_scratch_gb))
    check_scratch_storage(scratch_dir, min_free_bytes=estimate_scratch_free_bytes(dataset_roles, need_gb * GIB, tune_props=tune_props))
    scratch_dir = Path(scratch_dir).absolute()
    scratch_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    st = os.lstat(scratch_dir)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o022:
        raise RuntimeError("Scratch directory must be owned by the current user and not writable by others: %s" % scratch_dir)

    token = os.urandom(16).hex()
    img = scratch_dir / ("%s-%s.img" % (scratch_pool, token[:12]))
    fd = os.open(str(img), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        ist = os.fstat(fd)
        sc = {"pool": scratch_pool, "loop_dev": None, "img": str(img), "token": token,
              "image_id": [ist.st_dev, ist.st_ino], "guid": None}
        journal_state.setdefault("scratch_pools", []).append(sc)
        write_recovery_journal(journal_path, journal_state)
        os.ftruncate(fd, need_gb * GIB)
    finally:
        os.close(fd)

    _, out_l, _ = run_cmd(["losetup", "--direct-io=on", "--show", "-f", str(img)], check=True)
    sc["loop_dev"] = out_l.strip()
    write_recovery_journal(journal_path, journal_state)
    user_pool = next(iter(dataset_roles)).split("/")[0]
    uprops = _pool_props(user_pool)
    cmd = ["zpool", "create", "-o", "cachefile=none", "-o", "ashift=12", "-m", "/" + scratch_pool,
           "-O", SCRATCH_MARKER + "=" + token, "-O", "atime=off"]
    for k in ("compression", "recordsize"):
        if uprops.get(k):
            cmd += ["-O", "%s=%s" % (k, uprops[k])]
    cmd += [scratch_pool, sc["loop_dev"]]
    run_cmd(cmd, check=True)
    _, guid, _ = run_cmd(["zpool", "get", "-H", "-o", "value", "guid", scratch_pool], check=True)
    sc["guid"] = guid.strip()
    write_recovery_journal(journal_path, journal_state)
    _require_scratch(sc)

    mapping = {}
    rng = random.Random(4242)
    for i, (ds, info) in enumerate(dataset_roles.items()):
        sds = "%s/d%d" % (scratch_pool, i)
        cmd = ["zfs", "create", "-o", "mountpoint=/" + sds]
        for k, v in _pool_props(ds).items():
            if k in ("compression", "recordsize"):
                cmd += ["-o", "%s=%s" % (k, v)]
        run_cmd(cmd + [sds], check=True)
        mapping[ds] = sds
        root = verify_scratch_mount(sds)
        mp = info.get("mountpoint")
        inv = _collect_dataset_files(Path(mp)) if mp else {"small": [], "large": [], "sqlite": []}

        def sizes_of(lst):
            out = []
            for fp in lst:
                try:
                    st = fp.lstat()
                    if stat.S_ISREG(st.st_mode):
                        out.append(st.st_size)
                except OSError:
                    pass
            return out

        if SCRATCH_COPY_REAL and mp:
            # Copy the dataset's real file contents (read-only on the source) preserving relative paths.
            src_root = Path(mp)
            for src_dir, _dirs, fnames in os.walk(src_root):
                for fn in fnames:
                    sp = Path(src_dir) / fn
                    try:
                        st = sp.lstat()
                    except OSError:
                        continue
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    dst = root / sp.relative_to(src_root)
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    with open(sp, "rb") as fi, open(dst, "xb") as fo:
                        while True:
                            chunk = fi.read(4 * MIB)
                            if not chunk:
                                break
                            fo.write(chunk)
            continue
        for j, sz in enumerate(sizes_of(inv["small"])):
            sub = root / ("s%03d" % (j // 500))
            sub.mkdir(exist_ok=True)
            data = os.urandom(sz) if (sz and rng.random() < 0.5) else (b"keelstate replay text line\n" * (sz // 27 + 1))[:sz]
            with open(sub / ("f%06d" % j), "xb") as f:
                f.write(data)
        (root / "l").mkdir(exist_ok=True)
        for j, sz in enumerate(sizes_of(inv["large"])):
            with open(root / "l" / ("b%05d.bin" % j), "xb") as f:
                left = sz
                while left > 0:
                    n = min(left, 4 * MIB)
                    f.write(os.urandom(n))
                    left -= n
        sql = sizes_of(inv["sqlite"])
        if sql:
            (root / "db").mkdir(exist_ok=True)
            for j, sz in enumerate(sql[:2]):
                conn = sqlite3.connect(str(root / "db" / ("r%d.sqlite" % j)))
                try:
                    conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, k TEXT, payload BLOB)")
                    blob = os.urandom(1500)
                    conn.executemany("INSERT INTO kv VALUES (?, ?, ?)",
                                     ((k, "k%d" % k, blob) for k in range(1, max(100, sz // 1700) + 1)))
                    conn.commit()
                finally:
                    conn.close()
    run_cmd(["sync"])
    sc["mapping"] = mapping
    return dict(sc, size_gb=need_gb, user_pool_props=uprops)


def run_auto_verify_pipeline(
    datasets: List[str],
    explicit_roles: Optional[Dict[str, str]] = None,
    host_role: Optional[str] = None,
    other_workloads_gb: Optional[float] = None,
    time_budget_sec: int = 240,
    verify_pairs: int = 6,
    observe_sec: float = 10.0,
    allow_profile_roles: bool = False,
    shared_dir: Optional[Path] = None,
    allow_pool_export: bool = False,
    lock_file: Path = DEFAULT_LOCK_FILE,
    max_cold_regression_pct: float = 15.0,
    scratch_pool: str = "ks_arc_replay",
    scratch_dir: Path = Path("/var/tmp/ks_zfs_scratch"),
    journal_path: Path = RECOVERY_JOURNAL,
    aa_pairs: int = 4,
    max_aa_noise_pct: float = 8.0,
    in_place_lab: bool = False,
    allow_global_arc_change: bool = False,
    scratch_copy_real: bool = False,
    tune_props: bool = False,
    props_throughput_tradeoff_pct: float = 3.0,
    scratch_throttle_mb_s: Optional[float] = None,
) -> Dict[str, Any]:
    """End-to-end unattended auto-tuner: probe -> classify -> generate candidates -> paired verify (with cold cost) -> verified changes only."""
    t_start = time.monotonic()
    deadline = t_start + max(20, time_budget_sec)
    journal_path = Path(journal_path)
    if in_place_lab or allow_pool_export:
        raise RuntimeError("In-place benchmarking and exporting user pools are disabled; auto uses only a scratch replay pool")
    if not datasets:
        raise ValueError("auto requires at least one dataset")
    if verify_pairs < 1:
        raise ValueError("verify_pairs must be >= 1")
    if journal_exists(journal_path) or (journal_path == RECOVERY_JOURNAL and journal_exists(LEGACY_RECOVERY_JOURNAL)):
        with tuner_locks(lock_file):
            recover_or_raise(journal_path)

    probe = probe_host()
    cur_c_max = int((probe.get("arcstats_snapshot") or probe.get("arcstats") or {}).get("c_max", 0) or (probe["memory"]["total_bytes"] // 2))
    # Observe real access BEFORE any profiling reads (profiling would pollute objset counters).
    observed = observe_dataset_access(datasets, observe_sec) if observe_sec > 0 else None
    dataset_roles = classify_datasets(
        datasets=datasets,
        explicit_roles=explicit_roles,
        effective_arc_max_bytes=cur_c_max,
        observed=observed,
        allow_profile_roles=allow_profile_roles,
        metadata_only=True,
    )
    for ds, info in dataset_roles.items():
        sp = dataset_space_bytes(ds)
        info["compressed_bytes"] = sp["used"]
        info["logical_bytes"] = sp["logicalused"]
    read_profile = observed_read_profile(observed, dataset_roles)
    global HOT_READ_CHUNK_BYTES
    saved_chunk = HOT_READ_CHUNK_BYTES
    avg_hot = read_profile.get("avg_hot_read_bytes")
    if avg_hot and avg_hot > 0:
        HOT_READ_CHUNK_BYTES = int(min(1 * MIB, max(4096, 1 << (int(avg_hot) - 1).bit_length())))
    guest_mem = detect_promised_guest_memory_bytes()
    candidates_all = generate_candidate_policies(
        probe=probe,
        dataset_roles=dataset_roles,
        host_role=host_role,
        other_workloads_gb=other_workloads_gb,
        promised_guest_bytes=int(guest_mem.get("promised_bytes", 0)),
    )
    skipped_global = []
    candidates = []
    for c in candidates_all:
        if c.get("global_arc_params") and not allow_global_arc_change:
            skipped_global.append(c["name"])
        else:
            candidates.append(c)

    hot_ds = [ds for ds, info in dataset_roles.items() if info["role"] == "hot"]
    cold_ds = [ds for ds, info in dataset_roles.items() if info["role"] == "cold"]
    # Unknown datasets are measured as part of the hot workload but never treated as cold.
    unknown_ds = [ds for ds, info in dataset_roles.items() if info["role"] == "unknown"]
    target_hot = (hot_ds + unknown_ds) if (hot_ds or unknown_ds) else list(datasets)

    # Build file inventories once (read-only)
    hot_inv: Dict[str, List[Path]] = {"small": [], "large": [], "sqlite": []}
    for ds in target_hot:
        mp = dataset_roles[ds].get("mountpoint")
        if mp:
            inv = _collect_dataset_files(Path(mp))
            for k in hot_inv:
                hot_inv[k].extend(inv[k])

    cold_files: List[Path] = []
    for ds in cold_ds:
        mp = dataset_roles[ds].get("mountpoint")
        if mp:
            inv = _collect_dataset_files(Path(mp))
            cold_files.extend(inv["large"] + inv["small"])
    # Unknown role: if the listing suggests large sequential content, still replay a scan as
    # interference (never applies a cold-only policy to it), so hot-set eviction is exercised.
    interference_unknown = []
    for ds in unknown_ds:
        info = dataset_roles[ds]
        if info.get("listing_hint") == "cold" or int(info.get("mean_file_size_bytes", 0)) >= 1 * MIB:
            mp = info.get("mountpoint")
            if mp:
                inv = _collect_dataset_files(Path(mp))
                cold_files.extend(inv["large"] + inv["small"])
                interference_unknown.append(ds)
    cold_files.sort()

    pool_name = datasets[0].split("/")[0] if datasets else None
    scratch: Optional[Dict[str, Any]] = None
    aa_result: Optional[Dict[str, Any]] = None
    throttle_cg = None
    global SCRATCH_COPY_REAL
    SCRATCH_COPY_REAL = bool(scratch_copy_real)
    scratch_compressed: Optional[int] = None
    scratch_space: Dict[str, Any] = {}
    scratch_backing: Optional[str] = None
    backing_rotational: Optional[bool] = None

    candidate_results: List[Dict[str, Any]] = []
    props_tuning: Dict[str, Any] = {"measured": False, "reason": "not reached"}
    with tuner_locks(lock_file):
        recovery_before = recover_or_raise(journal_path)
        # Capture original host & dataset state INSIDE lock so concurrent runs cannot pollute rollback state
        tracked_sysfs = ["zfs_arc_max", "zfs_arc_min", "zfs_arc_meta_balance", "zfs_arc_dnode_limit_percent"]
        orig_sysfs: Dict[str, str] = {}
        for k in tracked_sysfs:
            v = read_sysfs_param(k)
            if v is not None:
                orig_sysfs[k] = v
        orig_arcstats = read_arcstats()

        orig_ds_props: Dict[str, Dict[str, Dict[str, str]]] = {}
        for ds in datasets:
            orig_ds_props[ds] = {}
            for prop in ("primarycache", "prefetch"):
                rc, out, err = run_cmd(["zfs", "get", "-H", "-o", "value,source", prop, ds])
                if rc != 0 or "\t" not in out:
                    if prop == "prefetch" and not probe.get("zfs_version", {}).get("supports_prefetch_prop", True):
                        continue
                    raise RuntimeError(f"Failed to read {prop} on {ds} before verification: {err.strip()}")
                val, src_kind = out.strip().split("\t", 1)
                orig_ds_props[ds][prop] = {"value": val, "source": src_kind}

        baseline_global = {
            "zfs_arc_max": int(orig_arcstats.get("c_max", cur_c_max)),
            "zfs_arc_min": int(orig_arcstats.get("c_min", 256 * MIB)),
            "zfs_arc_meta_balance": int(orig_sysfs.get("zfs_arc_meta_balance", "500") or 500),
            "zfs_arc_dnode_limit_percent": int(orig_sysfs.get("zfs_arc_dnode_limit_percent", "10") or 10),
        }
        baseline_ds_props = {
            ds: {p: meta["value"] for p, meta in pmap.items()}
            for ds, pmap in orig_ds_props.items()
        }

        journal_state: Dict[str, Any] = new_recovery_state(orig_sysfs)
        watchdog = None
        write_recovery_journal(journal_path, journal_state)
        prev_handlers = _install_crash_handlers(journal_path)

        try:
            watchdog = start_recovery_watchdog(journal_path, lock_file, journal_state)
            throttle_cg = None
            bench_map = {ds: ds for ds in datasets}
            if not in_place_lab:
                scratch = create_scratch_replay(dataset_roles, scratch_pool, scratch_dir, journal_path, journal_state, tune_props=tune_props)
                bench_map = scratch["mapping"]
                for cand in candidates:
                    cand["dataset_props_user"] = cand["dataset_props"]
                    cand["dataset_props"] = {bench_map[ds]: p for ds, p in cand["dataset_props"].items() if ds in bench_map}
                hot_inv = {"small": [], "large": [], "sqlite": []}
                for ds in target_hot:
                    inv = _collect_dataset_files(Path("/" + bench_map[ds]))
                    for k in hot_inv:
                        hot_inv[k].extend(inv[k])
                cold_files = []
                for ds in cold_ds + interference_unknown:
                    inv = _collect_dataset_files(Path("/" + bench_map[ds]))
                    cold_files.extend(inv["large"] + inv["small"])
                cold_files.sort()
                baseline_ds_props = {bench_map[ds]: dict(p) for ds, p in baseline_ds_props.items()}
                pool_name = scratch_pool
                throttle_cg = setup_scratch_throttle(scratch, scratch_throttle_mb_s)
                scratch_space = {sds: dataset_space_bytes(sds) for sds in bench_map.values()}
                scratch_compressed = sum(v["used"] or 0 for v in scratch_space.values()) or None
                scratch_backing = loop_backing_file(scratch.get("loop_dev"))
                backing_rotational = backing_is_rotational(scratch_backing or scratch.get("img"))

            aa_rows: List[Dict[str, Any]] = []
            for pair_idx in range(1, aa_pairs + 1):
                if time.monotonic() >= deadline:
                    break
                for arm in (("baseline", "aa") if pair_idx % 2 else ("aa", "baseline")):
                    flush_owned_scratch(scratch)
                    _apply_live_arm(baseline_global, baseline_ds_props)
                    _prepare_arm(hot_inv, bool(cold_files), seed=500 + pair_idx)
                    cold_tp, cold_sec, cold_b = _measure_cold_scan(cold_files) if cold_files else (0.0, 0.0, 0)
                    hm = _measure_hot_workload(hot_inv, seed=900 + pair_idx)
                    row = {"pair": pair_idx, "arm": arm, **hm}
                    if cold_files:
                        row["cold_throughput_mb_s"] = cold_tp
                    aa_rows.append(row)
            # Extend A/A calibration within budget while throughput noise is high, up to 8 pairs.
            aa_done = aa_pairs
            while aa_done < 8 and time.monotonic() < t_start + 0.45 * (deadline - t_start):
                cur = summarize_aa(aa_rows, max_aa_noise_pct)
                sd = cur.get("throughput_sd_pct")
                if sd is not None and sd <= 4.0 and cur.get("pairs", 0) >= 3:
                    break
                aa_done += 1
                for arm in (("baseline", "aa") if aa_done % 2 else ("aa", "baseline")):
                    flush_owned_scratch(scratch)
                    _apply_live_arm(baseline_global, baseline_ds_props)
                    _prepare_arm(hot_inv, bool(cold_files), seed=500 + aa_done)
                    cold_tp, cold_sec, cold_b = _measure_cold_scan(cold_files) if cold_files else (0.0, 0.0, 0)
                    hm = _measure_hot_workload(hot_inv, seed=900 + aa_done)
                    row = {"pair": aa_done, "arm": arm, **hm}
                    if cold_files:
                        row["cold_throughput_mb_s"] = cold_tp
                    aa_rows.append(row)
            aa_result = summarize_aa(aa_rows, max_aa_noise_pct)

            for c_idx, cand in enumerate(candidates):
                if time.monotonic() >= deadline:
                    break
                rows: List[Dict[str, Any]] = []
                cand_global = dict(baseline_global)
                cand_global.update(cand["global_arc_params"])
                cand_ds_props = {ds: dict(pmap) for ds, pmap in baseline_ds_props.items()}
                for ds, pmap in cand["dataset_props"].items():
                    cand_ds_props.setdefault(ds, {}).update(pmap)

                pair_idx = 0
                target_pairs = verify_pairs
                while pair_idx < target_pairs:
                    if time.monotonic() >= deadline:
                        break
                    pair_idx += 1
                    order = ["baseline", cand["name"]] if (pair_idx % 2 == 1) else [cand["name"], "baseline"]
                    for arm in order:
                        flush_owned_scratch(scratch)

                        if arm == "baseline":
                            _apply_live_arm(baseline_global, baseline_ds_props)
                        else:
                            _apply_live_arm(cand_global, cand_ds_props)

                        _prepare_arm(hot_inv, bool(cold_files), seed=500 + pair_idx)

                        # Cold sequential scan (if cold datasets exist) — measures BOTH interference AND cold cost!
                        cold_tp, cold_sec, cold_b = _measure_cold_scan(cold_files) if cold_files else (0.0, 0.0, 0)

                        # Measure hot workload
                        before_arc = read_arcstats()
                        before_dev = read_vdev_bytes_read(scratch["pool"])
                        hm = _measure_hot_workload(hot_inv, seed=900 + pair_idx)
                        after_dev = read_vdev_bytes_read(scratch["pool"])
                        after_arc = read_arcstats()
                        ad = arcstats_delta(before_arc, after_arc)
                        used_mb = sum((_zfs_dataset_used_mb(ds) or 0.0) for ds in bench_map.values())

                        row: Dict[str, Any] = {
                            "pair": pair_idx,
                            "arm": arm,
                            "dataset_used_mb": round(used_mb, 2),
                            "vdev_read_bytes": (after_dev - before_dev) if (before_dev is not None and after_dev is not None) else None,
                            **hm,
                            **ad,
                        }
                        if cold_files:
                            row["cold_throughput_mb_s"] = cold_tp
                            row["cold_elapsed_sec"] = cold_sec
                            row["cold_bytes_scanned"] = cold_b
                            if cold_b == 0:
                                row["cold_scan_failed"] = True
                        rows.append(row)
                    # Extend pairs within budget when throughput is positive but not yet clearly above noise.
                    if pair_idx >= target_pairs and target_pairs < 12 and time.monotonic() < deadline - 20:
                        try:
                            pv = apply_primary_metric(verify_ab_results({"rows": rows}, baseline_arm="baseline", candidate_arm=cand["name"],
                                                                        max_cold_regression_pct=max_cold_regression_pct), aa_result)
                            if pv.get("verdict") == "NO_CHANGE" and float(pv.get("median_paired_throughput_gain_pct") or 0) > 0:
                                target_pairs += 2
                        except ValueError:
                            pass

                try:
                    verdict = verify_ab_results(
                        {"rows": rows},
                        baseline_arm="baseline",
                        candidate_arm=cand["name"],
                        max_cold_regression_pct=max_cold_regression_pct,
                    )
                except ValueError as exc:
                    if time.monotonic() < deadline:
                        raise
                    verdict = {
                        "verdict": "TIME_BUDGET_EXHAUSTED",
                        "reason": "Time budget expired before completing a matched pair (%s)." % exc,
                        "pairs": 0,
                    }
                else:
                    pressure = assess_arc_pressure(rows, "baseline", cand, scratch_compressed, int(baseline_global["zfs_arc_max"]))
                    if verdict.get("verdict") == "RECOMMEND_APPLY" and not pressure["trusted"]:
                        verdict = {**verdict, "verdict": "INCONCLUSIVE_NO_ARC_PRESSURE",
                                   "reason": "Benchmark did not demonstrate ARC pressure (%s). " % "; ".join(pressure["reasons"]) + verdict.get("reason", "")}
                    elif verdict.get("verdict") != "RECOMMEND_APPLY" and not pressure["trusted"] and "zfs_arc_max" in cand.get("global_arc_params", {}):
                        verdict = {**verdict, "verdict": "INCONCLUSIVE_NO_ARC_PRESSURE",
                                   "reason": "No change cannot be trusted: benchmark did not demonstrate ARC pressure (%s). " % "; ".join(pressure["reasons"]) + verdict.get("reason", "")}
                    verdict["arc_pressure"] = pressure
                    if any(r.get("cold_scan_failed") for r in rows):
                        verdict = {**verdict, "verdict": "INVALID_COLD_SCAN",
                                   "reason": "Cold interference scan read 0 bytes in at least one run; candidate not verified. " + verdict.get("reason", "")}
                    verdict = apply_primary_metric(verdict, aa_result, max_cold_regression_pct=max_cold_regression_pct)
                candidate_results.append({
                    "candidate": cand,
                    "verify": verdict,
                    "rows": rows,
                })
            props_tuning = {"measured": False, "reason": "disabled"}
            if tune_props and scratch is not None:
                try:
                    arc_meas = None
                    pre_winners = [c for c in candidate_results if c["verify"]["verdict"] == "RECOMMEND_APPLY"]
                    if pre_winners:
                        gp = max(pre_winners, key=lambda c: c["verify"].get("median_paired_throughput_gain_pct") or 0)["candidate"].get("global_arc_params") or {}
                        if "zfs_arc_max" in gp:
                            arc_meas = {"zfs_arc_max": gp["zfs_arc_max"], "zfs_arc_min": gp.get("zfs_arc_min", baseline_global["zfs_arc_min"])}
                    props_tuning = measure_props_candidates(scratch, bench_map, dataset_roles, baseline_ds_props, shared_dir, deadline, aa_result,
                                                             throughput_tradeoff_pct=props_throughput_tradeoff_pct, arc_for_measurement=arc_meas)
                    props_tuning["arc_choice"] = "recommended zfs_arc_max" if arc_meas else "current ARC (no ARC change recommended)"
                except Exception as exc:
                    props_tuning = {"measured": False, "reason": "property candidate measurement failed: %s" % exc}
        finally:
            _defer_cleanup_signals(prev_handlers)
            cleanup_error = None
            recovered = False
            try:
                clear_scratch_throttle(throttle_cg)
                recover_or_raise(journal_path, expect_transaction=journal_state.get("transaction"))
                recovered = True
            except Exception as exc:
                cleanup_error = exc
            finally:
                try:
                    if recovered:
                        stop_recovery_watchdog(watchdog)
                    else:
                        release_recovery_watchdog(watchdog)
                finally:
                    _restore_crash_handlers(prev_handlers)
            HOT_READ_CHUNK_BYTES = saved_chunk
            if cleanup_error is not None:
                raise RuntimeError(str(cleanup_error)) from cleanup_error

    # Choose best verified winner (or NO_CHANGE)
    winners = [c for c in candidate_results if c["verify"]["verdict"] == "RECOMMEND_APPLY"]
    # A/A noise no longer blocks by itself: each candidate must beat the measured noise floor.
    noise_block = False
    if winners:
        best = max(
            winners,
            key=lambda c: (
                c["verify"]["median_paired_throughput_gain_pct"]
                + 0.5 * c["verify"]["median_paired_p95_gain_pct"]
                + 0.5 * c["verify"]["median_paired_space_gain_pct"]
            ),
        )
        chosen = best["candidate"]
        verified_global = dict(chosen["global_arc_params"])
        verified_ds = {ds: dict(pmap) for ds, pmap in chosen.get("dataset_props_user", chosen["dataset_props"]).items() if pmap}
        final_verification = best["verify"]
        chosen_name = chosen["name"]
    else:
        verified_global = {}
        verified_ds = {}
        final_verification = candidate_results[0]["verify"] if candidate_results else {
            "verdict": "NO_CHANGE",
            "reason": "No candidates evaluated.",
        }
        if not candidate_results and skipped_global:
            final_verification = {"verdict": "GLOBAL_ARC_CHANGE_NOT_ALLOWED",
                                  "reason": "Candidates %s change global ARC settings; rerun with --allow-global-arc-change to benchmark them on the scratch pool." % ", ".join(skipped_global)}
        inconclusive = [c for c in candidate_results if c["verify"]["verdict"] == "INCONCLUSIVE_NO_ARC_PRESSURE"]
        if not winners and inconclusive and not noise_block:
            final_verification = {**inconclusive[0]["verify"]}
        chosen_name = None

    props_verified = {}
    for ds, info in (props_tuning.get("datasets") or {}).items():
        if isinstance(info, dict) and info.get("choice"):
            props_verified[ds] = dict(info["choice"])
    if props_verified:
        for ds, pr in props_verified.items():
            verified_ds.setdefault(ds, {}).update(pr)
        if not chosen_name:
            final_verification = {**final_verification, "verdict": "RECOMMEND_APPLY",
                                  "reason": "Property candidates measured on rewritten scratch copies recommend %s (new writes only). ARC/cache verdict: %s" % (props_verified, final_verification.get("verdict"))}
            chosen_name = "props_candidates"

    return {
        "props_tuning": props_tuning,
        "schema_version": "2.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_sec": round(time.monotonic() - t_start, 2),
        "time_budget_sec": time_budget_sec,
        "dataset_roles": dataset_roles,
        "safety": {
            "benchmark_location": "scratch_replay" if scratch is not None else "in_place_lab",
            "user_data_access": "metadata only (objset kstats and stat); benchmark I/O runs on a scratch pool created by this run",
            "scratch": {k: scratch[k] for k in ("pool", "mapping", "size_gb", "user_pool_props")} if scratch else None,
            "recovery_journal": str(journal_path),
            "recovered_previous_crash": recovery_before,
            "user_pool_exported": False if scratch is not None else bool(allow_pool_export and in_place_lab),
            "global_arc_change_allowed": bool(allow_global_arc_change),
            "skipped_candidates_needing_global_arc_change": skipped_global,
        },
        "working_set": {
            "user_compressed_bytes": sum(int(i.get("compressed_bytes") or 0) for i in dataset_roles.values()),
            "user_logical_bytes": sum(int(i.get("logical_bytes") or 0) for i in dataset_roles.values()),
            "scratch_compressed_bytes": scratch_compressed,
            "scratch_space": scratch_space,
            "baseline_arc_max_bytes": int(baseline_global["zfs_arc_max"]),
        },
        "workload_shape": {
            "observed": read_profile,
            "hot_read_chunk_bytes": HOT_READ_CHUNK_BYTES,
        },
        "scratch_backing": {
            "loop_dev": scratch.get("loop_dev") if scratch else None,
            "backing_file": scratch_backing,
            "backing_rotational": backing_rotational,
            "throttle_mb_s": scratch_throttle_mb_s,
            "note": "loop direct-io bypasses the guest page cache only; the hypervisor or storage host may still cache reads",
        },
        "aa_calibration": aa_result,
        "access_observation": observed,
        "interference_scan_from_unknown_datasets": interference_unknown,
        "promised_guest_memory": {
            "promised_gib": round(int(guest_mem.get("promised_bytes", 0)) / GIB, 2),
            "guests": guest_mem.get("guests", []),
        },
        "property_recommendations_new_writes_only": recommend_new_write_props(dataset_roles, shared_dir),
        "verification": {
            "chosen_policy": chosen_name,
            **final_verification,
            "all_candidates": [
                {"name": c["candidate"]["name"], "description": c["candidate"]["description"], "verify": c["verify"]}
                for c in candidate_results
            ],
        },
        "verified_changes": {
            "global_arc_params": verified_global,
            "dataset_props": verified_ds,
        },
        "global_arc_params": verified_global,
        "dataset_profiles": {},
        "modprobe_zfs_conf": render_modprobe_conf(verified_global) if verified_global else "# No verified global ARC changes required.\n",
        "candidate_runs": candidate_results,
    }


PROPS_CANDIDATE_SETS = (
    {"compression": "lz4", "recordsize": "128K"},
    {"compression": "zstd-1", "recordsize": "128K"},
    {"compression": "zstd-3", "recordsize": "128K"},
    {"compression": "zstd-1", "recordsize": "32K"},
    {"compression": "zstd-1", "recordsize": "16K"},
)


def _rewrite_tree(root: Path) -> int:
    n = 0
    for d, _dirs, files in os.walk(root):
        for fn in files:
            fp = Path(d) / fn
            try:
                if not stat.S_ISREG(fp.lstat().st_mode):
                    continue
                tmp = fp.with_name(fp.name + ".ksrw")
                with open(fp, "rb") as fi, open(tmp, "wb") as fo:
                    while True:
                        chunk = fi.read(4 * MIB)
                        if not chunk:
                            break
                        fo.write(chunk)
                os.replace(tmp, fp)
                n += 1
            except OSError:
                pass
    subprocess.run(["sync"], check=False, timeout=60)
    return n


def _ds_used_bytes(ds: str) -> Optional[int]:
    rc, out, _ = run_cmd(["zfs", "get", "-Hp", "-o", "value", "used", ds])
    try:
        return int(out.strip()) if rc == 0 else None
    except ValueError:
        return None


def _copy_tree_fresh(src_root: Path, dst_root: Path) -> int:
    n = 0
    for d, _dirs, files in os.walk(src_root):
        rel = Path(d).relative_to(src_root)
        (dst_root / rel).mkdir(parents=True, exist_ok=True)
        for fn in files:
            sp = Path(d) / fn
            try:
                if not stat.S_ISREG(sp.lstat().st_mode):
                    continue
                with open(sp, "rb") as fi, open(dst_root / rel / fn, "xb") as fo:
                    while True:
                        chunk = fi.read(4 * MIB)
                        if not chunk:
                            break
                        fo.write(chunk)
                n += 1
            except OSError:
                pass
    return n


def _wait_pool_idle(pool: str, timeout: float = 30.0) -> None:
    """Wait until background freeing (if reported) settles; always sync."""
    subprocess.run(["sync"], check=False, timeout=60)
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        rc, out, _ = run_cmd(["zpool", "get", "-Hp", "-o", "value", "freeing", pool], check=False)
        try:
            if rc != 0 or int(out.strip()) == 0:
                break
        except ValueError:
            break
        time.sleep(0.5)
    subprocess.run(["sync"], check=False, timeout=60)


def _mixed_rw_workload(inv, root: Path, seed: int, passes: int = 4) -> Dict[str, Any]:
    """Mixed read/write: hot reads plus rewriting a deterministic subset of small files (new writes take the dataset properties)."""
    rng = random.Random(seed)
    small = list(inv.get("small") or [])
    lat = []
    written = 0
    read_bytes = 0
    t0 = time.perf_counter()
    for _ in range(passes):
        hm = _measure_hot_workload(inv, seed=rng.randrange(1 << 30))
        read_bytes += hm["bytes_read"]
        if small:
            pick = rng.sample(small, min(200, len(small)))
            for fp in pick:
                try:
                    data = fp.read_bytes()
                    ts = time.perf_counter()
                    tmp = fp.with_name(fp.name + ".ksw")
                    with open(tmp, "wb") as fo:
                        fo.write(data)
                    os.replace(tmp, fp)
                    lat.append((time.perf_counter() - ts) * 1e6)
                    written += len(data)
                except OSError:
                    pass
    subprocess.run(["sync"], check=False, timeout=60)
    elapsed = max(1e-6, time.perf_counter() - t0)
    return {"elapsed_sec": round(elapsed, 3), "bytes_read": read_bytes, "bytes_written": written,
            "throughput_mb_s": round(((read_bytes + written) / MIB) / elapsed, 2),
            "write_p95_us": round(percentile(lat, 95), 1) if lat else None}


def _ensure_props_arm_space(scratch, info) -> bool:
    """Reclaim freed scratch blocks when backing space is low; refuse an arm that cannot fit."""
    img = scratch.get("img")
    if not img:
        return True
    backing = Path(img).parent
    if not backing.exists():
        return True

    def free_bytes():
        st = os.statvfs(backing)
        return st.f_bavail * st.f_frsize

    size = max(0, int(info.get("total_bytes", 0) or 0))
    # The arm copies the dataset, then rewrites up to 200 small files per pass.
    # Mixed workload writes a temporary file before replacing the original.
    rewrite_bound = min(size, 200 * 256 * 1024) * 2
    required = 64 * MIB + size + size // 8 + rewrite_bound
    if free_bytes() >= required:
        return True
    _require_scratch(scratch)
    try:
        run_cmd(["zpool", "trim", "-w", scratch["pool"]], check=False, timeout=60)
    except subprocess.TimeoutExpired:
        run_cmd(["zpool", "trim", "-c", scratch["pool"]], check=False, timeout=15)
    return free_bytes() >= required


def measure_props_candidates(scratch, bench_map, dataset_roles, baseline_ds_props, shared_dir, deadline, aa_result, pairs=4,
                            throughput_tradeoff_pct=3.0, arc_for_measurement=None, read_passes=24):
    """Measure recordsize/compression candidates with one arm resident at a time.

    Each arm (baseline, built-in A/A with baseline properties, candidates) is created fresh, measured, then destroyed
    before the next arm is created, so arms never share the pool or ARC. Order is balanced across pairs.
    Read and mixed read/write workloads are reported separately."""
    global HOT_FIXED_PASSES
    out: Dict[str, Any] = {"measured": False, "note": "recordsize/compression affect new writes only; existing blocks change only after rewrite",
                           "throughput_tradeoff_pct": throughput_tradeoff_pct, "datasets": {}}
    if not SCRATCH_COPY_REAL:
        out["reason"] = "requires --scratch-copy-real; synthetic scratch content does not represent real compressibility"
        return out
    _require_scratch(scratch)
    pool = scratch["pool"]
    floors = aa_noise_floors(aa_result)
    nf = floors["throughput_noise_floor_pct"]
    schema = {}
    try:
        schema = _load_props_schema(shared_dir)
    except (OSError, json.JSONDecodeError):
        schema = {}
    cands = [dict(c) for c in PROPS_CANDIDATE_SETS]
    for cls in ("workspace", "sqlite", "archive"):
        pr = schema.get(cls)
        if isinstance(pr, dict) and pr.get("compression") and pr.get("recordsize"):
            c = {"compression": str(pr["compression"]), "recordsize": str(pr["recordsize"])}
            if c not in cands:
                cands.append(c)
    saved_passes = HOT_FIXED_PASSES
    saved_sysfs = {}
    sysfs = ARC_SYSFS_DIR
    try:
        HOT_FIXED_PASSES = max(saved_passes, int(read_passes))
        if arc_for_measurement:
            for k in ("zfs_arc_min", "zfs_arc_max"):
                pth = sysfs / k
                if pth.exists():
                    saved_sysfs[k] = pth.read_text().strip()
            order = ["zfs_arc_max", "zfs_arc_min"]
            for k in order:
                if k in arc_for_measurement and (sysfs / k).exists():
                    (sysfs / k).write_text("%d\n" % int(arc_for_measurement[k]))
        out["arc_during_measurement"] = {k: (sysfs / k).read_text().strip() for k in ("zfs_arc_max", "zfs_arc_min") if (sysfs / k).exists()}
        out["read_passes"] = HOT_FIXED_PASSES
        for user_ds, sds in bench_map.items():
            if time.monotonic() >= deadline:
                out["reason"] = "time budget exhausted before property candidates"
                break
            rc, o, _ = run_cmd(["zfs", "get", "-H", "-o", "value", "compression,recordsize", sds])
            vals = o.split()
            base_props = {"compression": vals[0] if len(vals) > 0 else "lz4", "recordsize": vals[1] if len(vals) > 1 else "128K"}
            arms = [("baseline", base_props), ("aa", dict(base_props))]
            arms += [("c%d" % i, c) for i, c in enumerate(cands) if c != base_props]
            props_of = dict(arms)
            names = [n for n, _ in arms]
            res = {n: {"used": [], "read": [], "mixed": [], "mixed_write_p95": [], "pos": []} for n in names}
            errors = []
            done_pairs = 0
            sequences = []
            low_disk = False
            for pi in range(1, pairs + 1):
                if low_disk:
                    break
                if time.monotonic() >= deadline:
                    break
                rot = (pi - 1) % len(names)
                seq = names[rot:] + names[:rot]
                if pi % 2 == 0:
                    seq = list(reversed(seq))
                sequences.append(seq)
                for pos, name in enumerate(seq):
                    if time.monotonic() >= deadline:
                        errors.append("time budget exhausted during pair %d" % pi)
                        break
                    _require_scratch(scratch)
                    ds = "%s/ksprops_arm" % pool
                    run_cmd(["zfs", "destroy", "-r", ds], check=False)
                    _wait_pool_idle(pool)
                    if not _ensure_props_arm_space(scratch, dataset_roles.get(user_ds) or {}):
                        errors.append("insufficient backing free space during pair %d" % pi)
                        low_disk = True
                        break
                    cmd = ["zfs", "create", "-o", "mountpoint=/%s" % ds, "-o", "atime=off"]
                    for k, v in props_of[name].items():
                        cmd += ["-o", "%s=%s" % (k, v)]
                    rc, _, err = run_cmd(cmd + [ds])
                    if rc != 0:
                        errors.append("create failed: %s" % err.strip())
                        break
                    try:
                        root = Path("/") / ds
                        _copy_tree_fresh(Path("/") / sds, root)
                        subprocess.run(["sync"], check=False, timeout=60)
                        res[name]["used"].append(_ds_used_bytes(ds))
                        inv = _collect_dataset_files(root)
                        _prepare_arm(inv, False, seed=700 + pi)
                        hm = _measure_hot_workload(inv, seed=900 + pi)
                        res[name]["read"].append(hm["throughput_mb_s"])
                        mm = _mixed_rw_workload(inv, root, seed=300 + pi)
                        res[name]["mixed"].append(mm["throughput_mb_s"])
                        res[name]["mixed_write_p95"].append(mm["write_p95_us"])
                        res[name]["pos"].append(pos)
                    finally:
                        run_cmd(["zfs", "destroy", "-r", ds], check=False)
                        _wait_pool_idle(pool)
                if not low_disk:
                    done_pairs += 1
            b = res["baseline"]

            def paired(m, key):
                n = min(len(b[key]), len(m[key]))
                return [(m[key][i] - b[key][i]) / b[key][i] * 100 for i in range(n) if b[key][i]]

            aa_read = paired(res["aa"], "read")
            aa_mixed = paired(res["aa"], "mixed")
            def med(x):
                return statistics.median(x) if x else None
            aa_limit = 5.0
            aa_ok = (len(aa_read) >= 3 and len(aa_mixed) >= 3 and abs(med(aa_read)) <= aa_limit and abs(med(aa_mixed)) <= aa_limit and not errors)
            aa_info = {"limit_pct": aa_limit,
                       "read": {"pairs": len(aa_read), "deltas_pct": [round(x, 2) for x in aa_read], "median_pct": round(med(aa_read), 2) if aa_read else None,
                                 "baseline_mb_s": b["read"], "aa_mb_s": res["aa"]["read"]},
                       "mixed_rw": {"pairs": len(aa_mixed), "deltas_pct": [round(x, 2) for x in aa_mixed], "median_pct": round(med(aa_mixed), 2) if aa_mixed else None,
                                     "baseline_mb_s": b["mixed"], "aa_mb_s": res["aa"]["mixed"]},
                       "passed": bool(aa_ok),
                       "mean_order_position": {n: round(statistics.mean(res[n]["pos"]), 2) if res[n]["pos"] else None for n in names}}
            results = []
            base_used = med([u for u in b["used"] if u])
            for name in names:
                if name in ("baseline", "aa"):
                    continue
                m = res[name]
                dr = paired(m, "read")
                dm = paired(m, "mixed")
                mu = med([u for u in m["used"] if u])
                space = ((base_used - mu) / base_used * 100) if base_used and mu else None
                allowed = float(throughput_tradeoff_pct)
                mr, mm_ = med(dr), med(dm)
                regress = mr is None or mm_ is None or mr < -allowed or mm_ < -allowed
                results.append({"props": props_of[name], "used_bytes_median": mu,
                                "space_saved_pct": round(space, 2) if space is not None else None,
                                "read": {"pairs": len(dr), "median_delta_pct": round(mr, 2) if mr is not None else None,
                                          "deltas_pct": [round(x, 2) for x in dr], "mb_s": m["read"],
                                          "ci95": paired_mean_ci95(dr) if len(dr) >= 2 else None},
                                "mixed_rw": {"pairs": len(dm), "median_delta_pct": round(mm_, 2) if mm_ is not None else None,
                                              "deltas_pct": [round(x, 2) for x in dm], "mb_s": m["mixed"],
                                              "ci95": paired_mean_ci95(dm) if len(dm) >= 2 else None},
                                "allowed_throughput_loss_pct": allowed, "throughput_regression": regress})
            ok = [r for r in results if r["space_saved_pct"] is not None and not r["throughput_regression"] and r["space_saved_pct"] >= 3.0]
            score = pareto_score
            # True Pareto front: every measured candidate not dominated on (space saved, worst throughput delta),
            # regardless of the acceptance filter below.
            measured = [r for r in results if r["space_saved_pct"] is not None
                        and r["read"]["median_delta_pct"] is not None and r["mixed_rw"]["median_delta_pct"] is not None]
            pareto = pareto_front(measured)
            accepted_front = pareto_front(ok)
            choice = max(accepted_front, key=score) if (accepted_front and aa_ok) else None
            verdict = ("RECOMMEND_APPLY" if choice else "NO_CHANGE") if aa_ok else "AA_FAILED_NO_VERDICT"
            out["datasets"][user_ds] = {"baseline_props": base_props, "baseline_used_bytes_median": base_used,
                                        "arm_build": "one fresh dataset resident at a time; created, measured, destroyed before the next arm",
                                        "order_sequences": sequences, "pairs_done": done_pairs,
                                        "aa_control": aa_info, "candidates": results,
                                        "pareto_front": [r["props"] for r in pareto],
                                        "accepted_front": [r["props"] for r in accepted_front], "choice": choice["props"] if choice and not low_disk else None,
                                        "errors": errors, "verdict": "INSUFFICIENT_DISK_SPACE" if low_disk else verdict}
            out["measured"] = True
    finally:
        HOT_FIXED_PASSES = saved_passes
        if saved_sysfs:
            for k in ("zfs_arc_max", "zfs_arc_min"):
                if k in saved_sysfs:
                    (sysfs / k).write_text(saved_sysfs[k] + "\n")
    return out


def recommend_new_write_props(
    dataset_roles: Dict[str, Dict[str, Any]],
    shared_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Recommend recordsize/compression from PROPS-CANDIDATES rules. Applies ONLY to new writes."""
    raw: Dict[str, Any] = {}
    if _props_candidates_path(shared_dir) is not None:
        try:
            raw = _load_props_schema(shared_dir)
        except (OSError, json.JSONDecodeError):
            raw = {}
    rules = raw.get("auto_tuner_rules", []) if isinstance(raw, dict) else []
    schema = str(raw.get("schema_version", "bundled")) if raw else "bundled"
    schema4 = schema.startswith("4")
    preferred_comp = "zstd-1"
    frontier = raw.get("pareto_frontier", {}).get("overall_v3", []) if isinstance(raw, dict) else []
    frontier_ids = [str(c.get("id")) for c in frontier if isinstance(c, dict)]
    if "compression_zstd3" in frontier_ids:
        preferred_comp = "zstd-3"
    elif "compression_zstd1" in frontier_ids:
        preferred_comp = "zstd-1"
    recs: Dict[str, Any] = {}
    for ds, info in dataset_roles.items():
        sqlite_pct = float(info.get("sqlite_bytes_pct", 0.0) or 0.0)
        role = info.get("role")
        chosen = None
        if sqlite_pct >= 2.0 and int(info.get("total_bytes", 0)) >= GIB:
            key = "sqlite_heavy_gt_1gb"
        elif role == "cold":
            key = "cold_media_archive"
        else:
            key = None
        if key:
            for r in rules:
                if key in str(r.get("condition", "")):
                    chosen = {"rule": r.get("condition"), "set": r.get("set"), "reason": r.get("reason")}
                    break
        if schema4 and isinstance(raw, dict):
            # Schema 4.0 publishes explicit per-class properties; use them instead of pareto_frontier.
            sqlite_pct = float(info.get("sqlite_bytes_pct", 0.0) or 0.0)
            # A mixed dataset with a few SQLite files is not a SQLite dataset: require a SQLite majority.
            cls = "sqlite" if sqlite_pct >= 50.0 else ("archive" if role == "cold" else "workspace")
            props = raw.get(cls) if isinstance(raw.get(cls), dict) else raw.get("universal_defaults")
            if isinstance(props, dict) and props.get("compression") and props.get("recordsize"):
                chosen = {
                    "rule": f"schema 4.0 class {cls}",
                    "class": cls,
                    "set": {k: str(props[k]) for k in ("recordsize", "compression", "atime", "logbias") if k in props},
                    "reason": f"Per-class properties from PROPS-CANDIDATES schema {schema}.",
                }
        if chosen is None:
            chosen = {
                "rule": f"pareto default compression={preferred_comp}",
                "set": {"recordsize": "128K", "compression": preferred_comp},
                "reason": f"Top space candidate in PROPS-CANDIDATES (schema {schema}).",
            }
        chosen["source_schema"] = schema
        chosen["applies_to"] = "new writes only; existing blocks keep their current recordsize/compression until rewritten (zfs send | recv or rewrite)"
        chosen["verified_by_tuner"] = False
        recs[ds] = chosen
    return {
        "note": "Advisory only: recordsize and compression changes affect only newly written blocks and are not applied or verified by auto.",
        "datasets": recs,
    }


# ---------------------------------------------------------------------------
# CLI Entrypoint (Zero hardcoded /workspace paths)
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="ks_zfs_tuner.py",
        description="Keelstate ZFS ARC & Property Auto-Tuner v2 (OpenZFS 2.4.5 target, self-contained stdlib Python)",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sp_probe = sub.add_parser("probe", help="Inspect target Linux host hardware, ZFS version, and ARC state")
    sp_probe.add_argument("--out", help="Optional path to save probe JSON")

    sp_prof = sub.add_parser("profile", help="Sample a user data directory read-only and emit workload JSON (schema 1.0)")
    sp_prof.add_argument("--data-dir", required=True, help="Directory to sample read-only")
    sp_prof.add_argument("--max-files", type=int, default=5000, help="Max files to sample")
    sp_prof.add_argument("--max-sample-mb", type=int, default=64, help="Max MiB to read for compression/dedup estimation")
    sp_prof.add_argument("--seed", type=int, default=42)
    sp_prof.add_argument("--out", help="Optional path to save workload JSON")

    sp_bench = sub.add_parser("bench", help="Run time-boxed scratch-pool ARC & primarycache/prefetch sweep")
    sp_bench.add_argument("--pool", default="ks_arc", help="Scratch pool name")
    sp_bench.add_argument("--vdev-dir", default="/var/tmp/ks_zfs_scratch", help="Directory for backing image")
    sp_bench.add_argument("--vdev-mode", choices=["loop-dio", "file"], default="loop-dio", help="loop-dio avoids ext4 page-cache double-caching")
    sp_bench.add_argument("--scratch-gb", type=int, default=8, help="Scratch vdev size in GiB (1..15)")
    sp_bench.add_argument("--repeats", type=int, default=3, help="Repeats per sweep point (>=3 recommended)")
    sp_bench.add_argument("--time-budget-sec", type=int, default=360, help="Time budget in seconds (max 480)")
    sp_bench.add_argument("--arc-sizes-mb", default="64,128,256,512,1024", help="Comma-separated ARC max sizes in MiB")
    sp_bench.add_argument("--ws-sizes-mb", default="256,768", help="Comma-separated working-set sizes in MiB")
    sp_bench.add_argument("--primarycache-modes", default="all,metadata,none")
    sp_bench.add_argument("--prefetch-modes", default="all,metadata,none")
    sp_bench.add_argument("--ops-files", type=int, default=400)
    sp_bench.add_argument("--ops-sqlite", type=int, default=200)
    sp_bench.add_argument("--workload-json", help="Optional workload JSON from profile subcommand")
    sp_bench.add_argument("--shared-dir", default=None, help="Optional shared front dir")
    sp_bench.add_argument("--lock-file", default=str(DEFAULT_LOCK_FILE))
    sp_bench.add_argument("--cleanup-dataset", action="store_true")
    sp_bench.add_argument("--destroy-pool", action="store_true")
    sp_bench.add_argument("--out-json", help="Save benchmark JSON")
    sp_bench.add_argument("--out-csv", help="Save benchmark CSV")

    sp_plan = sub.add_parser("plan", help="Emit dry-run ARC + ZFS property plan derived from knee + host memory budget")
    sp_plan.add_argument("--probe", help="Path to probe JSON (runs live probe if omitted)")
    sp_plan.add_argument("--bench", help="Optional path to benchmark JSON")
    sp_plan.add_argument("--workload-json", help="Optional path to workload JSON (preferred over WORKLOAD.md)")
    sp_plan.add_argument("--data-dir", help="Optional data dir to profile live if --workload-json omitted")
    sp_plan.add_argument("--shared-dir", default=None, help="Optional dir containing PROPS-CANDIDATES.json / DEDUP-RULES.json / WORKLOAD.json")
    sp_plan.add_argument("--host-role", choices=["dedicated", "mixed", "proxmox"])
    sp_plan.add_argument("--other-workloads-gb", type=float, default=None, help="Explicit RAM reserved for non-ZFS apps (GiB)")
    sp_plan.add_argument("--headroom-factor", type=float, default=2.5, help="Multiplier above measured ARC knee (default 2.5)")
    sp_plan.add_argument("--target-dataset", default="tank/keelstate")
    sp_plan.add_argument("--out", help="Save plan JSON")

    sp_apply = sub.add_parser("apply", help="Apply a plan (dry-run by default; requires --execute)")
    sp_apply.add_argument("--plan", required=True)
    sp_apply.add_argument("--execute", action="store_true")
    sp_apply.add_argument("--write-modprobe", action="store_true", help="Persist global ARC params to /etc/modprobe.d/99-ks-zfs-arc.conf")
    sp_apply.add_argument("--modprobe-path", default=str(MODPROBE_ZFS_CONF), help="Override modprobe.d conf path")
    sp_apply.add_argument("--force", action="store_true", help="Apply even if plan verification verdict is not RECOMMEND_APPLY")
    sp_apply.add_argument("--dataset")
    sp_apply.add_argument("--dataset-class", choices=["workspace", "sqlite", "archive"], default="workspace")
    sp_apply.add_argument("--rollback-out")

    sp_rb = sub.add_parser("rollback", help="Restore prior settings from rollback state JSON")
    sp_rb.add_argument("--state", required=True)
    sp_rb.add_argument("--execute", action="store_true")

    sp_ver = sub.add_parser("verify", help="Compare tuned vs current/stock A/B JSON; recommend NO_CHANGE if within noise")
    sp_ver.add_argument("--ab-json", required=True, help="Path to A/B or ablation results JSON")
    sp_ver.add_argument("--baseline-arm", default="stock")
    sp_ver.add_argument("--candidate-arm", default="both")
    sp_ver.add_argument("--min-throughput-gain-pct", type=float, default=3.0)
    sp_ver.add_argument("--min-p95-gain-pct", type=float, default=5.0)
    sp_ver.add_argument("--max-cold-regression-pct", type=float, default=15.0)

    sp_auto = sub.add_parser("auto", help="End-to-end probe -> [profile] -> bench -> plan (dry-run)")
    sp_auto.add_argument("--pool", default="ks_arc")
    sp_auto.add_argument("--vdev-dir", default="/var/tmp/ks_zfs_scratch")
    sp_auto.add_argument("--vdev-mode", choices=["loop-dio", "file"], default="loop-dio")
    sp_auto.add_argument("--scratch-gb", type=int, default=8)
    sp_auto.add_argument("--repeats", type=int, default=3)
    sp_auto.add_argument("--time-budget-sec", type=int, default=240)
    sp_auto.add_argument("--arc-sizes-mb", default="64,128,256,512,1024")
    sp_auto.add_argument("--ws-sizes-mb", default="256,768")
    sp_auto.add_argument("--primarycache-modes", default="all,metadata,none")
    sp_auto.add_argument("--prefetch-modes", default="all,metadata,none")
    sp_auto.add_argument("--ops-files", type=int, default=400)
    sp_auto.add_argument("--ops-sqlite", type=int, default=200)
    sp_auto.add_argument("--data-dir", help="Optional real data dir to sample into workload.json")
    sp_auto.add_argument("--workload-json")
    sp_auto.add_argument("--shared-dir", default=None)
    sp_auto.add_argument("--tune-props", action="store_true", help="Opt in to measured recordsize/compression candidate tuning (off by default; otherwise the schema 4.0 class profile is advisory)")
    sp_auto.add_argument("--no-tune-props", action="store_true", help=argparse.SUPPRESS)
    sp_auto.add_argument("--props-throughput-tradeoff-pct", type=float, default=3.0,
                         help="Throughput loss accepted for a recordsize/compression space saving (default 3%%)")
    sp_auto.add_argument("--scratch-copy-real", action="store_true",
                         help="Copy real file contents into the scratch replay pool instead of synthetic files of the same sizes")
    sp_auto.add_argument("--lock-file", default=str(DEFAULT_LOCK_FILE))
    sp_auto.add_argument("--host-role", choices=["dedicated", "mixed", "proxmox"])
    sp_auto.add_argument("--other-workloads-gb", type=float, default=None)
    sp_auto.add_argument("--headroom-factor", type=float, default=2.5)
    sp_auto.add_argument("--target-dataset", default="ks_arc/keelstate")
    sp_auto.add_argument("--datasets", help="Comma-separated existing ZFS datasets for automatic role classification + paired verification")
    sp_auto.add_argument("--dataset-role", action="append", default=[], help="Explicit role override DATASET=hot|cold (repeatable)")
    sp_auto.add_argument("--verify-pairs", type=int, default=6, help="Balanced AB/BA verification pairs per candidate (default 6)")
    sp_auto.add_argument("--observe-sec", type=float, default=10.0, help="Seconds to observe per-dataset objset kstats for hot/cold classification (0 disables)")
    sp_auto.add_argument("--allow-profile-roles", action="store_true", help="Allow directory-listing hints to assign roles when access is unobserved (default: unknown)")
    sp_auto.add_argument("--allow-pool-export", action="store_true", help=argparse.SUPPRESS)
    sp_auto.add_argument("--in-place-lab", action="store_true", help=argparse.SUPPRESS)
    sp_auto.add_argument("--scratch-pool", default="ks_arc_replay", help="Name for the scratch replay pool created by this run")
    sp_auto.add_argument("--scratch-dir", default="/var/tmp/ks_zfs_scratch")
    sp_auto.add_argument("--journal", default=str(RECOVERY_JOURNAL))
    sp_auto.add_argument("--allow-global-arc-change", action="store_true",
                         help="Allow benchmarks to temporarily change global ARC settings on the scratch pool (off by default)")
    sp_auto.add_argument("--scratch-throttle-mb-s", type=float, default=None,
                         help="Optional: throttle scratch backing reads to this MB/s (device-mapper) so misses cost disk-like latency")
    sp_auto.add_argument("--aa-pairs", type=int, default=4)
    sp_auto.add_argument("--max-aa-noise-pct", type=float, default=8.0)

    sp_rec = sub.add_parser("recover", help="Restore global ARC settings and clean tuner scratch pools from the recovery journal after a crash")
    sp_rec.add_argument("--journal", default=str(RECOVERY_JOURNAL))
    sp_rec.add_argument("--execute", action="store_true")
    sp_rec.add_argument("--lock-file", default=str(DEFAULT_LOCK_FILE))
    sp_auto.add_argument("--max-cold-regression-pct", type=float, default=15.0, help="Max allowed cold sequential scan slowdown pct (default 15)")
    sp_auto.add_argument("--cleanup-dataset", action="store_true")
    sp_auto.add_argument("--destroy-pool", action="store_true")
    sp_auto.add_argument("--out-dir", required=True)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if args.cmd == "probe":
        res = probe_host()
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "profile":
        res = profile_data_directory(
            Path(args.data_dir), max_files=args.max_files, max_sample_mb=args.max_sample_mb, seed=args.seed
        )
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "bench":
        print("The legacy bench command was removed; use auto --datasets ...", file=sys.stderr)
        return 2

    if args.cmd == "plan":
        probe = json.loads(Path(args.probe).read_text(encoding="utf-8")) if args.probe else probe_host()
        bench = json.loads(Path(args.bench).read_text(encoding="utf-8")) if args.bench else None
        wl_json = Path(args.workload_json) if args.workload_json else None
        _tmp_wl_path: Optional[Path] = None
        if not wl_json and args.data_dir:
            tmp_wl = profile_data_directory(Path(args.data_dir))
            _wfd, _wname = tempfile.mkstemp(prefix="ks-wl-", suffix=".json", dir="/tmp")
            with os.fdopen(_wfd, "w", encoding="utf-8") as _wf:
                json.dump(tmp_wl, _wf)
            _tmp_wl_path = Path(_wname)
            wl_json = _tmp_wl_path
        try:
            plan = build_plan(
                probe=probe,
                bench=bench,
                workload_json=wl_json,
                shared_dir=Path(args.shared_dir) if args.shared_dir else None,
                host_role=args.host_role,
                other_workloads_gb=args.other_workloads_gb,
                headroom_factor=args.headroom_factor,
                target_dataset=args.target_dataset,
            )
        finally:
            if _tmp_wl_path is not None:
                try:
                    _tmp_wl_path.unlink()
                except OSError:
                    pass
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(plan, indent=2))
        return 0

    if args.cmd == "apply":
        plan = json.loads(Path(args.plan).read_text(encoding="utf-8"))
        res = apply_plan(
            plan=plan,
            execute=args.execute,
            write_modprobe=args.write_modprobe,
            dataset=args.dataset,
            dataset_class=args.dataset_class,
            rollback_out=Path(args.rollback_out) if args.rollback_out else None,
            modprobe_path=Path(args.modprobe_path),
            force=args.force,
        )
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "rollback":
        state = json.loads(Path(args.state).read_text(encoding="utf-8"))
        res = rollback_from_state(state=state, execute=args.execute)
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "verify":
        ab_data = json.loads(Path(args.ab_json).read_text(encoding="utf-8"))
        res = verify_ab_results(
            ab_data,
            baseline_arm=args.baseline_arm,
            candidate_arm=args.candidate_arm,
            min_throughput_gain_pct=args.min_throughput_gain_pct,
            min_p95_gain_pct=args.min_p95_gain_pct,
            max_cold_regression_pct=args.max_cold_regression_pct,
        )
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "recover":
        if args.execute:
            with tuner_locks(Path(args.lock_file), blocking=False):
                res = recover_from_journal(Path(args.journal), execute=True)
        else:
            res = recover_from_journal(Path(args.journal), execute=False)
        print(json.dumps(res, indent=2))
        return 1 if res.get("found") and not res.get("complete", True) else 0

    if args.cmd == "auto":
        if not args.datasets or not [d for d in args.datasets.split(",") if d.strip()]:
            print("auto requires --datasets; it benchmarks only a separate scratch replay pool", file=sys.stderr)
            return 2
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        if args.datasets:
            ds_list = [d.strip() for d in args.datasets.split(",") if d.strip()]
            explicit_roles = parse_dataset_roles_arg(args.dataset_role)
            auto_plan = run_auto_verify_pipeline(
                datasets=ds_list,
                explicit_roles=explicit_roles,
                host_role=args.host_role,
                other_workloads_gb=args.other_workloads_gb,
                time_budget_sec=args.time_budget_sec,
                verify_pairs=args.verify_pairs,
                observe_sec=args.observe_sec,
                allow_profile_roles=args.allow_profile_roles,
                shared_dir=Path(args.shared_dir) if args.shared_dir else None,
                allow_pool_export=args.allow_pool_export,
                lock_file=Path(args.lock_file),
                max_cold_regression_pct=args.max_cold_regression_pct,
                scratch_pool=args.scratch_pool,
                scratch_dir=Path(args.scratch_dir),
                journal_path=Path(args.journal),
                aa_pairs=args.aa_pairs,
                max_aa_noise_pct=args.max_aa_noise_pct,
                in_place_lab=args.in_place_lab,
                allow_global_arc_change=args.allow_global_arc_change,
                scratch_copy_real=args.scratch_copy_real,
                tune_props=bool(args.tune_props) and not bool(args.no_tune_props),
                props_throughput_tradeoff_pct=args.props_throughput_tradeoff_pct,
                scratch_throttle_mb_s=args.scratch_throttle_mb_s,
            )
            (out_dir / "plan.json").write_text(json.dumps(auto_plan, indent=2) + "\n", encoding="utf-8")
            print(json.dumps({
                "plan": str(out_dir / "plan.json"),
                "elapsed_sec": auto_plan["elapsed_sec"],
                "dataset_roles": {k: {"role": v["role"], "source": v["source"], "reasons": v["reasons"]} for k, v in auto_plan["dataset_roles"].items()},
                "verification": auto_plan["verification"],
                "verified_changes": auto_plan["verified_changes"],
                "property_recommendations_new_writes_only": auto_plan["property_recommendations_new_writes_only"],
            }, indent=2))
            return 0
        print("auto requires --datasets", file=sys.stderr)
        return 2

    return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except TunerInterrupted as exc:
        raise SystemExit(128 + exc.signum)

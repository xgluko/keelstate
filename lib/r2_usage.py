#!/usr/bin/env python3
"""
Per-host monthly R2 Class A / Class B operation ledger and budget enforcement.
Persists counts in <registry_dir>/r2_usage.json under fcntl.flock + atomic write.
Counts are per host unless aggregated externally.
"""
import contextlib
import fcntl
import json
import os
import re
import tempfile
import threading
import time
from typing import Any, Dict, Iterator, Optional, Tuple

DEFAULT_CLASS_A_WARN = 700_000
DEFAULT_CLASS_A_HARD_LIMIT = 950_000

# Cloudflare R2 operation classes:
# Class A (billed after 1M/mo free): PutObject, CopyObject, ListBuckets, ListObjects*,
#   CreateMultipartUpload, UploadPart, CompleteMultipartUpload, etc.
# Class B (billed after 10M/mo free): GetObject, HeadObject, HeadBucket.
# Free: DeleteObject, AbortMultipartUpload.
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_OTRACE_RE = re.compile(r"^\s*([a-zA-Z0-9_\-]+)\s*\|")


def current_month(now: Optional[float] = None) -> str:
    """Return current R2 billing month in UTC (YYYY-MM). Cloudflare R2 resets monthly quotas at 00:00 UTC on the 1st."""
    ts = time.time() if now is None else float(now)
    return time.strftime("%Y-%m", time.gmtime(ts))


def _utc_iso(now: Optional[float] = None) -> str:
    ts = time.time() if now is None else float(now)
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def classify_otrace_op(line: str) -> Optional[Tuple[str, str]]:
    """Parse one zerofs otrace output line -> (r2_class, sub_op) or None.
    r2_class is one of 'class_a', 'class_b', 'delete'.
    """
    m = _OTRACE_RE.match(_ANSI_RE.sub("", line))
    if not m:
        return None
    op = m.group(1).lower()
    if op in ("put", "put_opts", "put_if_not_exists"):
        return ("class_a", "put")
    if op == "mpart" or "multipart" in op or "upload_part" in op:
        if "abort" in op:
            return ("delete", "delete")
        return ("class_a", "multipart")
    if op.startswith("list"):
        return ("class_a", "list")
    if op.startswith("copy") or op.startswith("rename"):
        return ("class_a", "put")
    if op.startswith("get") or op.startswith("head"):
        return ("class_b", "get")
    if op.startswith("delete") or op.startswith("del"):
        return ("delete", "delete")
    return None


def otrace_op_weight(sub_op: str) -> int:
    """Conservative R2 Class A multiplier for otrace events (mpart = Create + >=1 Part + Complete)."""
    return 3 if sub_op == "multipart" else 1


def classify_http_op(method: str, key: str = "", query: Optional[Dict[str, str]] = None) -> Tuple[str, str]:
    """Classify an S3 HTTP request from s3_epoch.S3Client -> (r2_class, sub_op)."""
    m = method.upper()
    q = query or {}
    if m == "PUT":
        if "uploadId" in q:
            return ("class_a", "multipart")
        return ("class_a", "put")
    if m == "POST":
        return ("class_a", "multipart")
    if m == "GET":
        if "list-type" in q or "prefix" in q or "delimiter" in q or key == "":
            return ("class_a", "list")
        return ("class_b", "get")
    if m == "HEAD":
        return ("class_b", "get")
    if m == "DELETE":
        return ("delete", "delete")
    return ("class_b", "get")


def _empty_counters() -> Dict[str, int]:
    return {
        "class_a": 0,
        "put": 0,
        "list": 0,
        "multipart": 0,
        "class_b": 0,
        "delete": 0,
    }


def _usage_paths(registry_dir: str) -> Tuple[str, str]:
    os.makedirs(registry_dir, exist_ok=True)
    locks_dir = os.path.join(registry_dir, "locks")
    os.makedirs(locks_dir, exist_ok=True)
    return os.path.join(registry_dir, "r2_usage.json"), os.path.join(locks_dir, "r2_usage.lock")


@contextlib.contextmanager
def _usage_lock(lock_path: str) -> Iterator[None]:
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


class CorruptUsageLedgerError(RuntimeError):
    """Raised when r2_usage.json exists but cannot be parsed; fail closed without destroying file."""


def _read_ledger(path: str) -> Dict[str, Any]:
    if not os.path.exists(path):
        return {
            "schema_version": 1,
            "scope": "per_host",
            "timezone": "UTC",
            "counting_mode": "exact_otrace_plus_epoch_client",
            "months": {},
        }
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            raise ValueError("ledger root is not a JSON object")
        months = data.get("months")
        if months is None:
            data["months"] = {}
        elif not isinstance(months, dict):
            raise ValueError("ledger 'months' is not a JSON object")
        return data
    except Exception as e:
        raise CorruptUsageLedgerError(
            f"Corrupt R2 usage ledger at {path} (fail-closed; file preserved): {e}"
        ) from e


def _write_ledger_atomic(path: str, data: Dict[str, Any]) -> None:
    d = os.path.dirname(path)
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".r2_usage.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        try:
            dfd = os.open(d, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            # The rename committed the ledger; don't make callers retry its deltas.
            pass
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


_local = threading.local()


def _add(ledger, month, dataset, deltas):
    mdata = ledger["months"].setdefault(month, {"total": _empty_counters(), "by_volume": {}})
    total = mdata.setdefault("total", _empty_counters())
    volume = mdata.setdefault("by_volume", {}).setdefault(dataset, _empty_counters())
    for key, value in deltas.items():
        if value and key in total:
            total[key] = int(total[key]) + int(value)
            volume[key] = int(volume.get(key, 0)) + int(value)
    return {
        "month": month,
        "timezone": "UTC",
        "scope": "per_host",
        "counting_mode": "exact_otrace_plus_epoch_client",
        "total": dict(total),
        "dataset": dict(volume),
    }


def _commit(registry_dir, updates, now):
    upath, lpath = _usage_paths(registry_dir)
    with _usage_lock(lpath):
        ledger = _read_ledger(upath)
        for (month, dataset), deltas in updates.items():
            result = _add(ledger, month, dataset, deltas)
        ledger["timezone"] = "UTC"
        ledger["updated_at"] = _utc_iso(now=now)
        _write_ledger_atomic(upath, ledger)
        return result


class _Batch:
    def __init__(self, registry_dir):
        self.registry_dir = registry_dir
        self.pending = {}
        self.snapshot = None
        self.now = None

    def record(self, month, dataset, deltas, now):
        # Provisional return values only. Always merge deltas into the latest
        # locked ledger at commit so concurrent watchdog writes survive.
        if self.snapshot is None:
            self.snapshot = _read_ledger(_usage_paths(self.registry_dir)[0])
        result = _add(self.snapshot, month, dataset, deltas)
        counters = self.pending.setdefault((month, dataset), {})
        for key, value in deltas.items():
            if value and key in result["total"]:
                counters[key] = counters.get(key, 0) + int(value)
        self.now = now
        return result

    def flush(self):
        if self.pending:
            _commit(self.registry_dir, self.pending, self.now)
            self.pending.clear()
            self.snapshot = None


@contextlib.contextmanager
def batch_ledger(registry_dir: str) -> Iterator[None]:
    """Combine this thread's updates until a budget read or outermost exit."""
    key = os.path.abspath(registry_dir)
    if not hasattr(_local, "batches"):
        _local.batches = {}
    batches = _local.batches
    if key in batches:
        yield
        return
    batch = _Batch(key)
    batches[key] = batch
    try:
        try:
            yield
        except BaseException as body_error:
            try:
                batch.flush()
            except Exception as flush_error:
                body_error.add_note(f"R2 usage ledger flush failed: {flush_error}")
            raise
        else:
            batch.flush()
    finally:
        batches.pop(key, None)


def flush_ledger(registry_dir: str) -> None:
    """Publish any pending counts before a budget read or an early success."""
    batch = getattr(_local, "batches", {}).get(os.path.abspath(registry_dir))
    if batch is not None:
        batch.flush()


def record_ops(
    registry_dir: str,
    dataset: str,
    deltas: Dict[str, int],
    month: Optional[str] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """Atomically add counter deltas for dataset into the monthly UTC ledger."""
    if not deltas or all(v == 0 for v in deltas.values()):
        return get_month_usage(registry_dir, dataset=dataset, month=month, now=now)
    m = month or current_month(now=now)
    batch = getattr(_local, "batches", {}).get(os.path.abspath(registry_dir))
    if batch is not None:
        return batch.record(m, dataset, deltas, now)
    return _commit(registry_dir, {(m, dataset): deltas}, now)


def get_month_usage(
    registry_dir: str,
    dataset: Optional[str] = None,
    month: Optional[str] = None,
    warn_threshold: int = DEFAULT_CLASS_A_WARN,
    hard_limit: int = DEFAULT_CLASS_A_HARD_LIMIT,
    per_volume_hard_limit: Optional[int] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    flush_ledger(registry_dir)
    m = month or current_month(now=now)
    upath, lpath = _usage_paths(registry_dir)
    with _usage_lock(lpath):
        ledger = _read_ledger(upath)
    mdata = ledger.get("months", {}).get(m, {"total": _empty_counters(), "by_volume": {}})
    tot = dict(_empty_counters(), **mdata.get("total", {}))
    vmap = mdata.get("by_volume", {})
    vol = dict(_empty_counters(), **vmap.get(dataset, {})) if dataset else None

    tot_a = int(tot["class_a"])
    vol_a = int(vol["class_a"]) if vol is not None else 0

    state = "ok"
    if hard_limit > 0 and tot_a >= hard_limit:
        state = "hard_limit"
    elif per_volume_hard_limit and per_volume_hard_limit > 0 and dataset and vol_a >= per_volume_hard_limit:
        state = "hard_limit"
    elif warn_threshold > 0 and tot_a >= warn_threshold:
        state = "warning"

    res: Dict[str, Any] = {
        "month": m,
        "timezone": "UTC",
        "scope": "per_host",
        "counting_mode": "exact_otrace_plus_epoch_client",
        "total": tot,
        "warn_threshold": warn_threshold,
        "hard_limit": hard_limit,
        "per_volume_hard_limit": per_volume_hard_limit,
        "budget_state": state,
    }
    if dataset is not None:
        res["dataset_id"] = dataset
        res["dataset"] = vol
    else:
        res["by_volume"] = vmap
    return res

# Conservative ZeroFS startup ops before otrace attaches (proxy ground truth, erring slightly high to prevent undercounting):
# - Brand-new volume first init (epoch == 1): measured 286-288 A / 46-60 B -> 292 A / 55 B
# - Existing volume cold remount with fast owner.json pw_verifier: measured 18-22 A / 49-58 B -> 22 A / 58 B
# - Existing volume cold remount with legacy --read-only password check fallback: measured 21-25 A / 79-84 B -> 26 A / 86 B
STARTUP_FIRST_INIT_DELTAS = {"class_a": 292, "list": 266, "put": 26, "class_b": 55}
STARTUP_REMOUNT_DELTAS = {"class_a": 26, "list": 8, "put": 18, "class_b": 100}
STARTUP_REMOUNT_RO_CHECK_DELTAS = {"class_a": 30, "list": 10, "put": 20, "class_b": 128}


STARTUP_FIRST_INIT_TUNED_DELTAS = {"class_a": 32, "list": 8, "put": 24, "class_b": 60}
STARTUP_REMOUNT_TUNED_DELTAS = {"class_a": 21, "list": 7, "put": 14, "class_b": 100}
STARTUP_REMOUNT_RO_CHECK_TUNED_DELTAS = {"class_a": 25, "list": 8, "put": 17, "class_b": 122}


def record_startup_overhead(
    registry_dir: str,
    dataset: str,
    is_first_init: bool = False,
    used_ro_pw_check: bool = False,
    single_list_sweep: bool = False,
    skip_compat_check: bool = False,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """Account for ZeroFS startup S3 ops that occur before otrace attaches to rpc.sock.
    Only lowers the estimate when patched ZeroFS knobs are actively in effect (never undercounts stock binary).
    """
    if is_first_init:
        if single_list_sweep and skip_compat_check:
            deltas = STARTUP_FIRST_INIT_TUNED_DELTAS
        elif single_list_sweep:
            deltas = {"class_a": 37, "list": 9, "put": 28, "class_b": 60}
        else:
            deltas = STARTUP_FIRST_INIT_DELTAS
    elif used_ro_pw_check:
        deltas = STARTUP_REMOUNT_RO_CHECK_TUNED_DELTAS if skip_compat_check else STARTUP_REMOUNT_RO_CHECK_DELTAS
    else:
        deltas = STARTUP_REMOUNT_TUNED_DELTAS if skip_compat_check else STARTUP_REMOUNT_DELTAS
    return record_ops(registry_dir, dataset, deltas, now=now)

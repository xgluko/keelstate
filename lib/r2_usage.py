#!/usr/bin/env python3
"""
Per-host monthly R2 operation ledger with durable batched spill journals.
Counts are per host unless aggregated externally.
"""
import contextlib
import fcntl
import json
import logging
import os
import re
import tempfile
import threading
import time
import uuid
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


def _spill_dir(registry_dir: str) -> str:
    return os.path.join(registry_dir, ".r2_usage_spills")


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
        dfd = os.open(d, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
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


def _read_spill(path):
    with open(path, "rb") as f:
        contents = f.read()
    if not contents:
        return []
    complete_lines = contents.split(b"\n")
    if contents.endswith(b"\n"):
        complete_lines.pop()
    elif contents:
        logging.warning("Ignoring torn final R2 usage spill record in %s", path)
        complete_lines.pop()

    records = []
    for seq, line in enumerate(complete_lines, 1):
        try:
            record = json.loads(line.decode("utf-8"))
            if (
                not isinstance(record, dict)
                or type(record.get("seq")) is not int
                or record["seq"] != seq
                or not isinstance(record.get("month"), str)
                or not isinstance(record.get("dataset"), str)
                or not isinstance(record.get("deltas"), dict)
            ):
                raise ValueError("invalid spill record shape or sequence")
            for key, value in record["deltas"].items():
                if key not in _empty_counters() or type(value) is not int:
                    raise ValueError("invalid spill counter delta")
        except Exception as e:
            raise CorruptUsageLedgerError(
                f"Corrupt R2 usage spill at {path} (fail-closed; file preserved): {e}"
            ) from e
        records.append(record)
    return records


def _merge_spills_locked(registry_dir, ledger):
    """Merge complete journal records once; caller holds the ledger lock."""
    spill_dir = _spill_dir(registry_dir)
    offsets = ledger.get("_spill_offsets", {})
    if not isinstance(offsets, dict) or any(
        not isinstance(name, str) or type(seq) is not int or seq < 0
        for name, seq in offsets.items()
    ):
        raise CorruptUsageLedgerError("Corrupt R2 usage ledger spill offsets (fail-closed)")

    changed = False
    removable = []
    try:
        names = sorted(
            entry.name for entry in os.scandir(spill_dir)
            if entry.name.startswith("batch-") and entry.name.endswith(".jsonl")
        )
    except FileNotFoundError:
        return False, []
    present = set(names)
    for name in set(offsets) - present:
        offsets.pop(name)

    for name in names:
        path = os.path.join(spill_dir, name)
        records = _read_spill(path)
        applied = offsets.get(name, 0)
        if applied > len(records):
            raise CorruptUsageLedgerError(
                f"Corrupt R2 usage spill progress for {path} (fail-closed; file preserved)"
            )
        for record in records[applied:]:
            _add(ledger, record["month"], record["dataset"], record["deltas"])
        if len(records) > applied:
            if "_spill_offsets" not in ledger:
                ledger["_spill_offsets"] = offsets
            offsets[name] = len(records)
            changed = True

        match = re.match(r"^batch-(\d+)-[0-9a-f]{32}\.jsonl$", name)
        if match:
            fd = os.open(path, os.O_RDONLY)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    pid = int(match.group(1))
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        removable.append(path)
                    except PermissionError:
                        pass
                except BlockingIOError:
                    pass
            finally:
                os.close(fd)
    return changed, removable


def _remove_spills(paths):
    for path in paths:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


def _commit(registry_dir, updates, now):
    upath, lpath = _usage_paths(registry_dir)
    with _usage_lock(lpath):
        ledger = _read_ledger(upath)
        _, removable = _merge_spills_locked(registry_dir, ledger)
        for (month, dataset), deltas in updates.items():
            result = _add(ledger, month, dataset, deltas)
        ledger["timezone"] = "UTC"
        ledger["updated_at"] = _utc_iso(now=now)
        _write_ledger_atomic(upath, ledger)
        _remove_spills(removable)
        return result


def _commit_batch(batch, close):
    upath, lpath = _usage_paths(batch.registry_dir)
    try:
        with _usage_lock(lpath):
            ledger = _read_ledger(upath)
            changed, removable = _merge_spills_locked(batch.registry_dir, ledger)
            if changed:
                ledger["timezone"] = "UTC"
                ledger["updated_at"] = _utc_iso(now=batch.now)
                _write_ledger_atomic(upath, ledger)
            _remove_spills(removable)
            if close and batch.spill_path is not None:
                try:
                    os.unlink(batch.spill_path)
                except FileNotFoundError:
                    pass
    finally:
        if close and batch.spill_fd is not None:
            try:
                fcntl.flock(batch.spill_fd, fcntl.LOCK_UN)
            finally:
                os.close(batch.spill_fd)
                batch.spill_fd = None
                batch.spill_path = None


class _Batch:
    def __init__(self, registry_dir):
        self.registry_dir = registry_dir
        self.pending = {}
        self.snapshot = None
        self.now = None
        self.spill_fd = None
        self.spill_path = None
        self.spill_seq = 0
        self.spill_failed = False

    def _append_spill(self, month, dataset, deltas):
        if self.spill_failed:
            raise OSError("R2 usage spill previously failed; refusing further records")
        if self.spill_fd is None:
            spill_dir = _spill_dir(self.registry_dir)
            os.makedirs(spill_dir, exist_ok=True)
            name = f"batch-{os.getpid()}-{uuid.uuid4().hex}.jsonl"
            self.spill_path = os.path.join(spill_dir, name)
            self.spill_fd = os.open(
                self.spill_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_APPEND, 0o600
            )
            fcntl.flock(self.spill_fd, fcntl.LOCK_EX)
        record = {
            "seq": self.spill_seq + 1,
            "month": month,
            "dataset": dataset,
            "deltas": deltas,
        }
        line = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            written = os.write(self.spill_fd, line)
        except OSError:
            self.spill_failed = True
            raise
        if written != len(line):
            self.spill_failed = True
            raise OSError(f"Short R2 usage spill write ({written} of {len(line)} bytes)")
        self.spill_seq += 1

    def record(self, month, dataset, deltas, now):
        # Provisional return values only. Always merge deltas into the latest
        # locked ledger at commit so concurrent watchdog writes survive.
        if self.snapshot is None:
            self.snapshot = _read_ledger(_usage_paths(self.registry_dir)[0])
        normalized = {
            key: int(value)
            for key, value in deltas.items()
            if value and key in _empty_counters()
        }
        if normalized:
            self._append_spill(month, dataset, normalized)
        result = _add(self.snapshot, month, dataset, normalized)
        if normalized:
            pending = self.pending.setdefault((month, dataset), {})
            for key, value in normalized.items():
                pending[key] = pending.get(key, 0) + value
        self.now = now
        return result

    def flush(self, close=False):
        if self.pending or (close and self.spill_path is not None):
            _commit_batch(self, close)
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
    batches[key] = _Batch(key)
    try:
        yield
    finally:
        batches.pop(key).flush(close=True)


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
        changed, removable = _merge_spills_locked(registry_dir, ledger)
        if changed:
            ledger["timezone"] = "UTC"
            ledger["updated_at"] = _utc_iso(now=now)
            _write_ledger_atomic(upath, ledger)
        _remove_spills(removable)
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

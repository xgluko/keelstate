#!/usr/bin/env python3
"""
Per-host monthly R2 Class A / Class B operation ledger and budget enforcement.
Persists counts in <registry_dir>/r2_usage.json under fcntl.flock + atomic write.
Batches append to private journals and lock timeouts spill to r2_usage.spill.jsonl.
The journals and ledger form one per-host view until a locked merge.
"""
import contextlib
import json
import os
import re
import sys
import tempfile
import threading
import time
import uuid
from functools import lru_cache
from itertools import chain
from typing import Any, Dict, Iterator, Optional, Tuple

from bot_ws_lib import LockTimeout, bounded_lock, ensure_registry_dir, read_json_safe, read_proc_starttime, safe_dataset_id

DEFAULT_CLASS_A_WARN = 700_000
DEFAULT_CLASS_A_HARD_LIMIT = 950_000
_SPILL_NAME = "r2_usage.spill.jsonl"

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


@lru_cache(maxsize=1)
def _watchdog_dataset_prefix(state_path: str) -> Optional[str]:
    """Pin one mount per watchdog. Never follow a later replacement during a scan."""
    st = read_json_safe(state_path)
    if not isinstance(st, dict) or st.get("epoch") != 1 or st.get("status") != "mounted":
        return None
    pid, started = os.getpid(), st.get("watchdog_starttime")
    if st.get("watchdog_pid") != pid or started is None or started != read_proc_starttime(pid):
        return None
    ws, root = st.get("workspace"), st.get("state_dir")
    if not safe_dataset_id(ws) or not isinstance(root, str) or not root:
        return None
    if state_path != os.path.join(root, "workspaces", ws, "state.json"):
        return None
    bucket, base = st.get("s3_bucket"), st.get("s3_prefix")
    if not isinstance(bucket, str) or not bucket or "/" in bucket or not isinstance(base, str):
        return None
    base = base.strip("/")
    key = f"{base}/{ws}" if base else ws
    return key if st.get("s3_url") == f"s3://{bucket}/{key}" else None


def sweep_shard(line: str) -> Optional[int]:
    """Accept only a relative shard or its exact key under the mounted dataset."""
    match = re.fullmatch(r"list\s*\|\s*(?:(.+)/)?segments/([0-9a-f]{2})",
                         _ANSI_RE.sub("", line).strip())
    if not match:
        return None
    if match[1] is not None:
        # grailctl launches one bot-ws _watchdog STATE --startup-sweep-month MONTH
        # per booked mount. The caller enforces the month, binary and scan lifetime.
        if len(sys.argv) != 5 or sys.argv[1] != "_watchdog" or sys.argv[3] != "--startup-sweep-month":
            return None
        if match[1] != _watchdog_dataset_prefix(sys.argv[2]):
            return None
    return int(match[2], 16)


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


_validated_usage_registries: Dict[str, Tuple[int, int, int]] = {}


def _usage_paths(registry_dir: str) -> Tuple[str, str]:
    if not os.path.lexists(registry_dir):
        ensure_registry_dir(registry_dir)
    else:
        info = os.stat(registry_dir)
        link = os.lstat(registry_dir)
        key = os.path.abspath(registry_dir)
        ident = (link.st_dev, link.st_ino, info.st_ino)
        if (_validated_usage_registries.get(key) != ident
                or (info.st_mode & 0o7777) != 0o700 or info.st_uid != os.getuid()):
            ensure_registry_dir(registry_dir, create=False)
            info = os.stat(registry_dir)
            link = os.lstat(registry_dir)
            _validated_usage_registries[key] = (link.st_dev, link.st_ino, info.st_ino)
    locks_dir = os.path.join(registry_dir, "locks")
    os.makedirs(locks_dir, exist_ok=True)
    return os.path.join(registry_dir, "r2_usage.json"), os.path.join(locks_dir, "r2_usage.lock")


def _usage_lock(lock_path: str):
    # Every metered owner GET visits this global lock, including during fencing.
    return bounded_lock(lock_path, timeout=0.1)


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
        # The rename committed the counts. Never invite a retry after it.
        try:
            _sync_directory(path)
        except OSError:
            pass
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _sync_directory(path: str) -> None:
    fd = os.open(os.path.dirname(path), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _try_lock_journal(fd):
    try:
        # The original fd keeps the lock after bounded_lock closes its duplicate.
        with bounded_lock(fd, timeout=0):
            return True
    except LockTimeout:
        return False


def _has_tail(fd):
    size = os.fstat(fd).st_size
    return size > 0 and os.pread(fd, 1, size - 1) != b"\n"


def _append_spill(path, month, dataset, deltas, event_id=None):
    event = {"id": event_id or uuid.uuid4().hex, "month": month, "dataset": dataset, "deltas": deltas}
    line = (json.dumps(event, separators=(",", ":")) + "\n").encode()
    # Serialize the boundary check with writes and rotation. Never wait on
    # another writer or concatenate an independent event to a torn record.
    slot = 0
    while True:
        journal = path if not slot else f"{path}.parts/{slot}"
        fd = os.open(journal, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            if not _try_lock_journal(fd) or _has_tail(fd):
                if not slot:
                    os.makedirs(f"{path}.parts", mode=0o700, exist_ok=True)
                    _sync_directory(path)
                slot += 1
                continue
            # A merger may have rotated the file between open and flock.
            try:
                if not os.path.samestat(os.fstat(fd), os.stat(journal)):
                    continue
            except FileNotFoundError:
                continue
            if os.write(fd, line) != len(line):
                raise OSError("Short R2 usage journal write")
            os.fsync(fd)
            _sync_directory(journal)
            return
        finally:
            os.close(fd)


def _batch_journals(spill):
    directory = spill + ".parts"
    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        return
    for entry in entries:
        if re.fullmatch(r"batch-[0-9a-f]{32}", entry):
            yield os.path.join(directory, entry)


def _journals(spill):
    """Include independent appends even if an earlier slot has been drained."""
    yield spill
    directory = spill + ".parts"
    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        return
    for entry in entries:
        if entry.isdigit():
            yield os.path.join(directory, entry)


def _events(journal):
    # Limit the snapshot even if writers keep appending. A newline commits
    # a record, including when its JSON was already complete.
    remaining = os.fstat(journal.fileno()).st_size
    while remaining:
        line = journal.readline(remaining)
        if not line.endswith(b"\n"):
            break
        remaining -= len(line)
        try:
            yield json.loads(line)
        except ValueError as exc:
            raise CorruptUsageLedgerError(
                f"Corrupt R2 usage journal at {journal.name}: {exc}"
            ) from exc


def _journal_events(journal):
    if not os.path.basename(journal.name).startswith("batch-"):
        yield from _events(journal)
        return
    # Each group has one stable ID across the private log, timeout spill
    # and ledger. Only a sealed batch can publish these sums to the ledger.
    groups = {}
    last_seq = 0
    for event in _events(journal):
        if event["seq"] <= last_seq:
            continue
        last_seq = event["seq"]
        group = groups.setdefault(event["id"], dict(event, deltas={}))
        totals = group["deltas"]
        for key, value in event["deltas"].items():
            totals[key] = totals.get(key, 0) + int(value)
    yield from groups.values()


def _unmerged_events(spill):
    # List overflow slots only after reading the batches that may move there.
    for batch in chain(_batch_journals(spill), _journals(spill), [spill + ".merging"]):
        try:
            with open(batch, "rb") as journal:
                yield from _journal_events(journal)
        except FileNotFoundError:
            continue


def _overlay(ledger, events):
    # Keep IDs with the counters even after cleanup. An old reader or a
    # delayed appender can carry a rotated event across multiple merges.
    ids = ledger.setdefault("spill_ids", [])
    seen = set(ids)
    before = len(ids)
    for event in events:
        if event["id"] not in seen:
            _add(ledger, event["month"], event["dataset"], event["deltas"])
            ids.append(event["id"])
            seen.add(event["id"])
    return len(ids) != before


def _snapshot(path, spill):
    # Follow publication order. Anything removed from an earlier stage is
    # visible in a later one. IDs in the atomic ledger resolve overlaps.
    events = list(_unmerged_events(spill))
    ledger = _read_ledger(path)
    _overlay(ledger, events)
    return ledger


def _merge(path, spill, now):
    """Under the ledger lock, finish any interrupted batch before rotating."""
    ledger = _read_ledger(path)
    pending = spill + ".merging"
    for batch in chain([pending], _batch_journals(spill), _journals(spill)):
        try:
            journal = open(batch, "rb")
        except FileNotFoundError:
            continue
        with journal:
            fd = journal.fileno()
            cleanup = _try_lock_journal(fd)
            if os.path.basename(batch).startswith("batch-"):
                # A private writer holds the lock until close. Once claimed,
                # its complete records are final and _events ignores any tail.
                if not cleanup:
                    continue
            else:
                # Shared journals may still have their torn tail completed.
                # Published IDs make rereading the intact prefix idempotent.
                cleanup = cleanup and not _has_tail(fd)
            # A torn .merging from an older release must also stay in place.
            # Locked overflow files can be drained directly after publication.
            if cleanup and batch == spill and not os.path.exists(pending):
                os.replace(batch, pending)
                _sync_directory(path)
                batch = pending
            changed = _overlay(ledger, _journal_events(journal))
            if changed or cleanup:
                ledger["updated_at"] = _utc_iso(now)
                _write_ledger_atomic(path, ledger)
            if cleanup:
                os.unlink(batch)
    return ledger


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


class ClassALimitReached(Exception):
    """A guarded ledger increment would exceed a monthly limit."""


def _commit(registry_dir, updates, now, class_a_limits=None):
    upath, lpath = _usage_paths(registry_dir)
    spill = os.path.join(registry_dir, _SPILL_NAME)
    try:
        with _usage_lock(lpath):
            ledger = _merge(upath, spill, now)
            if class_a_limits is not None:
                # Check open batches in a separate view. Persisting a partial
                # batch ID would discard subsequent updates with that ID.
                view = _snapshot(upath, spill)
            for (month, dataset), deltas in updates.items():
                result = _add(ledger, month, dataset, deltas)
                if class_a_limits is not None:
                    result = _add(view, month, dataset, deltas)
                    host, volume = class_a_limits
                    if ((host > 0 and result["total"]["class_a"] > host) or
                            (volume > 0 and result["dataset"]["class_a"] > volume)):
                        raise ClassALimitReached()
            ledger["timezone"] = "UTC"
            ledger["updated_at"] = _utc_iso(now=now)
            _write_ledger_atomic(upath, ledger)
            return result
    except LockTimeout:
        if class_a_limits is not None:
            raise  # A spill cannot reserve capacity under the ledger lock.
        # Build the result before spilling so the new delta is counted once.
        ledger = _snapshot(upath, spill)
        for (month, dataset), deltas in updates.items():
            result = _add(ledger, month, dataset, deltas)
            _append_spill(spill, month, dataset, deltas)
        return result


class _Batch:
    def __init__(self, registry_dir):
        self.registry_dir = registry_dir
        self.spill = os.path.join(registry_dir, _SPILL_NAME)
        self.fd = None
        self.ids = {}
        self.now = None

    def _open(self):
        directory = self.spill + ".parts"
        os.makedirs(directory, mode=0o700, exist_ok=True)
        while True:
            path = os.path.join(directory, "batch-" + uuid.uuid4().hex)
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_APPEND, 0o600)
            # A merger can claim the empty file between creation and flock.
            if _try_lock_journal(fd) and os.fstat(fd).st_nlink:
                self.fd, self.path = fd, path
                self.seq = 0
                return
            os.close(fd)

    def record(self, month, dataset, deltas, now):
        if self.fd is None:
            self.snapshot = _snapshot(_usage_paths(self.registry_dir)[0], self.spill)
            self._open()
        counters = _empty_counters()
        deltas = {k: int(v) for k, v in deltas.items() if v and k in counters}
        key = (month, dataset)
        if key not in self.ids:
            self.ids[key] = uuid.uuid4().hex
        self.seq += 1
        event = {"id": self.ids[key], "seq": self.seq, "month": month,
                 "dataset": dataset, "deltas": deltas}
        line = (json.dumps(event, separators=(",", ":")) + "\n").encode()
        if os.write(self.fd, line) != len(line):
            self._close()
            raise OSError("Short R2 usage batch write")
        self.now = now
        return _add(self.snapshot, month, dataset, deltas)

    def _close(self):
        fd, self.fd = self.fd, None
        self.ids.clear()
        os.close(fd)

    def flush(self):
        if self.fd is None:
            return
        try:
            path, lock = _usage_paths(self.registry_dir)
            with _usage_lock(lock):
                self._close()
                _merge(path, self.spill, self.now)
        except LockTimeout:
            # Keep the original locked until every group is durably copied.
            with open(self.path, "rb") as journal:
                for event in _journal_events(journal):
                    _append_spill(self.spill, event["month"], event["dataset"],
                                  event["deltas"], event["id"])
            os.unlink(self.path)
        finally:
            if self.fd is not None:
                self._close()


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
    batch = batches[key] = _Batch(key)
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
    *,
    class_a_limits: Optional[Tuple[int, int]] = None,
) -> Dict[str, Any]:
    """Atomically add deltas. Guarded requests bypass batching and must acquire the lock."""
    if not deltas or all(v == 0 for v in deltas.values()):
        return get_month_usage(registry_dir, dataset=dataset, month=month, now=now)
    m = month or current_month(now=now)
    if class_a_limits is not None:
        return _commit(registry_dir, {(m, dataset): deltas}, now, class_a_limits)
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
    spill = os.path.join(registry_dir, _SPILL_NAME)
    try:
        with _usage_lock(lpath):
            ledger = _merge(upath, spill, now)
            _overlay(ledger, _unmerged_events(spill))
    except LockTimeout:
        ledger = _snapshot(upath, spill)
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
# Prepay the entire slow sweep even if the watchdog sees none of it.
STARTUP_SWEEP_LISTS = 256
STARTUP_FIRST_INIT_DELTAS = {
    "class_a": 36 + STARTUP_SWEEP_LISTS, "list": 10 + STARTUP_SWEEP_LISTS,
    "put": 26, "class_b": 55,
}
STARTUP_REMOUNT_DELTAS = {"class_a": 26, "list": 8, "put": 18, "class_b": 100}
STARTUP_REMOUNT_RO_CHECK_DELTAS = {"class_a": 30, "list": 10, "put": 20, "class_b": 128}


STARTUP_FIRST_INIT_TUNED_DELTAS = {"class_a": 32, "list": 8, "put": 24, "class_b": 60}
STARTUP_REMOUNT_TUNED_DELTAS = {"class_a": 21, "list": 7, "put": 14, "class_b": 100}
STARTUP_REMOUNT_RO_CHECK_TUNED_DELTAS = {"class_a": 25, "list": 8, "put": 17, "class_b": 122}


class PrepaidStartupSweep:
    """Credit at most one LIST per shard during a booked stock startup scan."""

    def __init__(self, month: str):
        self.month = month
        self.deadline = time.monotonic() + 600
        self.seen = set()
        self.finished = False

    def credit(self, line: str) -> bool:
        if self.finished or time.monotonic() >= self.deadline or current_month() != self.month:
            self.finished = True
            return False
        shard = sweep_shard(line)
        if shard is None or shard in self.seen:
            return False
        self.seen.add(shard)
        self.finished = shard == STARTUP_SWEEP_LISTS - 1
        return True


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

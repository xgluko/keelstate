#!/usr/bin/env python3
"""Keelstate Point-in-Time Recovery (PITR) library.

Implements a ZFS-inspired single-key CAS-fenced Uberblock Ring backed by
immutable, zlib-compressed, AES-256-GCM encrypted CoW delta packfiles (.kpack).

Zero dependency on ZeroFS checkpoints (keeps active_checkpoints == 0 so ZeroFS
v2.3.7 segment deletion and repacking remain 100% unblocked).
"""

from __future__ import annotations

import contextlib
import contextvars
import datetime
import errno
from bot_ws_lib import bounded_lock, bounded_mutex
import functools
import hashlib
import hmac
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import stat
import struct
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
import zlib
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

class PitrUnavailableError(RuntimeError):
    """The optional `cryptography` package needed for pack encryption is missing."""


def _get_aesgcm():
    try:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    except ImportError as e:
        raise PitrUnavailableError(
            f"PITR library unavailable (install cryptography>=51.0.1): {e}"
        ) from e
    return AESGCM

# ---------------- Constants & Exceptions ----------------

SCHEMA_VERSION = 1
KPACK_MAGIC = b"KPCK\x01"
KPACK_END = b"KEND"
COMP_ZLIB = 1
FLAG_ENCRYPTED_AES256GCM = 1
TRAILER_FMT = ">QQQI12s4s"
TRAILER_SIZE = struct.calcsize(TRAILER_FMT)  # 40 bytes
CHUNK_HDR_FMT = ">II32s"
CHUNK_HDR_SIZE = struct.calcsize(CHUNK_HDR_FMT)  # 40 bytes
NONCE_SIZE = 12
DEFAULT_CHUNK_SIZE = 65536  # 64 KiB for non-SQLite files
SQLITE_MAGIC = b"SQLite format 3\x00"
DEFAULT_MAX_RING_ENTRIES = 512

DEFAULT_EXCLUDE_DIRS = frozenset({
    "__pycache__",
    ".venv",
    "node_modules",
    ".grail-rollback",
})
DEFAULT_EXCLUDE_EXTS = frozenset({".tmp", ".pyc"})
DEFAULT_EXCLUDE_NAMES = frozenset({".DS_Store"})


class PitrError(RuntimeError):
    exit_code: int = 1


def _pitr_http_error(message: str, status: int) -> "PitrError":
    """PitrError for a failed S3 HTTP response, marked transient for retryable statuses."""
    err = PitrError(message)
    err.transient_storage = status in (408, 429) or status >= 500
    return err


class SelectorError(PitrError):
    exit_code: int = 2


class VerificationError(PitrError):
    exit_code: int = 3


class EpochFencedError(PitrError):
    exit_code: int = 4


class RingConflictError(PitrError):
    exit_code: int = 4


class PromoteTerminatedError(BaseException):
    """SIGTERM during restore --promote; handled like an interrupt."""


class PromoteOutcomeUnknownError(PitrError):
    """restore --promote: the forward ring CAS outcome could not be determined (e.g. lost response and
    the ring could not be re-read). Neither the restored target nor the pre-restore backup is deleted."""

    exit_code = 5


class RingCorruptError(PitrError):
    """ring.json failed integrity verification; writers (snapshot / restore --promote) refuse to
    rewrite it, because rewriting would recompute the envelope checksum and hide the damage."""

    exit_code = 6


class UnsafeGraceError(PitrError):
    exit_code = 2


class InvalidDatasetError(PitrError):
    exit_code = 2


MIN_PRUNE_GRACE_SECS = 600.0
# A pending-publication marker older than this is treated as abandoned (writer crashed) and removed.
PENDING_MARKER_TTL_SECS = 86400.0
_DATASET_RE = re.compile(r"^[^/\\\\\x00-]{1,255}$")
_MARKER_NAME_RE = re.compile(r"^[0-9a-f]{16}\.json$")
_PACK_NAME_RE = re.compile(r"^[^/]+/[^/]+\.kpack$")


def validate_dataset_id(dataset: str) -> str:
    """R-07: a dataset id is a single path component, so dataset namespaces never nest."""
    if (
        not isinstance(dataset, str)
        or not _DATASET_RE.fullmatch(dataset)
        or dataset in (".", "..")
    ):
        raise InvalidDatasetError(
            f"Invalid dataset id {dataset!r}: use one path component matching [A-Za-z0-9][A-Za-z0-9._-]{{0,127}} "
            "(no '/', no '..')"
        )
    return dataset


class GCAbortError(PitrError):
    exit_code: int = 5


# ---------------- Utilities ----------------

def now_utc() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def format_rfc3339(dt: Optional[datetime.datetime] = None) -> str:
    d = dt or now_utc()
    return d.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_rfc3339(s: str) -> datetime.datetime:
    s = s.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def parse_duration_secs(spec: str) -> float:
    m = re.fullmatch(r"([+-]?)(\d+(?:\.\d+)?)([smhdw])", spec.strip().lower())
    if not m:
        raise SelectorError(f"Invalid duration: {spec!r}")
    sign = -1.0 if m.group(1) == "-" else 1.0
    val = float(m.group(2))
    unit = m.group(3)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]
    return sign * val * mult


_CANONICAL_ENCODE = json.JSONEncoder(
    sort_keys=True, separators=(",", ":"), ensure_ascii=True
).encode


def canonical_json_bytes(obj: Dict[str, Any], omit_sha256: bool = True) -> bytes:
    if omit_sha256 and "sha256" in obj:
        obj = {k: v for k, v in obj.items() if k != "sha256"}
    return _CANONICAL_ENCODE(obj).encode("utf-8")


def compute_canonical_sha256(obj: Dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json_bytes(obj, omit_sha256=True)).hexdigest()


def verify_canonical_sha256(obj: Dict[str, Any]) -> bool:
    expected = obj.get("sha256")
    if not isinstance(expected, str) or len(expected) != 64:
        return False
    return hmac.compare_digest(expected, compute_canonical_sha256(obj))


_RING_VERIFY_SCOPE: contextvars.ContextVar[Optional[Dict[str, Any]]] = contextvars.ContextVar(
    "keelstate_ring_verify_scope", default=None
)


def _reuse_ring_verification(fn):
    # Cache is confined to one public operation; each fresh S3 read replaces it.
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        readers: List[Any] = []
        token = _RING_VERIFY_SCOPE.set({"readers": readers})
        try:
            return fn(*args, **kwargs)
        finally:
            try:
                for reader in readers:
                    reader.close()
            finally:
                _RING_VERIFY_SCOPE.reset(token)
    return wrapper


def _clear_ring_verification(scope: Dict[str, Any]) -> None:
    readers = scope.get("readers")
    scope.clear()
    if readers is not None:
        scope["readers"] = readers


COMBINED_RING_VERIFY_MIN_ENTRIES = 64
_HEX64_RE = re.compile(r"[0-9a-f]{64}")


def _combined_ring_verification(
    ring: Any,
) -> Optional[Tuple[bool, List[Dict[str, Any]], List[str]]]:
    """Verify a large ring and its entries with one serialization per entry.

    Unusual or malformed rings use the original verification path.
    """
    if type(ring) is not dict:
        return None
    entries = ring.get("entries")
    if type(entries) is not list or len(entries) < COMBINED_RING_VERIFY_MIN_ENTRIES:
        return None
    if any(type(k) is not str for k in ring):
        return None
    envelope_sha = ring.get("sha256")
    if not isinstance(envelope_sha, str) or not _HEX64_RE.fullmatch(envelope_sha):
        return None

    serialized: List[str] = []
    validity: List[bool] = []
    envelope = hashlib.sha256()
    try:
        for entry in entries:
            if type(entry) is not dict or any(type(k) is not str for k in entry):
                return None
            expected = entry.get("sha256")
            if type(expected) is not str or not _HEX64_RE.fullmatch(expected):
                return None
            full = _CANONICAL_ENCODE(entry)
            needle = '"sha256":"' + expected + '"'
            i = full.find(needle)
            if i < 1 or full.find(needle, i + 1) >= 0:
                return None
            j = i + len(needle)
            if full[i - 1] == ",":
                body = full[:i - 1] + full[j:]
            elif full[i - 1] == "{" and full[j:j + 1] == ",":
                body = full[:i] + full[j + 1:]
            elif full[i - 1] == "{" and full[j:j + 1] == "}":
                body = full[:i] + full[j:]
            else:
                return None
            validity.append(hmac.compare_digest(expected, hashlib.sha256(body.encode("utf-8")).hexdigest()))
            serialized.append(full)

        envelope.update(b"{")
        first = True
        for k in sorted(ring):
            if k == "sha256":
                continue
            if not first:
                envelope.update(b",")
            first = False
            envelope.update(_CANONICAL_ENCODE(k).encode("utf-8"))
            envelope.update(b":")
            if k == "entries":
                envelope.update(b"[")
                for i, part in enumerate(serialized):
                    if i:
                        envelope.update(b",")
                    envelope.update(part.encode("utf-8"))
                envelope.update(b"]")
            else:
                envelope.update(_CANONICAL_ENCODE(ring[k]).encode("utf-8"))
        envelope.update(b"}")
    except (TypeError, ValueError, OverflowError):
        return None

    valid: List[Dict[str, Any]] = []
    warnings: List[str] = []
    for entry, ok in zip(entries, validity):
        if ok:
            valid.append(entry)
        else:
            warnings.append(f"Corrupt Uberblock skipped: txg={entry.get('txg')}")
    return hmac.compare_digest(envelope_sha, envelope.hexdigest()), valid, warnings


def derive_pitr_key(master_key: str, dataset: str) -> bytes:
    """Derive 32-byte AES-256-GCM key per dataset from GRAIL_MASTER_KEY."""
    return hmac.new(
        master_key.encode("utf-8"),
        f"keelstate-pitr-v1:{dataset}".encode("utf-8"),
        hashlib.sha256,
    ).digest()


def compute_merkle_root(file_entries: List[Dict[str, Any]]) -> str:
    """Canonical SHA-256 Merkle root over sorted (path, mode, file_sha256)."""
    leaves: List[bytes] = []
    for fe in sorted(file_entries, key=lambda x: x["path"]):
        leaf_in = (
            b"F\x00"
            + fe["path"].encode("utf-8")
            + b"\x00"
            + str(int(fe["mode"]) & 0o777).encode("ascii")
            + b"\x00"
            + fe["sha256"].encode("ascii")
        )
        leaves.append(hashlib.sha256(leaf_in).hexdigest().encode("ascii"))
    return hashlib.sha256(b"T\x00" + b"\n".join(leaves)).hexdigest()


def _encrypt_blob(key: bytes, plaintext: bytes, aad: bytes) -> bytes:
    nonce = os.urandom(NONCE_SIZE)
    ct = _get_aesgcm()(key).encrypt(nonce, plaintext, aad)
    return nonce + ct


def _decrypt_blob(key: bytes, blob: bytes, aad: bytes) -> bytes:
    if len(blob) < NONCE_SIZE + 16:
        raise VerificationError("Encrypted blob truncated")
    nonce, ct = blob[:NONCE_SIZE], blob[NONCE_SIZE:]
    aesgcm = _get_aesgcm()
    try:
        return aesgcm(key).decrypt(nonce, ct, aad)
    except Exception as e:
        raise VerificationError(
            "AES-256-GCM authentication failed: GRAIL_MASTER_KEY may be incorrect, "
            "or the encrypted data is corrupted or belongs to a different object. "
            "Use the master key that created this snapshot, or restore another snapshot"
        ) from e


# ---------------- Metered S3 Adapter ----------------

class MeteredS3:
    """Thin wrapper over s3_epoch.S3Client adding Range-GET, paginated list-with-meta, and op metering."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.class_a = 0
        self.class_b = 0
        self.deletes = 0
        self.bytes_up = 0
        self.bytes_down = 0

    def reset_metrics(self) -> None:
        self.class_a = self.class_b = self.deletes = self.bytes_up = self.bytes_down = 0

    def metrics(self) -> Dict[str, int]:
        return {
            "class_a": self.class_a,
            "class_b": self.class_b,
            "deletes": self.deletes,
            "bytes_up": self.bytes_up,
            "bytes_down": self.bytes_down,
        }

    def get(self, key: str, byte_range: Optional[Tuple[int, int]] = None) -> Tuple[int, Optional[str], bytes]:
        headers = {}
        if byte_range is not None:
            headers["Range"] = f"bytes={byte_range[0]}-{byte_range[1]}"
        self.class_b += 1
        st, etag, data = self.client.request("GET", key, extra_headers=headers or None)
        self.bytes_down += len(data)
        return st, etag, data

    def put(
        self,
        key: str,
        body: bytes,
        if_match: Optional[str] = None,
        if_none_match: Optional[str] = None,
        content_type: str = "application/octet-stream",
    ) -> Tuple[int, Optional[str], bytes]:
        headers = {"Content-Type": content_type}
        if if_match is not None:
            headers["If-Match"] = if_match
        if if_none_match is not None:
            headers["If-None-Match"] = if_none_match
        self.class_a += 1
        self.bytes_up += len(body)
        return self.client.request("PUT", key, body=body, extra_headers=headers)

    def delete(self, key: str) -> int:
        self.deletes += 1
        st, _, _ = self.client.request("DELETE", key)
        return st

    def list_objects_meta(self, prefix: str) -> List[Dict[str, Any]]:
        """Paginated ListObjectsV2 returning [{key, size, last_modified, etag}]."""
        results: List[Dict[str, Any]] = []
        token: Optional[str] = None
        while True:
            q: Dict[str, str] = {"list-type": "2", "prefix": prefix.lstrip("/"), "max-keys": "1000"}
            if token:
                q["continuation-token"] = token
            self.class_a += 1
            st, _, body = self.client.request("GET", "", query=q)
            self.bytes_down += len(body)
            if not (200 <= st < 300):
                raise PitrError(f"ListObjectsV2 failed (HTTP {st}): {body.decode(errors='replace')[:200]}")
            root = ET.fromstring(body)
            ns = ""
            if root.tag.startswith("{"):
                ns = root.tag.split("}")[0] + "}"
            for item in root.findall(f"{ns}Contents"):
                k_el = item.find(f"{ns}Key")
                s_el = item.find(f"{ns}Size")
                lm_el = item.find(f"{ns}LastModified")
                et_el = item.find(f"{ns}ETag")
                if k_el is not None and k_el.text:
                    lm = parse_rfc3339(lm_el.text) if (lm_el is not None and lm_el.text) else now_utc()
                    results.append({
                        "key": k_el.text,
                        "size": int(s_el.text) if (s_el is not None and s_el.text) else 0,
                        "last_modified": lm,
                        "etag": et_el.text if et_el is not None else None,
                    })
            trunc = root.find(f"{ns}IsTruncated")
            if trunc is not None and (trunc.text or "").lower() == "true":
                nxt = root.find(f"{ns}NextContinuationToken")
                token = nxt.text if nxt is not None else None
                if not token:
                    break
            else:
                break
        return results


def _same_etag(a: str, b: Any) -> bool:
    if not isinstance(b, str) or not b or b.startswith("W/"):
        return False
    def unquote(v: str) -> str:
        if len(v) >= 2 and v[0] == '"' and v[-1] == '"':
            return v[1:-1]
        return v
    aa, bb = unquote(a), unquote(b)
    return bool(aa) and aa == bb


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
            raise
    finally:
        os.close(fd)


def fsync_tree(root: str) -> None:
    """Persist directories after restored files have been synced through their original descriptors."""
    def fail(exc):
        raise exc
    for dirpath, dirnames, filenames in os.walk(root, topdown=False, onerror=fail, followlinks=False):
        _fsync_dir(dirpath)


def _syncfs_reports_errors() -> bool:
    """Linux 5.17+ reports both writeback errors and sync_fs() errors from syncfs().

    Linux 5.8 added writeback error reporting; before 5.17, errors returned by the
    filesystem's sync_fs() callback (for example a failed device-cache flush) were ignored.
    """
    if os.name != "posix" or not sys.platform.startswith("linux"):
        return False
    try:
        parts = os.uname().release.split(".")
        version = (int(parts[0]), int("".join(ch for ch in parts[1] if ch.isdigit()) or 0))
    except (AttributeError, IndexError, ValueError):
        return False
    return version >= (5, 17)


def _syncfs_fd(fd: int) -> None:
    """Flush every dirty file of the filesystem holding fd (same guarantee as fsync on each file).

    The descriptor must have been opened before the files were written: Linux records the
    filesystem error sequence at open, so a descriptor opened later can miss a writeback
    error that another descriptor already observed.
    """
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syncfs(fd) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


def _open_syncfs_fd(stage_dir: str) -> Optional[int]:
    """Open the staging directory before writing and confirm syncfs() works on it.

    Returns None when syncfs() is unavailable, so the caller keeps per-file fsync.
    """
    try:
        fd = os.open(stage_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return None
    try:
        _syncfs_fd(fd)
    except BaseException as exc:
        os.close(fd)
        if isinstance(exc, (ImportError, AttributeError, OSError)):
            return None
        raise
    return fd


# Local filesystems on which restore may replace per-file fsync with syncfs().
# Overlay, network and unknown filesystems keep per-file fsync. XFS is excluded too:
# syncfs() does not flush a separate XFS realtime device, whereas file fsync() does.
_SYNCFS_FILESYSTEMS = frozenset({
    "ext2", "ext3", "ext4", "btrfs", "f2fs", "tmpfs", "ramfs", "zfs", "bcachefs", "jfs", "reiserfs",
})


def _mount_fs_type(path):
    """Filesystem type of the mount actually holding path, or None if it cannot be determined.

    The mount ID comes from the descriptor itself, so mounts hidden by later mounts
    at a parent path are not mistaken for the visible one.
    """
    if os.name != "posix" or not sys.platform.startswith("linux"):
        return None
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            with open(f"/proc/self/fdinfo/{fd}", "rb") as info:
                mount_id = None
                for line in info:
                    if line.startswith(b"mnt_id:"):
                        mount_id = line.split(b":", 1)[1].strip()
                        break
        finally:
            os.close(fd)
        if not mount_id or not mount_id.isdigit():
            return None
        found = []
        with open("/proc/self/mountinfo", "rb") as fb:
            for raw_line in fb:
                # Fields are separated by literal spaces; names may contain other Unicode spaces.
                left, sep, right = raw_line.rstrip(b"\n").partition(b" - ")
                if not sep:
                    continue
                fields = left.split(b" ")
                other = right.split(b" ")
                if len(fields) < 5 or not other or not other[0]:
                    continue
                if fields[0] == mount_id:
                    found.append(os.fsdecode(other[0]).lower())
        if len(found) != 1:
            return None
        return found[0]
    except OSError:
        return None


def _syncfs_supported_fs(path: str) -> bool:
    """True only when the filesystem holding path is a known supported local filesystem."""
    return _mount_fs_type(path) in _SYNCFS_FILESYSTEMS


PARALLEL_RESTORE_MIN_FILES = 32


class _SyncBatch:
    __slots__ = ("fds", "future")

    def __init__(self, fds: List[int]) -> None:
        self.fds = fds
        self.future: Any = None


class _RestoreSyncer:
    """Sync a bounded number of duplicates of the original descriptors in the background.

    Duplicating preserves the open file description, so writeback errors are still
    reported through the descriptor that wrote the file.
    """

    BATCH_SIZE = 8
    MAX_BATCHES = 8

    def __init__(self) -> None:
        import threading
        from collections import deque
        from concurrent.futures import ThreadPoolExecutor

        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="keelstate-sync")
        self.current: List[int] = []
        self.batches = deque()
        self.error: Optional[BaseException] = None
        self.disabled = False
        self.closed = False

    def _execute(self, batch: _SyncBatch, discard: bool = False) -> None:
        with bounded_mutex(self.lock, timeout=5.0):
            fds, batch.fds = batch.fds, []
        for fd in fds:
            try:
                if not discard:
                    os.fsync(fd)
            except BaseException as exc:
                if self.error is None:
                    self.error = exc
            finally:
                try:
                    os.close(fd)
                except OSError as exc:
                    if self.error is None:
                        self.error = exc

    def _check(self) -> None:
        if self.error is not None:
            raise self.error

    def _wait_oldest(self) -> None:
        batch = self.batches[0]
        if batch.future is not None:
            batch.future.result()
        else:
            self._execute(batch)
        self.batches.popleft()

    def _submit(self) -> None:
        if not self.current:
            return
        batch = _SyncBatch(self.current)
        self.batches.append(batch)
        self.current = []
        if self.disabled:
            self._execute(batch)
            return
        try:
            batch.future = self.pool.submit(self._execute, batch)
        except RuntimeError:
            # A failed thread start may still have queued this batch. Each batch
            # has a single owner, so claiming remaining batches here is safe.
            self.disabled = True
            self.pool.shutdown(wait=True)
            for pending in self.batches:
                self._execute(pending)

    def add(self, fd: int) -> None:
        self._check()
        if self.disabled:
            os.fsync(fd)
            return
        try:
            duplicate = os.dup(fd)
        except OSError as exc:
            if exc.errno not in (errno.EMFILE, errno.ENFILE, errno.ENOMEM):
                raise
            self.finish()
            os.fsync(fd)
            return
        self.current.append(duplicate)
        if len(self.current) >= self.BATCH_SIZE:
            self._submit()
            while len(self.batches) >= self.MAX_BATCHES:
                self._wait_oldest()
            # Retire completed batches as well.
            while self.batches and self.batches[0].future is not None and self.batches[0].future.done():
                self._wait_oldest()
        self._check()

    def finish(self) -> None:
        self._submit()
        while self.batches:
            self._wait_oldest()
        self._check()

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.pool.shutdown(wait=True)
        for batch in self.batches:
            self._execute(batch, discard=True)
        self.batches.clear()
        self._execute(_SyncBatch(self.current), discard=True)
        self.current = []


# ---------------- SQLite Detection & Safe Backup ----------------

# Only a file that vanished between the scan and the probe may be treated as
# "not SQLite" (the later read reports it). Any other OSError (EMFILE, EIO,
# EAGAIN, EACCES, ...) says nothing about the contents: reporting "not SQLite"
# could snapshot a database as a plain file and keep its -wal/-shm sidecars.
# Resource errors first trigger a serial retry of a parallel detection.
_SQLITE_PROBE_TRANSIENT_ERRNOS = frozenset(
    getattr(errno, name) for name in ("EMFILE", "ENFILE", "ENOMEM") if hasattr(errno, name)
)


class SnapshotReadError(PitrError):
    """A snapshot source file could not be inspected or read; the snapshot is aborted."""

    exit_code = 6


def is_sqlite_file(path: str, vanished: Optional[Set[str]] = None) -> bool:
    try:
        if os.name == "posix":
            # Avoid constructing a buffered file object just to inspect a header.
            fd = os.open(path, os.O_RDONLY)
            try:
                header = os.read(fd, 16)
                while header and len(header) < 16:
                    part = os.read(fd, 16 - len(header))
                    if not part:
                        break
                    header += part
                return header == SQLITE_MAGIC
            finally:
                os.close(fd)
        with open(path, "rb") as f:
            return f.read(16) == SQLITE_MAGIC
    except FileNotFoundError:
        if vanished is not None:
            vanished.add(path)
        return False
    except OSError as exc:
        if exc.errno in _SQLITE_PROBE_TRANSIENT_ERRNOS:
            raise
        raise SnapshotReadError(
            f"Cannot inspect {path} to detect a SQLite database: {exc}; snapshot aborted"
        ) from exc


def _source_is_fuse(source_dir: str) -> bool:
    """Detect FUSE, where independent small-file reads benefit from concurrency."""
    if os.name != "posix" or not sys.platform.startswith("linux"):
        return False
    target = os.path.realpath(source_dir)
    target = (target.replace("\\", "\\134").replace(" ", "\\040")
              .replace("\t", "\\011").replace("\n", "\\012"))
    best = -1
    fuse = False
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                left, sep, right = line.partition(" - ")
                if not sep:
                    continue
                fields = left.split()
                other = right.split()
                if len(fields) < 5 or not other:
                    continue
                mount = fields[4]
                if target == mount or target.startswith(mount if mount.endswith("/") else mount + "/"):
                    if len(mount) >= best:
                        best = len(mount)
                        fs = other[0].lower()
                        fuse = fs == "fuse" or fs.startswith("fuse.") or "zerofs" in fs
    except OSError:
        return False
    return fuse


def _prefetch_small_file(path: str) -> Any:
    try:
        with open(path, "rb") as f:
            data = f.read(DEFAULT_CHUNK_SIZE + 1)
        # A file that grew since scanning is read by the normal chunked path.
        return data if len(data) <= DEFAULT_CHUNK_SIZE else None
    except OSError as exc:
        return exc


def backup_and_check_sqlite(src_path: str, tmp_dir: str, rel_path: str) -> Tuple[str, Dict[str, Any]]:
    """Create a WAL-free atomic backup of a SQLite database and verify integrity."""
    safe_name = hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16] + ".sqlite"
    dst_path = os.path.join(tmp_dir, safe_name)
    src_conn = sqlite3.connect(Path(os.path.abspath(src_path)).as_uri() + "?mode=ro", uri=True, timeout=30.0)
    dst_conn = sqlite3.connect(dst_path)
    try:
        src_conn.backup(dst_conn)
        dst_conn.commit()
        cur = dst_conn.cursor()
        page_size = int(cur.execute("PRAGMA page_size").fetchone()[0])
        page_count = int(cur.execute("PRAGMA page_count").fetchone()[0])
        chk = cur.execute("PRAGMA quick_check").fetchone()[0]
        if str(chk).lower() != "ok":
            raise VerificationError(f"SQLite quick_check failed for {rel_path}: {chk}")
    finally:
        dst_conn.close()
        src_conn.close()
    return dst_path, {
        "path_sha256": hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16],
        "method": "sqlite3_backup",
        "check_mode": "quick_check",
        "status": "ok",
        "page_size": page_size,
        "pages_total": page_count,
        "pages_changed": 0,  # filled during chunking
    }


def verify_restored_sqlite(path: str) -> Tuple[bool, str]:
    conn = sqlite3.connect(Path(os.path.abspath(path)).as_uri() + "?mode=ro", uri=True)
    try:
        res = conn.execute("PRAGMA integrity_check").fetchone()[0]
        ok = str(res).lower() == "ok"
        return ok, str(res)
    finally:
        conn.close()


# ---------------- .kpack Reader / Writer ----------------

def encode_manifest(key: bytes, manifest: Dict[str, Any]) -> bytes:
    raw = canonical_json_bytes(manifest, omit_sha256=False)
    comp = zlib.compress(raw, level=6)
    return _encrypt_blob(key, comp, b"KPCK-MANIFEST-V1")


def decode_manifest(key: bytes, blob: bytes) -> Dict[str, Any]:
    comp = _decrypt_blob(key, blob, b"KPCK-MANIFEST-V1")
    raw = zlib.decompress(comp)
    return json.loads(raw.decode("utf-8"))


PARALLEL_COMPRESSION_MIN_BYTES = 2 * 1024 * 1024
DECODED_CHUNK_CACHE_BYTES = 16 * 1024 * 1024


def _compression_workers(new_chunks: List[Tuple[str, bytes]]) -> int:
    if len(new_chunks) < 2:
        return 1
    total = 0
    for _, raw in new_chunks:
        total += len(raw)
        if total >= PARALLEL_COMPRESSION_MIN_BYTES:
            break
    else:
        return 1
    cpu = _available_cpus()
    return max(1, min(4, cpu))


def _available_cpus() -> int:
    cpu = None
    if hasattr(os, "sched_getaffinity"):
        try:
            cpu = len(os.sched_getaffinity(0))
        except OSError:
            cpu = None  # e.g. blocked by a container syscall policy
    if not cpu:
        cpu = os.cpu_count() or 1
    return cpu


PARALLEL_DECOMPRESSION_MIN_BYTES = 2 * 1024 * 1024


class _ChunkReader:
    """Reuse authenticated chunks only within one verification or restore."""

    def __init__(self, key: bytes) -> None:
        self.key = key
        self.cache: Dict[Tuple[str, int, str], bytes] = {}
        self.size = 0
        self.pool: Any = None
        self.workers = 1
        self.refs: Any = None
        self.next_ref: Any = None
        self.ahead: Any = None
        self.pack_cache: Dict[str, bytes] = {}
        self.staged: Any = None

    def enable_parallel(self, manifest: Dict[str, Any], pack_cache: Dict[str, bytes]) -> None:
        try:
            from collections import deque
            cpu = _available_cpus()
            workers = min(4, cpu)
            if workers <= 1:
                return
            total = 0
            count = 0
            for fe in manifest["files"]:
                chunks = fe["chunks"]
                for ch in chunks:
                    count += 1
                    length = ch[3]
                    if type(length) is int and length > 0:
                        total += length
                    if total >= PARALLEL_DECOMPRESSION_MIN_BYTES and count >= 2:
                        break
                if total >= PARALLEL_DECOMPRESSION_MIN_BYTES and count >= 2:
                    break
            if total < PARALLEL_DECOMPRESSION_MIN_BYTES or count < 2:
                return
            scope = _RING_VERIFY_SCOPE.get()
            if scope is None:
                return
            packs = manifest["referenced_packs"]
            files = manifest["files"]

            def references():
                for fe in files:
                    for ch_sha, p_idx, off, rlen, plen in fe["chunks"]:
                        pk = packs[p_idx]
                        yield (pk, off, ch_sha), rlen

            from concurrent.futures import ThreadPoolExecutor
            self.refs = references()
            self.ahead = deque()
            self.pack_cache = pack_cache
            self.workers = workers
            self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="keelstate-decode")
            scope.setdefault("readers", []).append(self)
            self._advance()
        except (KeyError, TypeError, AttributeError, RuntimeError):
            self.close()

    def _advance(self) -> None:
        try:
            self.next_ref = next(self.refs)
        except StopIteration:
            self.next_ref = None
        except Exception:
            # The consuming loop raises the original error when it reaches this entry.
            self.next_ref = None
            self.refs = None

    def _collect_window(self) -> Optional[Tuple[List[Tuple[str, int, str]], Dict[Tuple[str, int, str], None]]]:
        window: List[Tuple[str, int, str]] = []
        tasks: Dict[Tuple[str, int, str], None] = {}
        budget = 0
        while self.next_ref is not None and len(window) < 64:
            k, length = self.next_ref
            if (type(k[0]) is not str or type(k[1]) is not int or type(k[2]) is not str
                    or k[0] not in self.pack_cache):
                break
            estimate = length if type(length) is int and length > 0 else DEFAULT_CHUNK_SIZE
            if window and budget + estimate > 8 * 1024 * 1024:
                break
            window.append(k)
            budget += estimate
            if k not in self.cache:
                tasks[k] = None
            self._advance()
        if not window:
            return None
        return window, tasks

    def _submit_window(self, tasks: Dict[Tuple[str, int, str], None]) -> Tuple[Dict[Tuple[str, int, str], Any], List[Any]]:
        """Start decoding unique uncached chunks; returns (inline results, futures)."""
        decoded: Dict[Tuple[str, int, str], Any] = {}

        def decode_batch(batch):
            out = []
            for k in batch:
                try:
                    value = read_chunk_from_pack_bytes(self.key, self.pack_cache[k[0]], k[1], k[2])
                    out.append((k, value))
                except Exception as exc:
                    out.append((k, exc))
            return out

        items = list(tasks)
        futures: List[Any] = []
        if len(items) > 1 and self.pool is not None:
            size = max(1, (len(items) + self.workers * 2 - 1) // (self.workers * 2))
            try:
                for i in range(0, len(items), size):
                    batch = items[i:i + size]
                    futures.append(self.pool.submit(decode_batch, batch))
            except RuntimeError:
                for f in futures:
                    decoded.update(f.result())
                futures = []
                self.pool.shutdown(wait=True)
                self.pool = None
        return decoded, futures

    def _stage_next(self) -> None:
        """Decode the following window while the consumer uses the current one."""
        if self.pool is None or self.refs is None or self.staged is not None:
            return
        collected = self._collect_window()
        if collected is None:
            return
        window, tasks = collected
        decoded, futures = self._submit_window(tasks)
        self.staged = (window, decoded, futures)

    def _fill(self) -> None:
        if self.staged is not None:
            window, decoded, futures = self.staged
            self.staged = None
        else:
            collected = self._collect_window()
            if collected is None:
                self.close()
                return
            window, tasks = collected
            decoded, futures = self._submit_window(tasks)
        for f in futures:
            decoded.update(f.result())
        # Remaining unique chunks are decoded on demand by the consuming path,
        # preserving error ordering after a thread startup failure.
        for k in window:
            if k in decoded:
                value = decoded[k]
                self.ahead.append((k, True, value))
                if not isinstance(value, Exception):
                    # Remember early so the next window does not decode a repeat.
                    self._remember(k, value)
            else:
                self.ahead.append((k, False, None))
        if self.pool is None:
            # Keep current window, then use serial decoding.
            self.refs = None
            self.next_ref = None
        else:
            self._stage_next()

    def _remember(self, k: Tuple[str, int, str], raw: bytes) -> bytes:
        if k in self.cache:
            return raw
        if self.size + len(raw) <= DECODED_CHUNK_CACHE_BYTES and len(self.cache) < 4096:
            self.cache[k] = raw
            self.size += len(raw)
        return raw

    def read(self, pk: str, pack_bytes: bytes, offset: int, expected_sha256: str) -> bytes:
        if type(pk) is not str or type(offset) is not int or type(expected_sha256) is not str:
            return read_chunk_from_pack_bytes(self.key, pack_bytes, offset, expected_sha256)
        k = (pk, offset, expected_sha256)
        predecoded = False
        raw: Any = None
        if self.ahead is not None:
            if not self.ahead and (self.refs is not None or self.staged is not None):
                self._fill()
            if self.ahead:
                expected_k, predecoded, raw = self.ahead.popleft()
                if expected_k != k:
                    self.close()
                    predecoded = False
        cached = self.cache.get(k)
        if cached is not None:
            return cached
        if predecoded:
            if isinstance(raw, Exception):
                raise raw
            return self._remember(k, raw)
        raw = read_chunk_from_pack_bytes(self.key, pack_bytes, offset, expected_sha256)
        return self._remember(k, raw)

    def close(self) -> None:
        if self.pool is not None:
            self.pool.shutdown(wait=True, cancel_futures=True)
            self.pool = None
        self.refs = None
        self.next_ref = None
        if self.ahead is not None:
            self.ahead.clear()
        self.ahead = None
        self.staged = None


def build_kpack(
    key: bytes,
    new_chunks: List[Tuple[str, bytes]],  # [(chunk_sha256_hex, raw_bytes)]
    manifest: Dict[str, Any],
    uberblock_builder: Callable[[int, int, int], Dict[str, Any]],
) -> Tuple[bytes, Dict[str, Any], Dict[str, Tuple[int, int, int]]]:
    """Assemble an encrypted .kpack binary blob.

    Returns (pack_bytes, finalized_uberblock, chunk_loc_map) where
    chunk_loc_map[sha256_hex] = (offset_in_pack, raw_len, payload_len).
    """
    buf = bytearray()
    buf.extend(KPACK_MAGIC)
    buf.extend(struct.pack(">BH", COMP_ZLIB, FLAG_ENCRYPTED_AES256GCM))

    chunk_locs: Dict[str, Tuple[int, int, int]] = {}

    def append_chunk(ch_sha: str, raw: bytes, comp: bytes) -> None:
        off = len(buf)
        sha_bytes = bytes.fromhex(ch_sha)
        enc = _encrypt_blob(key, comp, sha_bytes)
        buf.extend(struct.pack(CHUNK_HDR_FMT, len(raw), len(enc), sha_bytes))
        buf.extend(enc)
        chunk_locs[ch_sha] = (off, len(raw), len(enc))

    workers = _compression_workers(new_chunks)
    index = 0
    if workers > 1:
        # zlib releases the GIL. Keep the same compression level and serialize
        # encryption and assembly in the original chunk order.
        from concurrent.futures import ThreadPoolExecutor

        def compress_batch(batch: List[Tuple[str, bytes]]) -> List[bytes]:
            return [zlib.compress(raw, level=6) for _, raw in batch]

        executor = None
        try:
            executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="keelstate-zlib")
            while index < len(new_chunks):
                end = min(len(new_chunks), index + workers * 16)
                window = new_chunks[index:end]
                batches = [window[i:i + 16] for i in range(0, len(window), 16)]
                try:
                    futures = [executor.submit(compress_batch, batch) for batch in batches]
                except RuntimeError:
                    # Thread creation can fail under resource pressure.
                    break
                pos = index
                for future in futures:
                    compressed = future.result()
                    for comp in compressed:
                        ch_sha, raw = new_chunks[pos]
                        append_chunk(ch_sha, raw, comp)
                        pos += 1
                    index = pos
        finally:
            if executor is not None:
                executor.shutdown(wait=True, cancel_futures=True)

    for ch_sha, raw in new_chunks[index:] if index else new_chunks:
        append_chunk(ch_sha, raw, zlib.compress(raw, level=6))

    # Populate chunk offsets in manifest for chunks stored in this pack (pack_idx == current_pack_idx)
    cur_idx = len(manifest["referenced_packs"]) - 1
    for fe in manifest["files"]:
        for c in fe["chunks"]:
            if c[1] == cur_idx and c[2] < 0:
                off, rlen, plen = chunk_locs[c[0]]
                c[2] = off
                c[3] = rlen
                c[4] = plen

    manifest_off = len(buf)
    enc_manifest = encode_manifest(key, manifest)
    manifest_len = len(enc_manifest)
    buf.extend(enc_manifest)

    uber_off = len(buf)
    # delta_bytes = total pack size (computed after uberblock + trailer)
    ub = uberblock_builder(manifest_off, manifest_len, 0)
    ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    # Re-finalize delta_bytes accurately (fixed width not needed; recompute once)
    total_est = uber_off + len(ub_bytes) + TRAILER_SIZE
    ub = uberblock_builder(manifest_off, manifest_len, total_est)
    ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    if uber_off + len(ub_bytes) + TRAILER_SIZE != total_est:
        ub = uberblock_builder(manifest_off, manifest_len, uber_off + len(ub_bytes) + TRAILER_SIZE)
        ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    uber_len = len(ub_bytes)
    buf.extend(ub_bytes)

    digest12 = hashlib.sha256(buf).digest()[:12]
    buf.extend(struct.pack(TRAILER_FMT, manifest_off, manifest_len, uber_off, uber_len, digest12, KPACK_END))
    return bytes(buf), ub, chunk_locs


def parse_kpack_trailer(tail_bytes: bytes) -> Tuple[int, int, int, int, bytes]:
    if len(tail_bytes) < TRAILER_SIZE:
        raise VerificationError("Pack trailer truncated")
    t = tail_bytes[-TRAILER_SIZE:]
    m_off, m_len, u_off, u_len, dig12, magic = struct.unpack(TRAILER_FMT, t)
    if magic != KPACK_END:
        raise VerificationError(f"Bad pack trailer magic: {magic!r}")
    return m_off, m_len, u_off, u_len, dig12


def read_chunk_from_pack_bytes(key: bytes, pack_bytes: bytes, offset: int, expected_sha256: str) -> bytes:
    if offset + CHUNK_HDR_SIZE > len(pack_bytes):
        raise VerificationError(f"Chunk offset {offset} out of bounds")
    raw_len, payload_len, sha_bytes = struct.unpack_from(CHUNK_HDR_FMT, pack_bytes, offset)
    if sha_bytes.hex() != expected_sha256:
        raise VerificationError(f"Chunk header hash mismatch at offset {offset}")
    enc_start = offset + CHUNK_HDR_SIZE
    enc_end = enc_start + payload_len
    if enc_end > len(pack_bytes):
        raise VerificationError(f"Chunk payload truncated at offset {offset}")
    comp = _decrypt_blob(key, pack_bytes[enc_start:enc_end], sha_bytes)
    raw = zlib.decompress(comp)
    if len(raw) != raw_len or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise VerificationError(f"Chunk SHA-256 verification failed for {expected_sha256[:12]}")
    return raw


# ---------------- Main PITR Engine ----------------

class PitrStore:
    """Keelstate Uberblock Ring + Encrypted CAS Packfile PITR engine."""

    def __init__(
        self,
        s3: MeteredS3,
        base_prefix: str,
        dataset: str,
        master_key: str,
        host_id: str,
        epoch_store: Optional[Any] = None,
    ) -> None:
        self.s3 = s3
        self.base_prefix = base_prefix.strip("/")
        self.dataset = validate_dataset_id(dataset)
        self.key = derive_pitr_key(master_key, dataset)
        self.host_id = host_id
        self.epoch_store = epoch_store

    def ring_key(self) -> str:
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/ring.json"

    def packs_prefix(self) -> str:
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/packs/"

    def handover_baseline_key(self) -> str:
        """v0.1.1 wrote frozen entries here during a handover; main no longer maintains it."""
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/handover-baseline.json"

    def _legacy_baseline_packs(self, verified_manifests: Optional[Set[str]] = None) -> Set[str]:
        """Packs still referenced by an open v0.1.1 handover baseline. Fail closed on anything unreadable."""
        st, _, data = self.s3.get(self.handover_baseline_key())
        if st == 404:
            return set()
        if not (200 <= st < 300):
            raise GCAbortError(f"Fail-closed GC abort: cannot read legacy handover baseline (HTTP {st})")
        try:
            base = json.loads(data.decode("utf-8"))
        except Exception as exc:
            raise GCAbortError(f"Fail-closed GC abort: corrupt legacy handover baseline: {exc}") from exc
        if not isinstance(base, dict) or not verify_canonical_sha256(base):
            raise GCAbortError("Fail-closed GC abort: legacy handover baseline checksum mismatch")
        if (base.get("schema_version") != SCHEMA_VERSION or base.get("dataset") != self.dataset
                or not isinstance(base.get("open"), bool) or not isinstance(base.get("entries"), list)):
            raise GCAbortError("Fail-closed GC abort: invalid legacy handover baseline structure")
        if not base["open"]:
            return set()
        cache = verified_manifests if verified_manifests is not None else set()
        packs: Set[str] = set()
        for e in base["entries"]:
            if not isinstance(e, dict) or not verify_canonical_sha256(e):
                raise GCAbortError("Fail-closed GC abort: corrupt entry in legacy handover baseline")
            try:
                ident = e["sha256"]
                if ident in cache:
                    continue  # An identical committed entry was verified; its packs are already in live_packs.
                m = self.fetch_manifest(e)
                pk = e["cas_root"]["pack_key"]
                refs = m.get("referenced_packs", [])
                if not isinstance(pk, str) or not isinstance(refs, list) or not all(isinstance(x, str) for x in refs):
                    raise ValueError("invalid pack references")
            except Exception as exc:
                raise GCAbortError(
                    f"Fail-closed GC abort: cannot verify legacy baseline TXG {e.get('txg')}: {exc}"
                ) from exc
            packs.add(pk)
            packs.update(refs)
        return packs

    def pending_prefix(self) -> str:
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/pending/"

    def _mark_pending(self, pack_key: str) -> str:
        """R-05: record an in-flight publication before the pack PUT; prune never sweeps a marked pack."""
        marker = f"{self.pending_prefix()}{os.urandom(8).hex()}.json"
        body = json.dumps({"pack_key": pack_key, "host_id": self.host_id, "created_at": format_rfc3339()}).encode()
        st, _, err = self.s3.put(marker, body, content_type="application/json")
        if not (200 <= st < 300):
            raise PitrError(f"Failed to write pending-publication marker {marker} (HTTP {st}); refusing to upload pack")
        return marker

    def _clear_pending(self, marker: Optional[str]) -> None:
        if not marker:
            return
        try:
            self.s3.delete(marker)
        except Exception:
            pass  # stale markers expire after PENDING_MARKER_TTL_SECS

    def _pending_packs(self, now_dt: datetime.datetime) -> Tuple[Set[str], List[str]]:
        """Return (pack keys protected by live markers, stale marker keys). Fail closed on unreadable markers."""
        protected: Set[str] = set()
        stale: List[str] = []
        prefix = self.pending_prefix()
        for obj in self.s3.list_objects_meta(prefix):
            # Only our own marker names (<16 hex>.json) are markers. Anything else (e.g. a legacy
            # dataset nested under pending/) is left untouched and never deleted.
            if not _MARKER_NAME_RE.match(obj["key"][len(prefix):]):
                continue
            # Markers are not expired automatically: a writer paused longer than any TTL could
            # otherwise publish a pack whose marker and pack were already swept.
            st, _, data = self.s3.get(obj["key"])
            if st == 404:
                continue
            if not (200 <= st < 300):
                raise GCAbortError(f"Fail-closed GC abort: cannot read pending marker {obj['key']} (HTTP {st})")
            try:
                pk = json.loads(data.decode("utf-8"))["pack_key"]
            except Exception as exc:
                raise GCAbortError(f"Fail-closed GC abort: corrupt pending marker {obj['key']}: {exc}") from exc
            if not isinstance(pk, str) or not pk.endswith(".kpack"):
                raise GCAbortError(f"Fail-closed GC abort: pending marker {obj['key']} has invalid pack_key {pk!r}")
            protected.add(pk)
        return protected, stale

    def _assert_ring_intact(
        self,
        ring: Optional[Dict[str, Any]],
        warnings: List[str],
        op: str,
        checked_entries: Optional[Tuple[List[Dict[str, Any]], List[str]]] = None,
    ) -> None:
        """R-06: writers fail closed on a corrupt ring instead of rewriting it with a fresh checksum."""
        if ring is None:
            return
        problems = list(warnings)
        _, e_warns = checked_entries if checked_entries is not None else self._valid_entries(ring)
        problems.extend(e_warns)
        txgs = [int(e.get("txg", -1)) for e in ring.get("entries", []) if isinstance(e, dict)]
        if len(txgs) != len(set(txgs)):
            problems.append("duplicate TXG numbers in ring")
        if not txgs and int(ring.get("head_txg", 0) or 0) > 0:
            problems.append(f"head_txg {ring.get('head_txg')} but ring has no entries")
        if txgs and int(ring.get("head_txg", -1)) != max(txgs):
            problems.append(f"head_txg {ring.get('head_txg')} != max entry txg {max(txgs)}")
        if problems:
            raise RingCorruptError(
                f"{op} refused: ring.json for {self.dataset} failed integrity verification ("
                + "; ".join(problems)
                + "); ring left unchanged, repair explicitly"
            )

    def pack_key(self, gen_id: str, txg: int, merkle_root: str) -> str:
        # history-fix: random per-attempt suffix. The key used to be fully determined by
        # (gen, txg, merkle[:8]); merkle ignores mtime_ns, so a retry after a crash between the
        # pack PUT and the ring CAS could collide with an orphan pack whose manifest differs,
        # get HTTP 412, and publish offsets of a different pack (unreadable head).
        return f"{self.packs_prefix()}{gen_id}/{txg:08x}-{merkle_root[:8]}-{os.urandom(4).hex()}.kpack"

    # ---- Epoch Fencing ----

    def _verify_epoch_lease(self, expected_epoch: Optional[int]) -> int:
        """Verify caller holds the active epoch lease if epoch_store is configured."""
        if self.epoch_store is None:
            return int(expected_epoch or 1)
        owner, _ = self.epoch_store.get_owner(self.dataset)
        if owner is None:
            if expected_epoch is not None and expected_epoch > 0:
                raise EpochFencedError(f"No owner lease in R2 for {self.dataset}; expected epoch {expected_epoch}")
            return 1
        cur_epoch = int(owner.get("epoch", 0))
        cur_owner = str(owner.get("owner", ""))
        if expected_epoch is not None and cur_epoch != expected_epoch:
            raise EpochFencedError(
                f"Epoch fenced for {self.dataset}: local epoch={expected_epoch}, remote epoch={cur_epoch} (owner={cur_owner})"
            )
        if cur_owner and cur_owner != self.host_id:
            raise EpochFencedError(
                f"Host fenced for {self.dataset}: local host={self.host_id}, remote owner={cur_owner} (epoch={cur_epoch})"
            )
        return cur_epoch

    # ---- Ring Read / CAS Write ----

    def read_ring(self, verify: bool = True) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str]]:
        """Read ring.json (1 Class B GET). Returns (ring_dict, etag, warnings)."""
        ring, etag, warnings, _ = self._read_ring(verify=verify, combine=False)
        return ring, etag, warnings

    def _read_ring(
        self, verify: bool, combine: bool
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str], Optional[Tuple[bool, List[Dict[str, Any]], List[str]]]]:
        st, etag, data = self.s3.get(self.ring_key())
        if st == 404:
            return None, None, [], None
        if not (200 <= st < 300):
            raise _pitr_http_error(f"Failed to read ring.json (HTTP {st}): {data.decode(errors='replace')[:200]}", st)
        ring = json.loads(data.decode("utf-8"))
        warnings: List[str] = []
        scope = _RING_VERIFY_SCOPE.get()
        if scope is not None:
            _clear_ring_verification(scope)
        use_combined = combine or (
            scope is not None
            and getattr(self.read_ring, "__func__", None) is PitrStore.read_ring
            and getattr(self._valid_entries, "__func__", None) is PitrStore._valid_entries
        )
        combined = _combined_ring_verification(ring) if verify and use_combined else None
        if scope is not None and combined is not None:
            scope.update(store=self, ring=ring, entries=ring["entries"], combined=combined)
        if verify and not (combined[0] if combined is not None else verify_canonical_sha256(ring)):
            warnings.append("ring.json envelope sha256 mismatch")
        return ring, etag, warnings, combined

    def _read_ring_with_entries(
        self,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str], Optional[Tuple[bool, List[Dict[str, Any]], List[str]]]]:
        # Preserve customized readers and validators.
        if (getattr(self.read_ring, "__func__", None) is not PitrStore.read_ring
                or getattr(self._valid_entries, "__func__", None) is not PitrStore._valid_entries):
            ring, etag, warnings = self.read_ring(verify=True)
            return ring, etag, warnings, None
        ring, etag, warnings, combined = self._read_ring(verify=True, combine=True)
        return ring, etag, warnings, combined

    def _valid_entries(self, ring: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[str]]:
        """Return valid Uberblocks (ascending by txg), skipping any corrupt entries with warnings."""
        scope = _RING_VERIFY_SCOPE.get()
        if (scope and scope.get("store") is self and scope.get("ring") is ring
                and scope.get("entries") is ring.get("entries")):
            return self._sorted_verified_entries(scope["combined"])
        valid: List[Dict[str, Any]] = []
        warnings: List[str] = []
        for entry in ring.get("entries", []):
            if verify_canonical_sha256(entry):
                valid.append(entry)
            else:
                warnings.append(f"Corrupt Uberblock skipped: txg={entry.get('txg')}")
        valid.sort(key=lambda e: int(e["txg"]))
        return valid, warnings

    @staticmethod
    def _sorted_verified_entries(
        combined: Tuple[bool, List[Dict[str, Any]], List[str]],
    ) -> Tuple[List[Dict[str, Any]], List[str]]:
        valid = list(combined[1])
        valid.sort(key=lambda e: int(e["txg"]))
        return valid, list(combined[2])

    @staticmethod
    def _ring_owner_epoch(ring: Optional[Dict[str, Any]]) -> int:
        if not ring:
            return 0
        return max(int(ring.get(k) or 0) for k in ("owner_epoch", "writer_epoch", "head_epoch"))

    @staticmethod
    def _ring_generation(ring: Optional[Dict[str, Any]]) -> int:
        if not ring:
            return 0
        return int(ring.get("generation", 0) or 0)

    def _assert_ring_epoch_monotonic(self, prev_ring: Optional[Dict[str, Any]], epoch: int) -> None:
        if prev_ring is not None:
            ring_ep = max(int(prev_ring.get("head_epoch", 0) or 0), self._ring_owner_epoch(prev_ring))
            if ring_ep > epoch:
                raise EpochFencedError(
                    f"Ring epoch regression blocked for {self.dataset}: local epoch={epoch} < ring owner_epoch={ring_ep}"
                )

    def _check_existing_pack_identical(self, pack_key: str, pack_bytes: bytes) -> None:
        """On HTTP 412 for a pack PUT, accept only if the stored object is byte-identical."""
        gst, _, existing = self.s3.get(pack_key)
        if not (200 <= gst < 300) or existing != pack_bytes:
            raise PitrError(
                f"Pack key collision with different content at {pack_key} (existing HTTP {gst}); refusing to publish"
            )

    def _owner_epoch_now(self) -> Optional[int]:
        if getattr(self, "_owner_epoch_override", None) is not None:
            return int(self._owner_epoch_override)
        if self.epoch_store is None:
            return None
        try:
            owner, _ = self.epoch_store.get_owner(self.dataset)
        except Exception as exc:
            raise PitrError(f"Failed to read authoritative owner.json epoch for {self.dataset}: {exc}") from exc
        if owner is None:
            return None
        return int(owner.get("epoch", 0) or 0)

    @staticmethod
    def _handover_abandon_secs(abandon_secs: Optional[float] = None) -> float:
        if abandon_secs is None:
            abandon_secs = os.environ.get("KEELSTATE_HANDOVER_ABANDON_SECS", "30")
        try:
            seconds = float(abandon_secs)
            return max(0.0, seconds) if math.isfinite(seconds) else 30.0
        except ValueError:
            return 30.0

    def recover_abandoned_handover(self, abandon_secs: Optional[float] = None) -> Dict[str, Any]:
        """Clear an abandoned handover_pending flag via conditional If-Match CAS on ring.json.

        Verifies ring integrity before writing, preserves all stored entries, advances
        generation, and reports recovered=True only when the CAS PUT actually commits.
        """
        thresh = self._handover_abandon_secs(abandon_secs)
        for _ in range(8):
            ring, etag, warns = self.read_ring(verify=True)
            if ring is None or not ring.get("handover_pending"):
                return {"recovered": False, "reason": "not_pending"}
            self._assert_ring_intact(ring, warns, "handover recovery")
            started = ring.get("handover_started_at")
            if started is not None and (time.time() - float(started)) < thresh:
                return {"recovered": False, "reason": "handover_active"}
            if not etag:
                raise PitrError("Missing ETag on ring.json; refusing unconditional handover recovery PUT")
            updated = dict(ring)
            updated.pop("handover_pending", None)
            updated.pop("handover_id", None)
            updated.pop("handover_started_at", None)
            cur_ep = max(self._ring_owner_epoch(ring), self._owner_epoch_now() or 0)
            updated["owner_epoch"] = cur_ep
            updated["writer_epoch"] = cur_ep
            updated["generation"] = self._ring_generation(ring) + 1
            updated["fence_nonce"] = os.urandom(8).hex()
            updated["sha256"] = compute_canonical_sha256(updated)
            body = canonical_json_bytes(updated, omit_sha256=False)
            st, _, err = self.s3.put(self.ring_key(), body, if_match=etag, content_type="application/json")
            if st in (200, 201, 204):
                return {"recovered": True, "generation": updated["generation"], "owner_epoch": cur_ep}
            if st == 412:
                continue
            raise _pitr_http_error(f"Failed to recover abandoned PITR handover (HTTP {st})", st)
        raise PitrError("Could not recover abandoned PITR handover after repeated conflicts")

    def prepare_ring_handover(self, only_if_exists: bool = False) -> Dict[str, Any]:
        """Freeze ring.json in a single conditional CAS before owner.json advances.

        Changing ring.json's ETag before promote_epoch guarantees any in-flight conditional
        PUT from the previous owner fails with HTTP 412. When only_if_exists=True and
        ring.json is 404, returns prepared=False with 0 PUTs.
        """
        thresh = self._handover_abandon_secs()
        deadline = time.monotonic() + max(10.0, thresh + 5.0)
        cas_retries = 0
        max_cas_retries = 16
        while time.monotonic() < deadline:
            ring, etag, warns = self.read_ring(verify=True)
            if ring is None:
                if only_if_exists:
                    return {"prepared": False, "exists": False}
                handover_id = os.urandom(8).hex()
                frozen = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "head_txg": 0,
                    "head_epoch": 0,
                    "owner_epoch": 0,
                    "writer_epoch": 0,
                    "generation": 1,
                    "active_generation": None,
                    "updated_at": format_rfc3339(),
                    "max_entries": DEFAULT_MAX_RING_ENTRIES,
                    "entries": [],
                    "handover_pending": True,
                    "handover_id": handover_id,
                    "handover_started_at": time.time(),
                    "fence_nonce": os.urandom(8).hex(),
                }
                frozen["sha256"] = compute_canonical_sha256(frozen)
                st, _, err = self.s3.put(
                    self.ring_key(),
                    canonical_json_bytes(frozen, omit_sha256=False),
                    if_none_match="*",
                    content_type="application/json",
                )
            else:
                self._assert_ring_intact(ring, warns, "handover prepare")
                if ring.get("handover_pending"):
                    started = ring.get("handover_started_at")
                    if started is None or (time.time() - float(started)) >= thresh:
                        rec = self.recover_abandoned_handover()
                        if rec.get("recovered") or rec.get("reason") == "not_pending":
                            continue
                    if time.monotonic() >= deadline:
                        raise PitrError("Could not prepare PITR ring handover: another handover is still active")
                    time.sleep(0.25)
                    continue
                if not etag:
                    raise PitrError("Missing ETag on ring.json; refusing unconditional handover prepare PUT")
                handover_id = os.urandom(8).hex()
                cur_ep = self._ring_owner_epoch(ring)
                frozen = dict(ring)
                frozen["owner_epoch"] = cur_ep
                frozen["writer_epoch"] = cur_ep
                frozen["generation"] = self._ring_generation(ring) + 1
                frozen["handover_pending"] = True
                frozen["handover_id"] = handover_id
                frozen["handover_started_at"] = time.time()
                frozen["fence_nonce"] = os.urandom(8).hex()
                frozen["sha256"] = compute_canonical_sha256(frozen)
                st, _, err = self.s3.put(
                    self.ring_key(),
                    canonical_json_bytes(frozen, omit_sha256=False),
                    if_match=etag,
                    content_type="application/json",
                )
            if st in (200, 201, 204):
                return {"prepared": True, "exists": True, "handover_id": handover_id, "generation": frozen["generation"]}
            if st == 412:
                cas_retries += 1
                if cas_retries >= max_cas_retries or time.monotonic() >= deadline:
                    raise PitrError("Could not prepare PITR ring handover after repeated conflicts")
                time.sleep(min(0.25, 0.05 * cas_retries))
                continue
            raise PitrError(f"Failed to prepare PITR ring handover (HTTP {st})")

        raise PitrError("Timed out preparing PITR ring handover")

    def ensure_handover_freeze(
        self,
        handover_id: Optional[str],
        only_if_exists: bool = False,
        min_remaining_secs: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Verify our handover freeze is still active and fresh; if expired/recovered, re-acquire via CAS.

        Re-acquiring bumps ring.json's ETag & generation via conditional PUT If-Match BEFORE
        owner.json advances, making any stalled old-owner If-Match PUT fail with HTTP 412.
        """
        thresh = self._handover_abandon_secs()
        min_rem = (thresh * 0.5) if min_remaining_secs is None else max(0.0, float(min_remaining_secs))
        ring, _, warns = self.read_ring(verify=True)
        if ring is None:
            if only_if_exists:
                return {"prepared": False, "exists": False, "handover_id": None, "reacquired": False}
            res = self.prepare_ring_handover(only_if_exists=False)
            res["reacquired"] = True
            return res
        self._assert_ring_intact(ring, warns, "handover freeze verify")
        if (
            handover_id
            and ring.get("handover_pending")
            and ring.get("handover_id") == handover_id
        ):
            started = ring.get("handover_started_at")
            if started is not None and (thresh - (time.time() - float(started))) >= min_rem:
                return {
                    "prepared": True,
                    "exists": True,
                    "handover_id": handover_id,
                    "generation": self._ring_generation(ring),
                    "reacquired": False,
                }
        # Freeze expired, was recovered by another host, or is close to expiry: atomically re-acquire.
        res = self.prepare_ring_handover(only_if_exists=only_if_exists)
        res["reacquired"] = True
        return res

    def abort_ring_handover(self, handover_id: Optional[str]) -> Dict[str, Any]:
        """Unfreeze ring.json via conditional CAS if promote_epoch failed and this handover still owns the freeze."""
        if not handover_id:
            return {"aborted": False}
        for _ in range(8):
            ring, etag, warns = self.read_ring(verify=True)
            if ring is None or not ring.get("handover_pending") or ring.get("handover_id") != handover_id:
                return {"aborted": False}
            self._assert_ring_intact(ring, warns, "handover abort")
            if not etag:
                raise PitrError("Missing ETag on ring.json; refusing unconditional handover abort PUT")
            cur_ep = max(self._ring_owner_epoch(ring), self._owner_epoch_now() or 0)
            unfrozen = dict(ring)
            unfrozen.pop("handover_pending", None)
            unfrozen.pop("handover_id", None)
            unfrozen.pop("handover_started_at", None)
            unfrozen["owner_epoch"] = cur_ep
            unfrozen["writer_epoch"] = cur_ep
            unfrozen["generation"] = self._ring_generation(ring) + 1
            unfrozen["fence_nonce"] = os.urandom(8).hex()
            unfrozen["sha256"] = compute_canonical_sha256(unfrozen)
            st, _, err = self.s3.put(
                self.ring_key(),
                canonical_json_bytes(unfrozen, omit_sha256=False),
                if_match=etag,
                content_type="application/json",
            )
            if st in (200, 201, 204):
                return {"aborted": True, "generation": unfrozen["generation"]}
            if st == 412:
                continue
            raise PitrError(f"Failed to abort PITR ring handover (HTTP {st})")
        raise PitrError("Could not abort PITR ring handover after repeated conflicts")

    def fence_ring_after_handover(
        self,
        owner_epoch: Optional[int] = None,
        handover_id: Optional[str] = None,
        only_if_exists: bool = False,
        allow_catchup: bool = False,
    ) -> Dict[str, Any]:
        """Advance ring owner_epoch + generation and clear handover_pending via conditional CAS.

        Never rolls back committed entries in ring.json. Refuses to regress owner_epoch or
        steal a different active handover_id.
        """
        prev_override = getattr(self, "_owner_epoch_override", None)
        if owner_epoch is not None:
            self._owner_epoch_override = int(owner_epoch)
        try:
            return self._fence_ring_after_handover_inner(handover_id=handover_id, only_if_exists=only_if_exists, allow_catchup=allow_catchup)
        finally:
            self._owner_epoch_override = prev_override

    def _fence_ring_after_handover_inner(
        self,
        handover_id: Optional[str] = None,
        only_if_exists: bool = False,
        allow_catchup: bool = False,
    ) -> Dict[str, Any]:
        for _ in range(8):
            ring, etag, warns = self.read_ring(verify=True)
            target_ep = self._owner_epoch_now()
            if ring is None:
                if only_if_exists:
                    return {"fenced": False, "created": False}
                ep = int(target_ep or 0)
                empty = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "head_txg": 0,
                    "head_epoch": 0,
                    "owner_epoch": ep,
                    "writer_epoch": ep,
                    "generation": 1,
                    "active_generation": None,
                    "updated_at": format_rfc3339(),
                    "max_entries": DEFAULT_MAX_RING_ENTRIES,
                    "entries": [],
                    "fence_nonce": os.urandom(8).hex(),
                }
                empty["sha256"] = compute_canonical_sha256(empty)
                body = canonical_json_bytes(empty, omit_sha256=False)
                st, _, err = self.s3.put(self.ring_key(), body, if_none_match="*", content_type="application/json")
                if st in (200, 201, 204):
                    return {"fenced": True, "created": True, "generation": 1, "owner_epoch": ep}
                if st == 412:
                    continue
                raise _pitr_http_error(f"Failed to create PITR fence ring (HTTP {st})", st)
            self._assert_ring_intact(ring, warns, "handover fence")
            ring_ep = self._ring_owner_epoch(ring)
            if target_ep is not None and ring_ep > int(target_ep) and not allow_catchup:
                raise EpochFencedError(
                    f"PITR ring fence refused: ring owner_epoch={ring_ep} > target_epoch={target_ep}"
                )
            if ring.get("handover_pending"):
                ring_hid = ring.get("handover_id")
                if handover_id is not None and ring_hid is not None and ring_hid != handover_id:
                    raise PitrError("PITR ring fence refused: ring belongs to a different active handover")
                if handover_id is None and ring_hid is not None:
                    started = ring.get("handover_started_at")
                    expired = started is None or (time.time() - float(started)) >= self._handover_abandon_secs()
                    advanced = target_ep is not None and int(target_ep) > ring_ep
                    if not (expired or advanced):
                        raise PitrError("PITR ring fence refused: ring belongs to another active handover")
            # R4-02: ALWAYS execute the conditional PUT (generation++, new fence_nonce, new ETag)
            # even when ring_ep == target_ep, so a repeated/idempotent fence invalidates any in-flight
            # conditional PUT that read the pre-fence ETag.
            if not etag:
                raise PitrError("Missing ETag on ring.json; refusing unconditional handover fence PUT")
            fenced = dict(ring)
            new_ep = max(ring_ep, int(target_ep or 0))
            fenced["owner_epoch"] = new_ep
            fenced["writer_epoch"] = new_ep
            fenced["generation"] = self._ring_generation(ring) + 1
            fenced.pop("handover_pending", None)
            fenced.pop("handover_id", None)
            fenced.pop("handover_started_at", None)
            fenced["fence_nonce"] = os.urandom(8).hex()
            fenced["sha256"] = compute_canonical_sha256(fenced)
            body = canonical_json_bytes(fenced, omit_sha256=False)
            st, _, err = self.s3.put(self.ring_key(), body, if_match=etag, content_type="application/json")
            if st in (200, 201, 204):
                return {"fenced": True, "created": False, "generation": fenced["generation"], "owner_epoch": new_ep}
            if st == 412:
                continue
            raise _pitr_http_error(f"Failed to fence PITR ring (HTTP {st})", st)
        raise PitrError("Could not fence PITR ring after repeated conflicts")

    def _read_unfrozen_ring_for_write(self, context: str) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str]]:
        """Read ring.json for a non-handover mutator, recovering an expired handover in a bounded loop."""
        for _ in range(4):
            ring, prev_etag, warns = self.read_ring(verify=True)
            if context != "prune":
                self._assert_ring_intact(ring, warns, context)
            if ring is None or not ring.get("handover_pending"):
                return ring, prev_etag, warns
            rec = self.recover_abandoned_handover()
            if rec.get("recovered") or rec.get("reason") == "not_pending":
                continue
            raise RingConflictError(
                f"PITR ring handover is in progress for {self.dataset}; refusing {context}"
            )
        raise RingConflictError(
            f"PITR ring handover remained active for {self.dataset}; refusing {context}"
        )

    def _read_prune_ring(
        self,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str], Optional[Tuple[bool, List[Dict[str, Any]], List[str]]]]:
        if (getattr(self._read_unfrozen_ring_for_write, "__func__", None) is not PitrStore._read_unfrozen_ring_for_write
                or getattr(self.read_ring, "__func__", None) is not PitrStore.read_ring
                or getattr(self._valid_entries, "__func__", None) is not PitrStore._valid_entries):
            ring, etag, warnings = self._read_unfrozen_ring_for_write("prune")
            return ring, etag, warnings, None
        # Same recovery loop as _read_unfrozen_ring_for_write for prune.
        for _ in range(4):
            ring, prev_etag, warns, combined = self._read_ring_with_entries()
            if ring is None or not ring.get("handover_pending"):
                return ring, prev_etag, warns, combined
            rec = self.recover_abandoned_handover()
            if rec.get("recovered") or rec.get("reason") == "not_pending":
                continue
            raise RingConflictError(f"PITR ring handover is in progress for {self.dataset}; refusing prune")
        raise RingConflictError(f"PITR ring handover remained active for {self.dataset}; refusing prune")

    def _prune_manifest_key(self, e: Dict[str, Any]) -> Optional[Tuple[Any, ...]]:
        try:
            cr = e.get("cas_root")
            if e.get("backend") != "cas_pack" or not isinstance(cr, dict):
                return None
            pk = cr.get("pack_key")
            if type(pk) is not str:
                return None
            return (pk, int(cr["manifest_offset"]), int(cr["manifest_length"]))
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
            return None

    def _check_prune_ring(
        self, ring: Dict[str, Any], valid: List[Dict[str, Any]], entry_warnings: List[str], op: str
    ) -> None:
        if getattr(self._assert_ring_intact, "__func__", None) is PitrStore._assert_ring_intact:
            self._assert_ring_intact(ring, [], op, checked_entries=(valid, entry_warnings))
        else:
            self._assert_ring_intact(ring, [], op)

    def _put_ring_cas(
        self,
        ring: Dict[str, Any],
        prev_etag: Optional[str],
        prev_ring: Optional[Dict[str, Any]] = None,
    ) -> str:
        scope = _RING_VERIFY_SCOPE.get()
        if scope is not None:
            _clear_ring_verification(scope)
        # Never allow a non-handover mutator to bypass or clear an active handover freeze.
        if (prev_ring is not None and prev_ring.get("handover_pending")) or ring.get("handover_pending"):
            raise RingConflictError(
                f"PITR ring handover is in progress for {self.dataset}; refusing non-handover CAS PUT"
            )
        if prev_ring is not None and not prev_etag:
            raise PitrError("Missing ETag on existing ring.json; refusing unconditional CAS PUT")
        # Re-verify authoritative owner.json lease immediately before CAS commit to close upload-time TOCTOU
        if self.epoch_store is not None:
            cur_ep = int(self._verify_epoch_lease(int(ring.get("head_epoch", 0) or 0)))
        else:
            cur_ep = int(ring.get("head_epoch", 0) or 0)
        if prev_ring is not None:
            self._assert_ring_epoch_monotonic(prev_ring, cur_ep)
            prev_gen = self._ring_generation(prev_ring)
        else:
            prev_gen = self._ring_generation(ring)
        ring["owner_epoch"] = cur_ep
        ring["writer_epoch"] = cur_ep
        ring["generation"] = prev_gen + 1
        ring.pop("handover_pending", None)
        ring.pop("handover_id", None)
        ring.pop("handover_started_at", None)
        ring["sha256"] = compute_canonical_sha256(ring)
        body = canonical_json_bytes(ring, omit_sha256=False)
        # Set only once the conditional PUT is about to be sent; an interrupt before this point
        # (e.g. during the lease read) is a confirmed non-commit.
        self._ring_put_dispatched = True
        if prev_etag is None:
            st, new_etag, err = self.s3.put(
                self.ring_key(), body, if_none_match="*", content_type="application/json"
            )
        else:
            st, new_etag, err = self.s3.put(
                self.ring_key(), body, if_match=prev_etag, content_type="application/json"
            )
        if st == 412:
            raise RingConflictError(f"CAS conflict (HTTP 412) updating {self.ring_key()}")
        if not (200 <= st < 300):
            raise PitrError(f"Failed to PUT ring.json (HTTP {st}): {err.decode(errors='replace')[:200]}")
        return new_etag or ""

    # ---- Selector Resolution (--at) ----

    def resolve_selector(self, ring: Dict[str, Any], selector: str) -> Tuple[Dict[str, Any], List[str]]:
        entries, warnings = self._valid_entries(ring)
        if not entries:
            raise SelectorError("No valid Uberblocks found in ring")
        sel = selector.strip()
        if sel in ("latest", "head"):
            return entries[-1], warnings

        # TXG selector: "txg:42" or bare integer "42"
        m_txg = re.fullmatch(r"(?:txg:)?(\d+)", sel, re.IGNORECASE)
        if m_txg:
            want = int(m_txg.group(1))
            for e in entries:
                if int(e["txg"]) == want:
                    return e, warnings
            raise SelectorError(f"TXG {want} not found in ring")

        # Hash selector: "root:<hex>" or "sha256:<hex>"
        m_hash = re.fullmatch(r"(?:root|sha256):([0-9a-fA-F]{8,64})", sel, re.IGNORECASE)
        if m_hash:
            pfx = m_hash.group(1).lower()
            matches = [
                e for e in entries
                if e.get("merkle_root", "").lower().startswith(pfx)
                or e.get("sha256", "").lower().startswith(pfx)
            ]
            if len(matches) == 1:
                return matches[0], warnings
            if len(matches) > 1:
                raise SelectorError(f"Ambiguous hash prefix {pfx!r} matched {len(matches)} Uberblocks")
            raise SelectorError(f"No Uberblock matching hash prefix {pfx!r}")

        # Time selector: relative ("-30m", "-6h", "-3d") or RFC3339
        if re.fullmatch(r"-\d+(?:\.\d+)?[smhdw]", sel.lower()):
            delta = parse_duration_secs(sel)
            target_dt = now_utc() + datetime.timedelta(seconds=delta)
        else:
            try:
                target_dt = parse_rfc3339(sel)
            except Exception as e:
                raise SelectorError(f"Unrecognized --at selector {selector!r}: {e}") from e

        # PITR floor: latest valid Uberblock with timestamp <= target_dt
        cand: Optional[Dict[str, Any]] = None
        for e in entries:
            edt = parse_rfc3339(e["timestamp"])
            if edt <= target_dt:
                cand = e
        if cand is None:
            raise SelectorError(f"No Uberblock at or before {format_rfc3339(target_dt)}")
        return cand, warnings

    # ---- Manifest Fetch (Range-GET) ----

    def fetch_manifest(
        self,
        ub: Dict[str, Any],
        *,
        pack_cache: Optional[Dict[str, bytes]] = None,
        _etag_out: Optional[List[Optional[str]]] = None,
    ) -> Dict[str, Any]:
        cr = ub.get("cas_root")
        if ub.get("backend") != "cas_pack" or not cr:
            raise PitrError(f"Unsupported backend in TXG {ub.get('txg')}: {ub.get('backend')}")
        off = int(cr["manifest_offset"])
        length = int(cr["manifest_length"])
        new_chunks = cr.get("new_chunks")
        if (pack_cache is not None and type(new_chunks) is int and new_chunks > 0
                and off >= 0 and length > 0):
            # Full verification and restore need this immutable pack anyway.
            # Fetch it once and extract the manifest from the same bytes.
            st, _, data = self.s3.get(cr["pack_key"])
            if st == 200:
                manifest_data = data[off:off + length]
                if len(manifest_data) != length:
                    raise VerificationError(
                        f"Manifest length mismatch: got {len(manifest_data)}, expected {length}"
                    )
                manifest = decode_manifest(self.key, manifest_data)
                pack_cache[cr["pack_key"]] = data
                return manifest
            raise VerificationError(f"Failed to GET manifest from {cr['pack_key']} (HTTP {st})")
        st, manifest_etag, data = self.s3.get(cr["pack_key"], byte_range=(off, off + length - 1))
        if st not in (200, 206):
            raise VerificationError(f"Failed to Range-GET manifest from {cr['pack_key']} (HTTP {st})")
        if st == 200 and len(data) > length:
            data = data[off : off + length]
        if len(data) != length:
            raise VerificationError(f"Manifest length mismatch: got {len(data)}, expected {length}")
        manifest = decode_manifest(self.key, data)
        if _etag_out is not None:
            _etag_out.append(manifest_etag)
        return manifest

    def _fetch_full_manifest(self, ub: Dict[str, Any], pack_cache: Dict[str, bytes]) -> Dict[str, Any]:
        # Preserve callers and subclasses that customize manifest fetching.
        fetch = self.fetch_manifest
        if getattr(fetch, "__func__", None) is PitrStore.fetch_manifest:
            return fetch(ub, pack_cache=pack_cache)
        return fetch(ub)

    # ---- Workspace Scanner & Snapshot ----

    def _scan_workspace(self, source_dir: str, excludes: Optional[Set[str]] = None) -> List[Tuple[str, str, int, int, int]]:
        """Walk source_dir returning sorted [(rel_posix, abs_path, mode, mtime_ns, size)]."""
        ex_dirs = set(DEFAULT_EXCLUDE_DIRS)
        if excludes:
            ex_dirs.update(excludes)
        found: List[Tuple[str, str, int, int, int]] = []
        src_root = os.path.abspath(source_dir)
        src_prefix_len = len(src_root) if src_root.endswith(os.sep) else len(src_root) + 1
        if not os.path.isdir(src_root):
            raise PitrError(f"Snapshot source directory does not exist or is not a directory: {source_dir}")

        def _walk_error(err: OSError) -> None:
            raise PitrError(f"Snapshot source scan failed at {getattr(err, 'filename', '?')}: {err}") from err

        for dirpath, dirnames, filenames in os.walk(src_root, followlinks=False, onerror=_walk_error):
            # Never exclude .git; filter only excluded dirs
            dirnames[:] = sorted(d for d in dirnames if d not in ex_dirs)
            for fn in sorted(filenames):
                if fn in DEFAULT_EXCLUDE_NAMES:
                    continue
                _, ext = os.path.splitext(fn)
                if ext in DEFAULT_EXCLUDE_EXTS:
                    continue
                ap = os.path.join(dirpath, fn)
                try:
                    st = os.lstat(ap)
                except FileNotFoundError:
                    continue  # vanished between listing and stat (transient file)
                except OSError as e:
                    raise PitrError(f"Snapshot source scan failed to stat {ap}: {e}") from e
                if not stat.S_ISREG(st.st_mode):
                    continue
                if os.name == "posix":
                    rel = ap[src_prefix_len:]
                else:
                    rel = os.path.relpath(ap, src_root).replace(os.sep, "/")
                found.append((rel, ap, st.st_mode & 0o777, st.st_mtime_ns, st.st_size))
        found.sort(key=lambda x: x[0])
        return found

    @_reuse_ring_verification
    def snapshot(
        self,
        source_dir: str,
        tier: str = "hot",
        full: bool = False,
        force: bool = False,
        expected_epoch: Optional[int] = None,
        timestamp_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create a new CoW snapshot of source_dir and commit to ring.json via CAS."""
        epoch = self._verify_epoch_lease(expected_epoch)
        ring, prev_etag, r_warns = self._read_unfrozen_ring_for_write("snapshot")
        self._assert_ring_epoch_monotonic(ring, epoch)

        prev_ub: Optional[Dict[str, Any]] = None
        prev_manifest: Optional[Dict[str, Any]] = None
        prev_chunk_index: Dict[str, Tuple[str, int, int, int]] = {}  # sha -> (pack_key, off, raw_len, payload_len)

        if ring is not None:
            valid, _ = self._valid_entries(ring)
            if valid:
                prev_ub = valid[-1]

        next_txg = (int(prev_ub["txg"]) + 1) if prev_ub else 1
        parent_txg = int(prev_ub["txg"]) if prev_ub else 0

        if full or prev_ub is None:
            gen_id = f"gen-{now_utc().strftime('%Y%m%d')}-{next_txg:04d}"
            base_txg = next_txg
        else:
            gen_id = prev_ub["cas_root"]["generation_id"]
            base_txg = int(prev_ub["cas_root"]["base_txg"])
            # Fetch previous manifest (1 Range-GET) to build active generation chunk index
            prev_manifest = self.fetch_manifest(prev_ub)
            prev_packs = prev_manifest.get("referenced_packs", [])
            for fe in prev_manifest.get("files", []):
                for ch_sha, p_idx, off, rlen, plen in fe.get("chunks", []):
                    if ch_sha not in prev_chunk_index and 0 <= p_idx < len(prev_packs):
                        prev_chunk_index[ch_sha] = (prev_packs[p_idx], off, rlen, plen)

        raw_files = self._scan_workspace(source_dir)
        tmp_dir = tempfile.mkdtemp(prefix="keelstate-snap-")
        read_pool = None
        try:
            # Local files are cheaper to read serially. FUSE reads have higher
            # latency, so overlap a bounded number of independent reads.
            if len(raw_files) >= 128 and _source_is_fuse(source_dir):
                from concurrent.futures import ThreadPoolExecutor
                read_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="keelstate-read")

            def parallel_read(fn, paths):
                nonlocal read_pool
                if read_pool is not None:
                    futures = []
                    submit_error = None
                    try:
                        size = (len(paths) + 3) // 4
                        size = max(1, size)

                        def batch(items):
                            return [fn(path) for path in items]

                        for i in range(0, len(paths), size):
                            futures.append(read_pool.submit(batch, paths[i:i + size]))
                    except RuntimeError as exc:
                        submit_error = exc
                    values: List[Any] = []
                    errors: List[Exception] = []
                    for future in futures:
                        try:
                            values.extend(future.result())
                        except Exception as exc:  # collected; re-raised below
                            errors.append(exc)
                    if errors:
                        # Inspect every submitted batch first: a non-retryable
                        # failure must not be hidden by a transient error (e.g.
                        # EMFILE) raised by another batch, nor by a failed
                        # submission that falls back to serial reads.
                        for exc in errors:
                            if not (isinstance(exc, OSError) and exc.errno in _SQLITE_PROBE_TRANSIENT_ERRNOS):
                                raise exc
                    if submit_error is not None:
                        read_pool.shutdown(wait=True, cancel_futures=True)
                        read_pool = None
                    elif errors:
                        raise errors[0]
                    else:
                        return values
                return [fn(path) for path in paths]

            # Workspaces whose previous snapshot contained SQLite keep the original
            # detection pass, avoiding an extra read of each database.
            # Otherwise only databases with WAL/SHM companions need a separate
            # detection pass; other files are classified while reading their contents.
            sqlite_rels: Set[str] = set()
            single_pass_detection = not (prev_ub is not None and prev_ub.get("sqlite_checks"))
            vanished_files: Set[str] = set()

            def detect_sqlite(path: str) -> bool:
                return is_sqlite_file(path, vanished_files)

            if not single_pass_detection:
                detected_ok = False
                if read_pool is not None:
                    try:
                        for start in range(0, len(raw_files), 128):
                            window = raw_files[start:start + 128]
                            detected = parallel_read(detect_sqlite, [item[1] for item in window])
                            for item, is_db in zip(window, detected):
                                if is_db:
                                    sqlite_rels.add(item[0])
                        detected_ok = True
                    except OSError as exc:
                        if exc.errno not in _SQLITE_PROBE_TRANSIENT_ERRNOS:
                            raise
                        # Descriptor pressure from concurrent probes: drop the pool
                        # and repeat the detection serially. If it still fails the
                        # error propagates and the snapshot is aborted.
                        if read_pool is not None:
                            read_pool.shutdown(wait=True, cancel_futures=True)
                            read_pool = None
                        sqlite_rels.clear()
                        vanished_files.clear()
                if not detected_ok:
                    try:
                        for rel, ap, _, _, _ in raw_files:
                            if detect_sqlite(ap):
                                sqlite_rels.add(rel)
                    except OSError as exc:
                        raise SnapshotReadError(
                            f"Cannot inspect snapshot sources to detect SQLite databases: {exc}; snapshot aborted"
                        ) from exc
            else:
                sidecar_bases: Set[str] = set()
                for item in raw_files:
                    name = item[0]
                    if name.endswith(("-wal", "-shm")):
                        sidecar_bases.add(name[:-4])
                if sidecar_bases:
                    try:
                        for rel, ap, _, _, _ in raw_files:
                            if rel in sidecar_bases and detect_sqlite(ap):
                                sqlite_rels.add(rel)
                    except OSError as exc:
                        raise SnapshotReadError(
                            f"Cannot inspect snapshot sources to detect SQLite databases: {exc}; snapshot aborted"
                        ) from exc

            # Files that vanished during detection are probed again before their
            # sidecars are classified. A file that reappeared must not be stored
            # as a plain file if it is a database.
            vanished_rels: Set[str] = set()
            if vanished_files:
                try:
                    for rel, ap, _, _, _ in raw_files:
                        if ap in vanished_files:
                            vanished_rels.add(rel)
                            if is_sqlite_file(ap):
                                sqlite_rels.add(rel)
                except OSError as exc:
                    raise SnapshotReadError(
                        f"Cannot inspect snapshot sources to detect SQLite databases: {exc}; snapshot aborted"
                    ) from exc

            sidecar_skip: Set[str] = set()
            for sr in sqlite_rels:
                sidecar_skip.add(sr + "-wal")
                sidecar_skip.add(sr + "-shm")

            # Build file chunks & manifest
            referenced_packs: List[str] = []
            pack_to_idx: Dict[str, int] = {}

            def get_pack_idx(pk: str) -> int:
                if pk not in pack_to_idx:
                    pack_to_idx[pk] = len(referenced_packs)
                    referenced_packs.append(pk)
                return pack_to_idx[pk]

            new_chunks_map: Dict[str, bytes] = {}
            new_chunks_order: List[Tuple[str, bytes]] = []
            manifest_files: List[Dict[str, Any]] = []
            sqlite_checks: List[Dict[str, Any]] = []
            total_bytes = 0
            reused_chunks = 0
            new_chunk_refs = 0

            # Placeholder for current pack key (finalized once merkle_root is known)
            CURRENT_PACK_SENTINEL = "__CURRENT_PACK__"

            prefetched: Dict[str, Any] = {}
            for file_index, (rel, ap, mode, mtime_ns, _) in enumerate(raw_files):
                if read_pool is not None and file_index % 64 == 0:
                    prefetched.clear()
                    candidates = [
                        item[1] for item in raw_files[file_index:file_index + 64]
                        if item[0] not in sidecar_skip and item[0] not in sqlite_rels
                        and item[4] <= DEFAULT_CHUNK_SIZE
                    ]
                    if candidates:
                        prefetched = dict(zip(candidates, parallel_read(_prefetch_small_file, candidates)))
                if rel in sidecar_skip:
                    continue
                is_db = rel in sqlite_rels
                if rel in vanished_rels and not is_db:
                    try:
                        is_db = is_sqlite_file(ap)
                    except OSError as exc:
                        raise SnapshotReadError(
                            f"Cannot inspect {ap} to detect a SQLite database: {exc}; snapshot aborted"
                        ) from exc
                    if is_db:
                        sqlite_rels.add(rel)
                        sidecar_skip.add(rel + "-wal")
                        sidecar_skip.add(rel + "-shm")
                if is_db:
                    read_path, chk = backup_and_check_sqlite(ap, tmp_dir, rel)
                    chunk_sz = int(chk["page_size"]) or 4096
                else:
                    read_path = ap
                    chk = None
                    chunk_sz = DEFAULT_CHUNK_SIZE

                f_hasher = None
                first_block = b""
                f_chunks: List[List[Any]] = []
                f_size = 0
                pages_changed = 0

                prefetched_data = prefetched.pop(ap, None) if read_pool is not None and not is_db else None
                if rel in vanished_rels and not is_db and isinstance(prefetched_data, bytes) and prefetched_data.startswith(SQLITE_MAGIC):
                    raise SnapshotReadError(f"{ap} reappeared as a SQLite database after detection; snapshot aborted")
                if isinstance(prefetched_data, OSError):
                    raise prefetched_data
                input_file = io.BytesIO(prefetched_data) if prefetched_data is not None else open(read_path, "rb")
                pending_block: Optional[bytes] = None
                # Also in the two-pass path: a file classified as plain earlier may
                # have been replaced by a SQLite database before it is read.
                if not is_db:
                    try:
                        initial_block = input_file.read(DEFAULT_CHUNK_SIZE)
                    except BaseException:
                        input_file.close()
                        raise
                    if initial_block.startswith(SQLITE_MAGIC):
                        input_file.close()
                        is_db = True
                        # The sidecar probe may have failed to classify this
                        # database (for example it was missing then); its
                        # sidecars sort after it and must still be skipped.
                        sqlite_rels.add(rel)
                        sidecar_skip.add(rel + "-wal")
                        sidecar_skip.add(rel + "-shm")
                        read_path, chk = backup_and_check_sqlite(ap, tmp_dir, rel)
                        chunk_sz = int(chk["page_size"]) or 4096
                        input_file = open(read_path, "rb")
                    else:
                        pending_block = initial_block

                with input_file as f:
                    while True:
                        if pending_block is not None:
                            blk = pending_block
                            pending_block = None
                        else:
                            blk = f.read(chunk_sz)
                        if not blk:
                            break
                        if rel in vanished_rels and not is_db and not f_chunks and blk.startswith(SQLITE_MAGIC):
                            raise SnapshotReadError(f"{ap} reappeared as a SQLite database after detection; snapshot aborted")
                        f_size += len(blk)
                        ch_sha = hashlib.sha256(blk).hexdigest()
                        if not f_chunks:
                            first_block = blk
                        else:
                            if f_hasher is None:
                                f_hasher = hashlib.sha256(first_block)
                                first_block = b""
                            f_hasher.update(blk)
                        if ch_sha in prev_chunk_index:
                            pk, off, rlen, plen = prev_chunk_index[ch_sha]
                            f_chunks.append([ch_sha, get_pack_idx(pk), off, rlen, plen])
                            reused_chunks += 1
                        else:
                            if ch_sha not in new_chunks_map:
                                new_chunks_map[ch_sha] = blk
                                new_chunks_order.append((ch_sha, blk))
                            # Pack idx will be rewritten to cur_idx below
                            f_chunks.append([ch_sha, -1, -1, len(blk), 0])
                            new_chunk_refs += 1
                            if is_db:
                                pages_changed += 1

                if chk is not None:
                    chk["pages_changed"] = pages_changed
                    sqlite_checks.append(chk)

                total_bytes += f_size
                manifest_files.append({
                    "path": rel,
                    "mode": mode,
                    "mtime_ns": mtime_ns,
                    "size": f_size,
                    "sha256": (
                        f_hasher.hexdigest() if f_hasher is not None
                        else f_chunks[0][0] if f_chunks
                        else hashlib.sha256(b"").hexdigest()
                    ),
                    "sqlite": is_db,
                    "chunks": f_chunks,
                })

            merkle_root = compute_merkle_root(manifest_files)

            # Zero-delta suppression
            if prev_ub is not None and not full and not force and prev_ub.get("merkle_root") == merkle_root:
                return {
                    "skipped": True,
                    "reason": "unchanged",
                    "txg": int(prev_ub["txg"]),
                    "merkle_root": merkle_root,
                    "metrics": self.s3.metrics(),
                }

            cur_pack_key = self.pack_key(gen_id, next_txg, merkle_root)
            cur_idx = get_pack_idx(cur_pack_key)
            for fe in manifest_files:
                for c in fe["chunks"]:
                    if c[1] == -1:
                        c[1] = cur_idx

            manifest = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "txg": next_txg,
                "generation_id": gen_id,
                "merkle_root": merkle_root,
                "referenced_packs": referenced_packs,
                "files": manifest_files,
            }

            ts = timestamp_override or format_rfc3339()

            def build_ub(m_off: int, m_len: int, d_bytes: int) -> Dict[str, Any]:
                ub: Dict[str, Any] = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "txg": next_txg,
                    "epoch": epoch,
                    "timestamp": ts,
                    "parent_txg": parent_txg,
                    "merkle_root": merkle_root,
                    "backend": "cas_pack",
                    "cas_root": {
                        "generation_id": gen_id,
                        "base_txg": base_txg,
                        "pack_key": cur_pack_key,
                        "manifest_offset": m_off,
                        "manifest_length": m_len,
                        "compression": "zlib",
                        "encryption": "aes-256-gcm",
                        "delta_bytes": d_bytes,
                        "new_chunks": len(new_chunks_order),
                        "reused_chunks": reused_chunks,
                        "pack_count": len(referenced_packs),
                        "restored_from_txg": None,
                    },
                    "checkpoint_ref": None,
                    "sqlite_checks": sqlite_checks,
                    "file_count": len(manifest_files),
                    "total_bytes": total_bytes,
                    "tier": tier,
                    "host_id": self.host_id,
                }
                ub["sha256"] = compute_canonical_sha256(ub)
                return ub

            pack_bytes, ub, _ = build_kpack(self.key, new_chunks_order, manifest, build_ub)

            pending_marker = self._mark_pending(cur_pack_key)
            # 1. PUT immutable .kpack (Class A #1)
            st, _, err = self.s3.put(cur_pack_key, pack_bytes, if_none_match="*")
            if st == 412:
                self._check_existing_pack_identical(cur_pack_key, pack_bytes)
            elif not (200 <= st < 300):
                raise PitrError(f"Failed to PUT pack {cur_pack_key} (HTTP {st}): {err.decode(errors='replace')[:200]}")

            # 2. CAS PUT ring.json (Class A #2)
            entries = list(ring["entries"]) if ring else []
            entries.append(ub)
            max_entries = int(ring.get("max_entries", DEFAULT_MAX_RING_ENTRIES)) if ring else DEFAULT_MAX_RING_ENTRIES
            # history-fix: never FIFO-truncate the ring here. Blind slicing dropped
            # daily/weekly GFS generations (and hot snapshots inside keep_hot) once the ring
            # exceeded max_entries; only prune() applies retention and unlinks entries.

            new_ring = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "head_txg": next_txg,
                "head_epoch": epoch,
                "active_generation": gen_id,
                "updated_at": ts,
                "max_entries": max_entries,
                "entries": entries,
            }
            self._put_ring_cas(new_ring, prev_etag, prev_ring=ring)
            self._clear_pending(pending_marker)
            return {
                "skipped": False,
                "uberblock": ub,
                "metrics": self.s3.metrics(),
            }
        finally:
            if read_pool is not None:
                read_pool.shutdown(wait=True, cancel_futures=True)
            shutil.rmtree(tmp_dir, ignore_errors=True)

    # ---- History List & Show ----

    def list_history(
        self,
        tier: Optional[str] = None,
        since: Optional[str] = None,
        limit: Optional[int] = None,
        verify: bool = True,
    ) -> Dict[str, Any]:
        combined = None
        if verify:
            ring, _, warnings, combined = self._read_ring_with_entries()
        else:
            ring, _, warnings = self.read_ring(verify=verify)
        if ring is None:
            return {"dataset": self.dataset, "entries": [], "warnings": warnings, "metrics": self.s3.metrics()}
        if combined is not None:
            entries, e_warns = self._sorted_verified_entries(combined)
        else:
            entries, e_warns = self._valid_entries(ring) if verify else (list(ring.get("entries", [])), [])
        warnings.extend(e_warns)
        if tier:
            entries = [e for e in entries if e.get("tier") == tier]
        if since:
            if re.fullmatch(r"-?\d+(?:\.\d+)?[smhdw]", since.strip().lower()):
                secs = abs(parse_duration_secs(since))
                cutoff = now_utc() - datetime.timedelta(seconds=secs)
            else:
                cutoff = parse_rfc3339(since)
            entries = [e for e in entries if parse_rfc3339(e["timestamp"]) >= cutoff]
        if limit is not None and limit > 0:
            entries = entries[-limit:]
        return {
            "dataset": self.dataset,
            "head_txg": ring.get("head_txg"),
            "head_epoch": ring.get("head_epoch"),
            "active_generation": ring.get("active_generation"),
            "entries": entries,
            "warnings": warnings,
            "metrics": self.s3.metrics(),
        }

    @_reuse_ring_verification
    def show_snapshot(
        self,
        selector: str,
        include_files: bool = False,
        diff_prev: bool = False,
        verify_chunks: bool = False,
    ) -> Dict[str, Any]:
        ring, _, warnings = self.read_ring(verify=True)
        if ring is None:
            raise SelectorError(f"No PITR ring found for {self.dataset}")
        ub, s_warns = self.resolve_selector(ring, selector)
        warnings.extend(s_warns)
        out: Dict[str, Any] = {"uberblock": ub, "warnings": warnings}
        manifest: Optional[Dict[str, Any]] = None
        if include_files or diff_prev or verify_chunks:
            pack_cache: Dict[str, bytes] = {}
            if verify_chunks:
                manifest = self._fetch_full_manifest(ub, pack_cache)
            else:
                manifest = self.fetch_manifest(ub)
            if include_files:
                out["files"] = [
                    {"path": f["path"], "size": f["size"], "sha256": f["sha256"], "sqlite": f.get("sqlite", False)}
                    for f in manifest["files"]
                ]
        if diff_prev and manifest is not None:
            entries, _ = self._valid_entries(ring)
            prev_ub = next((e for e in entries if int(e["txg"]) == int(ub["parent_txg"])), None)
            if prev_ub is not None:
                prev_m = self.fetch_manifest(prev_ub)
                old_map = {f["path"]: f["sha256"] for f in prev_m["files"]}
                new_map = {f["path"]: f["sha256"] for f in manifest["files"]}
                out["diff_prev"] = {
                    "parent_txg": prev_ub["txg"],
                    "added": sorted(set(new_map) - set(old_map)),
                    "removed": sorted(set(old_map) - set(new_map)),
                    "modified": sorted(p for p in (set(new_map) & set(old_map)) if new_map[p] != old_map[p]),
                }
            else:
                out["diff_prev"] = None
        if verify_chunks and manifest is not None:
            packs = manifest["referenced_packs"]
            verified_chunks = 0
            chunk_reader = _ChunkReader(self.key)
            chunk_reader.enable_parallel(manifest, pack_cache)
            for fe in manifest["files"]:
                h = hashlib.sha256()
                for ch_sha, p_idx, off, rlen, plen in fe["chunks"]:
                    pk = packs[p_idx]
                    if pk not in pack_cache:
                        st, _, pb = self.s3.get(pk)
                        if not (200 <= st < 300):
                            raise VerificationError(f"Missing pack {pk} (HTTP {st})")
                        pack_cache[pk] = pb
                    raw = chunk_reader.read(pk, pack_cache[pk], off, ch_sha)
                    h.update(raw)
                    verified_chunks += 1
                if h.hexdigest() != fe["sha256"]:
                    raise VerificationError(f"File hash mismatch on {fe['path']}")
            if compute_merkle_root(manifest["files"]) != ub["merkle_root"]:
                raise VerificationError("Merkle root mismatch during deep verify")
            out["chunk_verify"] = {"ok": True, "chunks_verified": verified_chunks, "packs_fetched": len(pack_cache)}
        out["metrics"] = self.s3.metrics()
        return out

    def _forward_commit_outcome(self, fwd_ub: Dict[str, Any], err: BaseException) -> str:
        """Classify a failed forward ring CAS: 'committed', 'not_committed', or 'unknown'."""
        if isinstance(err, EpochFencedError):
            return "not_committed"  # lease check failed before the PUT was sent
        try:
            ring, _, warns = self.read_ring(verify=True)
        except Exception:
            if isinstance(err, RingConflictError):
                # Single-attempt client: a 412 proves this PUT was not applied even if the re-read fails.
                return "not_committed"
            return "unknown"
        if isinstance(err, RingConflictError) and (ring is None or warns):
            # Single-attempt client: the 412 itself proves this PUT was not applied.
            return "not_committed"
        if isinstance(err, RingConflictError):
            # R-02: a 412 can be the retry of a conditional PUT that already landed. Only an intact
            # ring that does not contain our entry proves a conflict.
            if ring is None or warns:
                return "unknown"
            _, ew = self._valid_entries(ring)
            if ew:
                return "unknown"
        elif ring is None or warns:
            return "unknown"
        want_txg = int(fwd_ub["txg"])
        want_sha = fwd_ub.get("sha256")
        for e in ring.get("entries", []):
            if int(e.get("txg", -1)) == want_txg and e.get("sha256") == want_sha:
                return "committed"
        if isinstance(err, RingConflictError):
            # The client sends each PUT once, so a 412 means this conditional PUT was not applied.
            # Our entry is absent (checked above): confirmed non-commit, even if another writer
            # advanced the ring (competing snapshot or promotion).
            # If a concurrent snapshot of the same live directory captured the restored content
            # we installed, the committed head already equals the promoted state: keep it.
            head_txg = int(ring.get("head_txg", -1))
            for e in ring.get("entries", []):
                if int(e.get("txg", -1)) == head_txg and e.get("merkle_root") == fwd_ub.get("merkle_root"):
                    return "committed"
            return "not_committed"
        # Absent on one re-read is not proof for an ambiguous transport error: the PUT may still land.
        m = re.search(r"\(HTTP (\d{3})\)", str(err))
        if isinstance(err, PitrError) and m and 400 <= int(m.group(1)) < 500 and int(m.group(1)) not in (408, 429):
            return "not_committed"  # definitive 4xx rejection (412 handled above; 408/429 may follow an earlier attempt)
        return "unknown"

    @staticmethod
    def _rollback_failed_promote(dest: str, backup_old: str, had_old: bool) -> None:
        """Put the pre-restore content back at dest; never delete the backup if the rollback fails."""
        failed_new = f"{dest}.failed-promote.{os.getpid()}.{int(time.time() * 1000)}"
        try:
            if os.path.exists(dest):
                os.rename(dest, failed_new)
            if had_old:
                os.rename(backup_old, dest)
        except OSError as rb_err:
            raise PitrError(
                f"restore --promote failed and local rollback failed ({rb_err}); "
                f"pre-restore content is at {backup_old}, restored content at {failed_new}"
            ) from rb_err
        shutil.rmtree(failed_new, ignore_errors=True)

    # ---- Restore (--to or --promote) ----

    @_reuse_ring_verification
    def restore(
        self,
        selector: str,
        to_dir: Optional[str] = None,
        promote: bool = False,
        target_dir: Optional[str] = None,
        verify_only: bool = False,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
    ) -> Dict[str, Any]:
        ring, prev_etag, warnings = self.read_ring(verify=True)
        if ring is None:
            raise SelectorError(f"No PITR ring found for {self.dataset}")
        if promote:
            self._assert_ring_intact(ring, warnings, "restore --promote")
        ub, s_warns = self.resolve_selector(ring, selector)
        warnings.extend(s_warns)

        if dry_run:
            return {
                "dry_run": True,
                "target_uberblock": ub,
                "mode": "promote" if promote else ("verify_only" if verify_only else "extract"),
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }

        if promote:
            epoch = self._verify_epoch_lease(expected_epoch)
            self._assert_ring_epoch_monotonic(ring, epoch)
            if not target_dir:
                raise PitrError("--promote requires --target <dir>")
        elif not verify_only and not to_dir:
            raise PitrError("restore requires --to <dir>, --verify-only, or --promote --target <dir>")

        pack_cache: Dict[str, bytes] = {}
        manifest = self._fetch_full_manifest(ub, pack_cache)
        packs = manifest["referenced_packs"]
        chunk_reader = _ChunkReader(self.key)

        # Stage into temp dir for atomic rename & verification
        if verify_only:
            stage_dir = tempfile.mkdtemp(prefix="keelstate-verify-")
        else:
            dest = os.path.abspath(target_dir if promote else to_dir)  # type: ignore[arg-type]
            os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
            stage_dir = tempfile.mkdtemp(prefix=".keelstate-partial-", dir=os.path.dirname(dest))

        sqlite_verified: List[Dict[str, Any]] = []
        reconstructed_entries: List[Dict[str, Any]] = []
        seen_out_paths: set = set()
        verify_tree: Dict[str, Any] = {}
        verify_name_max: Optional[int] = None
        verify_path_max: int = 4096
        syncer: Optional[_RestoreSyncer] = None
        syncfs_fd: Optional[int] = None
        try:
            chunk_reader.enable_parallel(manifest, pack_cache)
            # Keep sequential synchronization on FUSE, where concurrent fsync
            # measurements were inconsistent across different restore sizes.
            syncfs_deferred = False
            if (not verify_only and os.name == "posix"
                    and len(manifest["files"]) >= PARALLEL_RESTORE_MIN_FILES
                    and not _source_is_fuse(stage_dir)):
                # One syncfs() flushes the whole staging filesystem and, since Linux 5.17,
                # reports writeback and filesystem sync errors, so it replaces the per-file
                # fsync calls on supported local filesystems. Other non-FUSE filesystems
                # keep the parallel per-file synchronizer.
                if _syncfs_reports_errors() and _syncfs_supported_fs(stage_dir):
                    # Open before any restored file is written (see _syncfs_fd).
                    syncfs_fd = _open_syncfs_fd(stage_dir)
                    syncfs_deferred = syncfs_fd is not None
                if not syncfs_deferred:
                    try:
                        syncer = _RestoreSyncer()
                    except RuntimeError:
                        syncer = None
            created_dirs: Set[str] = set()
            for fe in manifest["files"]:
                rel = fe["path"]
                # Prevent path traversal while allowing legitimate names like '..notes'.
                # Reject raw '..' components before normalization so 'a/../report.txt'
                # cannot alias another entry.
                if isinstance(rel, str) and ".." in rel.replace("\\", "/").split("/"):
                    raise VerificationError(f"Unsafe path in manifest: {rel!r}")
                norm = os.path.normpath(rel) if isinstance(rel, str) else ""
                norm_parts = Path(norm).parts
                if (
                    not isinstance(rel, str)
                    or not rel
                    or "\x00" in rel
                    or norm in ("", ".")
                    or os.path.isabs(rel)
                    or os.path.isabs(norm)
                    or ".." in norm_parts
                ):
                    raise VerificationError(f"Unsafe path in manifest: {rel!r}")
                stage_abs = os.path.abspath(stage_dir)
                out_path = os.path.abspath(os.path.join(stage_abs, norm))
                if os.path.commonpath([stage_abs, out_path]) != stage_abs or out_path == stage_abs:
                    raise VerificationError(f"Unsafe path in manifest: {rel!r}")
                if out_path in seen_out_paths:
                    raise VerificationError(f"Duplicate path in manifest: {rel!r}")
                seen_out_paths.add(out_path)
                if verify_only:
                    if verify_name_max is None:
                        try:
                            verify_name_max = os.pathconf(stage_dir, "PC_NAME_MAX")
                        except (AttributeError, OSError, ValueError):
                            verify_name_max = 255
                        if verify_name_max <= 0:
                            verify_name_max = 255
                        try:
                            verify_path_max = os.pathconf(stage_dir, "PC_PATH_MAX")
                        except (AttributeError, OSError, ValueError):
                            verify_path_max = 4096
                        if verify_path_max <= 0:
                            verify_path_max = 4096
                    if len(os.fsencode(out_path)) >= verify_path_max:
                        raise VerificationError(f"Manifest path is too long: {rel!r}")

                    # Writing each file used to fail when one manifest path was an
                    # ancestor of another (a file and a directory with the same name).
                    # Entries that are not written must still be rejected.
                    # A component trie uses memory linear in the total path length.
                    node = verify_tree
                    parts = out_path[len(stage_abs) + 1:].split(os.sep)
                    for part in parts[:-1]:
                        child = node.get(part)
                        if child is None:
                            child = {}
                            node[part] = child
                        elif child is False:
                            raise VerificationError(f"Manifest path is inside another file: {rel!r}")
                        node = child
                    if parts[-1] in node:
                        raise VerificationError(f"Manifest path is a directory of another file: {rel!r}")
                    node[parts[-1]] = False
                # verify-only publishes nothing, so non-SQLite files are hashed and
                # size-checked from the decoded chunks without writing a temp copy.
                # SQLite files are still written because integrity_check reads the file.
                materialize = not verify_only or bool(fe.get("sqlite"))
                if not materialize:
                    # Creating the file used to enforce filesystem name limits.
                    for part in Path(norm).parts:
                        if len(os.fsencode(part)) > verify_name_max:
                            raise VerificationError(f"Manifest path component is too long: {rel!r}")
                if materialize:
                    parent_dir = os.path.dirname(out_path)
                    if parent_dir not in created_dirs:
                        os.makedirs(parent_dir, exist_ok=True)
                        created_dirs.add(parent_dir)

                h = hashlib.sha256()
                written = 0
                with (open(out_path, "wb") if materialize else contextlib.nullcontext()) as out_f:
                    for ch_sha, p_idx, off, rlen, plen in fe["chunks"]:
                        pk = packs[p_idx]
                        if pk not in pack_cache:
                            st, _, pb = self.s3.get(pk)
                            if not (200 <= st < 300):
                                raise VerificationError(f"Failed to GET pack {pk} (HTTP {st})")
                            pack_cache[pk] = pb
                        raw = chunk_reader.read(pk, pack_cache[pk], off, ch_sha)
                        if out_f is not None:
                            out_f.write(raw)
                        h.update(raw)
                        written += len(raw)

                    if out_f is not None:
                        out_f.flush()
                    actual_sha = h.hexdigest()
                    if actual_sha != fe["sha256"] or written != int(fe["size"]):
                        raise VerificationError(f"Restored file verification failed for {rel}")
                    if materialize:
                        os.chmod(out_path, int(fe["mode"]) & 0o777)
                        if fe.get("mtime_ns"):
                            try:
                                os.utime(out_path, ns=(fe["mtime_ns"], fe["mtime_ns"]))
                            except OSError:
                                pass
                    else:
                        # Same metadata conversion as the chmod above, so a missing or
                        # malformed mode still fails verify-only.
                        int(fe["mode"]) & 0o777
                        if fe.get("mtime_ns"):
                            mtime_ns = fe["mtime_ns"]
                            if isinstance(mtime_ns, float) or not isinstance(mtime_ns, int):
                                raise TypeError(f"mtime_ns must be an integer, got {type(mtime_ns).__name__}")
                            elif not -(2**63) <= mtime_ns < 2**63:
                                # Unusual range: use the same conversion as restore on the
                                # private staging directory, which is removed afterwards.
                                try:
                                    os.utime(stage_dir, ns=(mtime_ns, mtime_ns))
                                except OSError:
                                    pass

                    if fe.get("sqlite"):
                        ok, msg = verify_restored_sqlite(out_path)
                        if not ok:
                            raise VerificationError(f"SQLite integrity_check failed on restored {rel}: {msg}")
                        sqlite_verified.append({"path": rel, "integrity_check": msg})

                    if not verify_only and not syncfs_deferred:
                        out_f.flush()
                        if syncer is not None:
                            syncer.add(out_f.fileno())
                        else:
                            os.fsync(out_f.fileno())

                reconstructed_entries.append({
                    "path": rel,
                    "mode": fe["mode"],
                    "sha256": actual_sha,
                })

            actual_merkle = compute_merkle_root(reconstructed_entries)
            if actual_merkle != ub["merkle_root"]:
                raise VerificationError(
                    f"Merkle root mismatch after restore: got {actual_merkle}, expected {ub['merkle_root']}"
                )

            if verify_only:
                shutil.rmtree(stage_dir, ignore_errors=True)
                return {
                    "verified": True,
                    "txg": ub["txg"],
                    "merkle_root": actual_merkle,
                    "files_verified": len(reconstructed_entries),
                    "sqlite_verified": sqlite_verified,
                    "packs_fetched": len(pack_cache),
                    "warnings": warnings,
                    "metrics": self.s3.metrics(),
                }

            if syncer is not None:
                # Every restored file must be durable before the tree is published.
                syncer.finish()
                syncer.close()
            if syncfs_deferred:
                # Every restored file must be durable before the tree is published.
                # Any failure here aborts the restore; nothing is published.
                fd, syncfs_fd = syncfs_fd, None
                try:
                    _syncfs_fd(fd)  # type: ignore[arg-type]
                finally:
                    os.close(fd)  # type: ignore[arg-type]

            dest = os.path.abspath(target_dir if promote else to_dir)  # type: ignore[arg-type]
            if not promote:
                if os.path.exists(dest):
                    raise PitrError(f"Destination {dest} already exists; refusing to overwrite without --promote")
                fsync_tree(stage_dir)
                os.rename(stage_dir, dest)
                try:
                    _fsync_dir(os.path.dirname(dest))
                except OSError as exc:
                    # The restored tree is already published. Report success so a retry
                    # does not fail because the destination now exists.
                    warnings.append(
                        f"Restored files to {dest}, but syncing its parent directory failed: {exc}; "
                        "the published restore may not survive a crash"
                    )
                return {
                    "restored": True,
                    "mode": "extract",
                    "to_dir": dest,
                    "txg": ub["txg"],
                    "merkle_root": actual_merkle,
                    "files_restored": len(reconstructed_entries),
                    "sqlite_verified": sqlite_verified,
                    "packs_fetched": len(pack_cache),
                    "warnings": warnings,
                    "metrics": self.s3.metrics(),
                }

            # Persist the staged tree before taking the promotion lock.
            fsync_tree(stage_dir)
            # Round 3 (R-03): serialize promotions into the same target across processes.
            # Fixed host-wide location so processes with different TMPDIR share the same lock.
            lock_dir = os.path.join("/var/tmp", "keelstate-promote-locks")
            os.makedirs(lock_dir, exist_ok=True)
            lock_path = os.path.join(lock_dir, hashlib.sha256(os.path.realpath(dest).encode()).hexdigest() + ".lock")
            prev_term = None
            def _on_term(signum, frame):
                raise PromoteTerminatedError(f"restore --promote terminated by signal {signum}")
            try:
                prev_term = signal.signal(signal.SIGTERM, _on_term)
            except ValueError:
                prev_term = None  # not the main thread: cannot install a handler
            try:
                with bounded_lock(lock_path, timeout=60.0, permissions=0o644):
                    return self._promote_locked(
                        dest, stage_dir, ring, prev_etag, ub, manifest, epoch, warnings,
                        reconstructed_entries, actual_merkle, sqlite_verified, pack_cache,
                    )
            finally:
                if prev_term is not None:
                    try:
                        signal.signal(signal.SIGTERM, prev_term)
                    except ValueError:
                        pass
        except BaseException:
            if syncer is not None:
                syncer.close()
            if syncfs_fd is not None:
                fd, syncfs_fd = syncfs_fd, None
                try:
                    os.close(fd)
                except OSError:
                    pass
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise

    def _promote_locked(
        self, dest, stage_dir, ring, prev_etag, ub, manifest, epoch, warnings,
        reconstructed_entries, actual_merkle, sqlite_verified, pack_cache,
    ) -> Dict[str, Any]:
        # Re-read the ring under the lock: verify unfrozen, intact, and lease/epoch monotonic BEFORE swap.
        epoch = self._verify_epoch_lease(epoch)
        ring2, etag2, warns2 = self._read_unfrozen_ring_for_write("restore --promote")
        if ring2 is None:
            raise SelectorError(f"No PITR ring found for {self.dataset}")
        self._assert_ring_epoch_monotonic(ring2, epoch)
        ring, prev_etag = ring2, etag2
        # Forward-promoting restore: swap live dir + commit new forward TXG (0 duplicate chunk uploads!)
        backup_old = f"{dest}.pre-restore.{os.getpid()}.{int(time.time()*1000)}"
        had_old = os.path.exists(dest)
        cas_state = "not_started"
        pending_marker = None
        try:
            try:
                if had_old:
                    os.rename(dest, backup_old)
                os.rename(stage_dir, dest)
                try:
                    _fsync_dir(os.path.dirname(dest))
                except OSError as exc:
                    warnings.append(
                        f"Restored files to {dest}, but syncing its parent directory failed: {exc}; "
                        "the published restore may not survive a crash"
                    )

                # Commit forward Uberblock reusing all existing chunks (manifest-only delta pack)
                valid, _ = self._valid_entries(ring)
                head_ub = valid[-1]
                next_txg = int(head_ub["txg"]) + 1
                gen_id = ub["cas_root"]["generation_id"]
                base_txg = int(ub["cas_root"]["base_txg"])
                fwd_pack_key = self.pack_key(gen_id, next_txg, actual_merkle)
                ts = format_rfc3339()

                fwd_manifest = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "txg": next_txg,
                    "generation_id": gen_id,
                    "merkle_root": actual_merkle,
                    "referenced_packs": list(manifest["referenced_packs"]) + [fwd_pack_key],
                    "files": manifest["files"],
                }

                def build_fwd_ub(m_off: int, m_len: int, d_bytes: int) -> Dict[str, Any]:
                    new_ub: Dict[str, Any] = {
                        "schema_version": SCHEMA_VERSION,
                        "dataset": self.dataset,
                        "txg": next_txg,
                        "epoch": epoch,
                        "timestamp": ts,
                        "parent_txg": int(head_ub["txg"]),
                        "merkle_root": actual_merkle,
                        "backend": "cas_pack",
                        "cas_root": {
                            "generation_id": gen_id,
                            "base_txg": base_txg,
                            "pack_key": fwd_pack_key,
                            "manifest_offset": m_off,
                            "manifest_length": m_len,
                            "compression": "zlib",
                            "encryption": "aes-256-gcm",
                            "delta_bytes": d_bytes,
                            "new_chunks": 0,
                            "reused_chunks": sum(len(f["chunks"]) for f in manifest["files"]),
                            "pack_count": len(fwd_manifest["referenced_packs"]),
                            "restored_from_txg": int(ub["txg"]),
                        },
                        "checkpoint_ref": None,
                        "sqlite_checks": ub.get("sqlite_checks", []),
                        "file_count": len(reconstructed_entries),
                        "total_bytes": ub["total_bytes"],
                        "tier": "hot",
                        "host_id": self.host_id,
                    }
                    new_ub["sha256"] = compute_canonical_sha256(new_ub)
                    return new_ub

                fwd_pack_bytes, fwd_ub, _ = build_kpack(self.key, [], fwd_manifest, build_fwd_ub)
                pending_marker = self._mark_pending(fwd_pack_key)
                st, _, err = self.s3.put(fwd_pack_key, fwd_pack_bytes, if_none_match="*")
                if st == 412:
                    self._check_existing_pack_identical(fwd_pack_key, fwd_pack_bytes)
                elif st not in (200, 201, 204):
                    raise PitrError(f"Failed to PUT forward-restore pack {fwd_pack_key} (HTTP {st})")

                entries = list(ring["entries"]) + [fwd_ub]
                max_entries = int(ring.get("max_entries", DEFAULT_MAX_RING_ENTRIES))
                # history-fix: never FIFO-truncate the ring here. Blind slicing dropped
                # daily/weekly GFS generations (and hot snapshots inside keep_hot) once the ring
                # exceeded max_entries; only prune() applies retention and unlinks entries.
                new_ring = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "head_txg": next_txg,
                    "head_epoch": epoch,
                    "active_generation": gen_id,
                    "updated_at": ts,
                    "max_entries": max_entries,
                    "entries": entries,
                }
                # Round 2 (R-01/R-02): once the ring CAS may have been dispatched, roll back only on a
                # confirmed non-commit. BaseException (KeyboardInterrupt) goes through reconciliation too.
                # Before dispatch the outcome of the CAS is unknown until proven otherwise, so an
                # interrupt anywhere between dispatch and recording the result keeps both copies.
                self._ring_put_dispatched = False
                try:
                    cas_state = "unknown"
                    self._put_ring_cas(new_ring, prev_etag, prev_ring=ring)
                    cas_state = "committed"
                except BaseException as cas_err:
                    try:
                        if not getattr(self, "_ring_put_dispatched", True):
                            outcome = "not_committed"
                        else:
                            outcome = self._forward_commit_outcome(fwd_ub, cas_err)
                    except BaseException:
                        outcome = "unknown"
                    if outcome == "committed":
                        cas_state = "committed"
                        warnings.append(
                            f"ring CAS response was lost or failed ({type(cas_err).__name__}); forward TXG {next_txg} confirmed committed by re-read"
                        )
                        if not isinstance(cas_err, Exception):
                            raise
                    elif outcome == "not_committed":
                        cas_state = "not_committed"
                        raise
                    else:
                        cas_state = "unknown"
                        if not isinstance(cas_err, Exception):
                            raise
                        raise PromoteOutcomeUnknownError(
                            f"restore --promote outcome unknown for {self.dataset}: ring CAS failed with "
                            f"{type(cas_err).__name__}: {cas_err}; could not confirm whether forward TXG {next_txg} committed. "
                            f"Restored content kept at {dest}"
                            + (f"; pre-restore content kept at {backup_old}" if had_old else "")
                            + ". Inspect 'history list' before retrying."
                        ) from cas_err
            finally:
                if cas_state == "committed":
                    self._clear_pending(pending_marker)
                    if had_old:
                        shutil.rmtree(backup_old, ignore_errors=True)

            return {
                "restored": True,
                "mode": "promote",
                "target_dir": dest,
                "restored_from_txg": ub["txg"],
                "new_head_txg": next_txg,
                "merkle_root": actual_merkle,
                "files_restored": len(reconstructed_entries),
                "sqlite_verified": sqlite_verified,
                "packs_fetched": len(pack_cache),
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }
        except BaseException:
            if cas_state in ("not_started", "not_committed"):
                # SIGTERM can arrive after rename succeeds but before it returns.
                # The stage still exists only if the swap did not complete.
                if not os.path.exists(stage_dir):
                    self._rollback_failed_promote(dest, backup_old, had_old)
                elif had_old and os.path.exists(backup_old) and not os.path.exists(dest):
                    os.rename(backup_old, dest)
            raise

    # ---- GFS Prune & Fail-Closed 3-Phase Pack GC ----

    def prune(
        self,
        keep_hot: str = "24h",
        keep_daily: int = 14,
        keep_weekly: int = 4,
        grace_secs: float = 3600.0,
        pin_selector: Optional[str] = None,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
        now_override: Optional[datetime.datetime] = None,
        unsafe_grace: bool = True,
    ) -> Dict[str, Any]:
        """GFS retention prune + fail-closed 3-phase pack mark-and-sweep GC."""
        if not math.isfinite(grace_secs) or grace_secs < 0:
            raise UnsafeGraceError(f"prune grace must be a finite number >= 0, got {grace_secs!r}")
        if grace_secs < MIN_PRUNE_GRACE_SECS and not unsafe_grace:
            raise UnsafeGraceError(
                f"prune grace {grace_secs:g}s is below the minimum {MIN_PRUNE_GRACE_SECS:g}s; a shorter grace can "
                "delete a pack that a concurrent writer uploaded but has not yet published. "
                "Pass unsafe_grace=True (CLI: --unsafe-grace) only when no writer can be running."
            )
        epoch = self._verify_epoch_lease(expected_epoch)
        ring, prev_etag, warnings, combined = self._read_prune_ring()
        self._assert_ring_epoch_monotonic(ring, epoch)
        if ring is None:
            return {"pruned_txgs": [], "deleted_packs": [], "metrics": self.s3.metrics()}
        valid, e_warns = self._sorted_verified_entries(combined) if combined is not None else self._valid_entries(ring)
        warnings.extend(e_warns)
        try:
            self._check_prune_ring(ring, valid, e_warns, "prune")
        except RingCorruptError as exc:
            raise GCAbortError(str(exc)) from exc
        if any("mismatch" in w for w in warnings) or e_warns:
            raise GCAbortError(
                "Fail-closed GC abort: ring.json integrity check failed ("
                + "; ".join(w for w in warnings if "mismatch" in w or w.startswith("Corrupt"))
                + ")"
            )
        if not valid:
            return {"pruned_txgs": [], "deleted_packs": [], "warnings": warnings, "metrics": self.s3.metrics()}

        now_dt = now_override or now_utc()
        hot_secs = abs(parse_duration_secs(keep_hot))
        hot_cutoff = now_dt - datetime.timedelta(seconds=hot_secs)

        keep_txgs: Set[int] = {int(valid[-1]["txg"])}  # Always keep head_txg
        if pin_selector:
            pinned, _ = self.resolve_selector(ring, pin_selector)
            keep_txgs.add(int(pinned["txg"]))

        # Hot tier: all snapshots within keep_hot
        parsed_times: List[datetime.datetime] = []
        for e in valid:
            parsed = parse_rfc3339(e["timestamp"])
            parsed_times.append(parsed)
            if parsed >= hot_cutoff:
                keep_txgs.add(int(e["txg"]))
        # Daily buckets: newest snapshot per calendar day (UTC), up to keep_daily
        by_day: Dict[str, Dict[str, Any]] = {}
        for e, parsed in zip(valid, parsed_times):
            day_key = parsed.date().isoformat()
            by_day[day_key] = e
        for day_key in sorted(by_day.keys(), reverse=True)[:max(0, keep_daily)]:
            keep_txgs.add(int(by_day[day_key]["txg"]))
        # Weekly buckets: newest snapshot per ISO week, up to keep_weekly
        by_week: Dict[str, Dict[str, Any]] = {}
        for e, parsed in zip(valid, parsed_times):
            iso = parsed.isocalendar()
            wk_key = f"{iso.year}-W{iso.week:02d}"
            by_week[wk_key] = e
        for wk_key in sorted(by_week.keys(), reverse=True)[:max(0, keep_weekly)]:
            keep_txgs.add(int(by_week[wk_key]["txg"]))

        retained = [e for e in valid if int(e["txg"]) in keep_txgs]
        pruned_txgs = [int(e["txg"]) for e in valid if int(e["txg"]) not in keep_txgs]

        if dry_run:
            return {
                "dry_run": True,
                "retained_txgs": [int(e["txg"]) for e in retained],
                "pruned_txgs": pruned_txgs,
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }

        # Verify every retained manifest before unlinking anything. Otherwise a prune that
        # later aborts on an unreadable retained manifest has already dropped a restorable TXG.
        reuse_manifests = (
            getattr(self.fetch_manifest, "__func__", None) is PitrStore.fetch_manifest
        )
        # Local to this prune: identity -> (ETag, referenced packs).
        manifest_cache: Dict[Tuple[Any, ...], Tuple[str, List[Any]]] = {}
        cached_refs = 0

        def remember(key, etag, manifest):
            nonlocal cached_refs
            if not isinstance(etag, str) or not etag or etag.startswith("W/"):
                return
            if type(manifest) is not dict:
                return
            refs = manifest.get("referenced_packs", [])
            if (type(refs) is list and all(type(x) is str for x in refs)
                    and cached_refs + len(refs) <= 200000 and len(manifest_cache) < 10000):
                manifest_cache[key] = (etag, list(refs))
                cached_refs += len(refs)

        if pruned_txgs:
            for e in retained:
                try:
                    key = self._prune_manifest_key(e) if reuse_manifests else None
                    if key is not None:
                        metadata: List[Optional[str]] = []
                        m = self.fetch_manifest(e, _etag_out=metadata)
                        if key not in manifest_cache:
                            remember(key, metadata[0] if metadata else None, m)
                    else:
                        self.fetch_manifest(e)
                except Exception as exc:
                    raise GCAbortError(
                        f"Fail-closed GC abort: cannot fetch/verify manifest for retained TXG {e['txg']}: {exc}"
                    ) from exc

        # Phase 1: Ring Unlink (CAS If-Match)
        if pruned_txgs:
            new_ring = dict(ring)
            new_ring["entries"] = retained
            new_ring["head_epoch"] = epoch
            new_ring["updated_at"] = format_rfc3339(now_dt)
            self._put_ring_cas(new_ring, prev_etag, prev_ring=ring)

        # Phase 3: Grace-Window Sweep (re-verify epoch lease before any DELETE)
        if self.epoch_store is not None:
            self._verify_epoch_lease(epoch)
        # Round 2 (R-05): order matters. List packs, then pending markers, then re-read the ring for the
        # mark set. A writer marks pending before its pack PUT and clears the marker only after its ring
        # CAS, so a pack seen here is either still marked, or already committed and visible to the re-read.
        all_packs = self.s3.list_objects_meta(self.packs_prefix())
        pending_packs, stale_markers = self._pending_packs(now_dt)

        # Phase 2: Fail-Closed Mark — re-read committed ring and union all referenced_packs
        committed_ring, _, c_warns, c_combined = self._read_ring_with_entries()
        if committed_ring is None:
            raise GCAbortError("Committed ring vanished before Phase 2 mark; aborting sweep")
        # P1-1: enforce ring fencing before any S3 DELETE (closes pre-owner.json-PUT stall window).
        self._assert_ring_epoch_monotonic(committed_ring, epoch)
        if committed_ring.get("handover_pending"):
            raise RingConflictError(f"PITR ring handover is in progress for {self.dataset}; aborting prune sweep")
        committed_entries, c_ewarns = (
            self._sorted_verified_entries(c_combined) if c_combined is not None
            else self._valid_entries(committed_ring)
        )
        try:
            self._check_prune_ring(committed_ring, committed_entries, c_ewarns, "prune")
        except RingCorruptError as exc:
            raise GCAbortError(str(exc)) from exc
        if c_warns or c_ewarns:
            raise GCAbortError(
                "Fail-closed GC abort: committed ring integrity check failed (" + "; ".join(c_warns + c_ewarns) + ")"
            )
        live_packs: Set[str] = set()
        verified_manifests: Set[str] = set()
        listed_packs = {obj["key"]: obj for obj in all_packs} if reuse_manifests else {}
        for e in committed_entries:
            try:
                key = self._prune_manifest_key(e) if reuse_manifests else None
                cached = manifest_cache.get(key) if key is not None else None
                listed = listed_packs.get(key[0]) if key is not None else None
                # The fresh listing confirms that the same immutable pack is still present.
                # New, missing or changed packs retain the original fail-closed read.
                if (cached is not None and listed is not None
                        and _same_etag(cached[0], listed.get("etag"))
                        and key[1] >= 0 and key[2] > 0
                        and listed["size"] >= key[1] + key[2]):
                    m = {"referenced_packs": cached[1]}
                elif key is not None:
                    metadata = []
                    m = self.fetch_manifest(e, _etag_out=metadata)
                    # Duplicate references later in this same committed ring may reuse
                    # this result, but only if the listing identifies the same object.
                    if key not in manifest_cache or cached is not None:
                        manifest_cache.pop(key, None)
                        remember(key, metadata[0] if metadata else None, m)
                else:
                    m = self.fetch_manifest(e)
            except Exception as exc:
                raise GCAbortError(
                    f"Fail-closed GC abort: cannot fetch/verify manifest for retained TXG {e['txg']}: {exc}"
                ) from exc
            if isinstance(e.get("sha256"), str):
                verified_manifests.add(e["sha256"])
            live_packs.add(e["cas_root"]["pack_key"])
            for pk in m.get("referenced_packs", []):
                live_packs.add(pk)
        # An interrupted v0.1.1 handover may still list entries only in its baseline.
        live_packs |= self._legacy_baseline_packs(verified_manifests)

        deleted_packs: List[str] = []
        skipped_grace: List[str] = []
        skipped_pending: List[str] = []
        skipped_foreign: List[str] = []
        packs_prefix = self.packs_prefix()
        for obj in all_packs:
            k = obj["key"]
            # R-07: only delete objects that are this dataset's own packs (<gen>/<name>.kpack).
            if not k.startswith(packs_prefix) or not _PACK_NAME_RE.match(k[len(packs_prefix):]):
                skipped_foreign.append(k)
                continue
            if k in live_packs:
                continue
            if k in pending_packs:
                skipped_pending.append(k)
                continue
            age = (now_dt - obj["last_modified"]).total_seconds()
            if age < grace_secs:
                skipped_grace.append(k)
                continue
            # R-04: a deposed owner must not delete packs.
            if self.epoch_store is not None:
                self._verify_epoch_lease(epoch)
            st = self.s3.delete(k)
            if 200 <= st < 300 or st == 404:
                deleted_packs.append(k)

        for mk in stale_markers:
            self.s3.delete(mk)

        return {
            "dry_run": False,
            "retained_txgs": [int(e["txg"]) for e in committed_entries],
            "pruned_txgs": pruned_txgs,
            "live_pack_count": len(live_packs),
            "deleted_packs": deleted_packs,
            "skipped_grace_packs": skipped_grace,
            "skipped_pending_packs": skipped_pending,
            "skipped_foreign_keys": skipped_foreign,
            "warnings": warnings,
            "metrics": self.s3.metrics(),
        }

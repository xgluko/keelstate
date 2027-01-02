#!/usr/bin/env python3
"""
Optional near-real-time SQLite WAL-shipping lane for Keelstate (Grail).

Architecture (Litestream-style direct-to-R2 WAL shipping):
  - Disabled by default; enabled only behind opt-in flag (--enable-sqlite-lane / sqlite_lane.enabled=true).
  - Watches a local SQLite database in WAL mode without modifying the agent or using FUSE/custom VFS.
  - Parses standard SQLite3 WAL binary headers & frames, verifying salt + cumulative checksums and
    only shipping complete committed transactions (db_size_after_commit > 0).
  - Ships incremental compressed (+ optional AES-256-GCM encrypted) WAL chunks directly to R2:
      <base_prefix>/_grail_sqlite/<dataset>/<db_id>/epoch-<E>/gen-<G>/base.db.z
      <base_prefix>/_grail_sqlite/<dataset>/<db_id>/epoch-<E>/gen-<G>/wal-<start:08d>-<end:08d>.z
  - Cost: 1 Class A PUT per incremental WAL sync in a continuous watcher; remote LISTs on startup,
    new generations and uncertain state. Watch checks the owner (Class B) every cycle, including idle.
  - Epoch-fenced: keys are scoped to dataset epoch-<E>, and periodic/startup owner verification
    stops shipping immediately if another host takes over (epoch > local_epoch or owner != host_id).
  - Every S3 request is metered through s3_epoch.S3Client -> r2_usage.json and governed by rpo_policy.
"""
import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import sqlite3
import struct
import tempfile
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    _HAS_AESGCM = True
except Exception:
    AESGCM = None
    _HAS_AESGCM = False

import s3_epoch

WAL_MAGIC_LE = 0x377F0682
WAL_MAGIC_BE = 0x377F0683
WAL_HEADER_SIZE = 32
WAL_FRAME_HEADER_SIZE = 24

MAGIC_PLAIN = b"KSWL1"
MAGIC_ENC = b"KSWE1"

_EPOCH_RE = re.compile(r"/epoch-(\d+)/gen-(\d+)/(base\.db\.z|wal-(\d+)-(\d+)\.z)$")


class SqliteLaneError(RuntimeError):
    def __init__(self, message: str, exit_code: int = 5, reason: str = "sqlite_lane_error") -> None:
        super().__init__(message)
        self.exit_code = exit_code
        self.reason = reason


@dataclass
class WalHeader:
    magic: int
    file_format: int
    page_size: int
    checkpoint_seq: int
    salt1: int
    salt2: int
    cksum1: int
    cksum2: int
    raw: bytes

    @property
    def big_endian(self) -> bool:
        return self.magic == WAL_MAGIC_BE

    @property
    def gen_key(self) -> Tuple[int, int, int]:
        return (self.checkpoint_seq, self.salt1, self.salt2)


def _wal_checksum(data: bytes, s0: int, s1: int, big_endian: bool) -> Tuple[int, int]:
    """SQLite3 WAL cumulative checksum over 8-byte aligned data."""
    fmt = ">2I" if big_endian else "<2I"
    mv = memoryview(data)
    n = len(data)
    for off in range(0, n, 8):
        x0, x1 = struct.unpack_from(fmt, mv, off)
        s0 = (s0 + x0 + s1) & 0xFFFFFFFF
        s1 = (s1 + x1 + s0) & 0xFFFFFFFF
    return s0, s1


def parse_wal_header(raw: bytes) -> Optional[WalHeader]:
    if len(raw) < WAL_HEADER_SIZE:
        return None
    magic, ffmt, page_size, ckpt_seq, salt1, salt2, c1, c2 = struct.unpack(">8I", raw[:WAL_HEADER_SIZE])
    if magic not in (WAL_MAGIC_LE, WAL_MAGIC_BE):
        return None
    if page_size < 512 or page_size > 65536 or (page_size & (page_size - 1)) != 0:
        return None
    s0, s1 = _wal_checksum(raw[:24], 0, 0, magic == WAL_MAGIC_BE)
    if (s0, s1) != (c1, c2):
        return None
    return WalHeader(
        magic=magic,
        file_format=ffmt,
        page_size=page_size,
        checkpoint_seq=ckpt_seq,
        salt1=salt1,
        salt2=salt2,
        cksum1=c1,
        cksum2=c2,
        raw=bytes(raw[:WAL_HEADER_SIZE]),
    )


def scan_committed_wal_frames(wal_path: str) -> Tuple[Optional[WalHeader], int, bytes]:
    """Scan a SQLite -wal file and return (wal_header, committed_frame_count, committed_frames_bytes).

    Stops safely at any salt mismatch or checksum mismatch (torn/in-flight write).
    Only includes frames up to the last committed transaction boundary (db_size_after_commit > 0).
    """
    for _ in range(5):
        try:
            with open(wal_path, "rb") as f:
                data = f.read()
                after = os.pread(f.fileno(), WAL_HEADER_SIZE, 0)
                opened = os.fstat(f.fileno())
            try:
                current = os.stat(wal_path)
            except FileNotFoundError:
                current = None
        except FileNotFoundError:
            return None, 0, b""
        except OSError as e:
            raise SqliteLaneError(f"Cannot read SQLite WAL {wal_path}: {e}", exit_code=5, reason="wal_read_failed") from e
        if (
            current is not None
            and (opened.st_dev, opened.st_ino) == (current.st_dev, current.st_ino)
            and data[:WAL_HEADER_SIZE] == after
        ):
            return _parse_wal_bytes(data)
    raise SqliteLaneError("SQLite WAL changed repeatedly while reading", exit_code=5, reason="wal_unstable")


def _parse_wal_bytes(data: bytes) -> Tuple[Optional[WalHeader], int, bytes]:
    hdr = parse_wal_header(data)
    if hdr is None:
        return None, 0, b""

    frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size
    s0, s1 = hdr.cksum1, hdr.cksum2
    off = WAL_HEADER_SIZE
    frame_idx = 0
    last_commit_count = 0
    total_len = len(data)

    while off + frame_size <= total_len:
        fhdr = data[off : off + WAL_FRAME_HEADER_SIZE]
        page_no, db_size, fs1, fs2, fc1, fc2 = struct.unpack(">6I", fhdr)
        if fs1 != hdr.salt1 or fs2 != hdr.salt2:
            break
        page_data = data[off + WAL_FRAME_HEADER_SIZE : off + frame_size]
        s0, s1 = _wal_checksum(fhdr[:8], s0, s1, hdr.big_endian)
        s0, s1 = _wal_checksum(page_data, s0, s1, hdr.big_endian)
        if (s0, s1) != (fc1, fc2):
            break
        frame_idx += 1
        if db_size > 0:
            last_commit_count = frame_idx
        off += frame_size

    committed_end = WAL_HEADER_SIZE + last_commit_count * frame_size
    return hdr, last_commit_count, data[WAL_HEADER_SIZE:committed_end]


def _sqlite_uri(path: str, mode: str = "ro") -> str:
    return Path(os.path.abspath(path)).as_uri() + "?mode=" + mode


def _derive_key(password: str, dataset_id: str) -> bytes:
    return hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        f"keelstate-sqlite-lane-v1:{dataset_id}".encode("utf-8"),
        100_000,
        dklen=32,
    )


def _pack_blob(payload: bytes, enc_key: Optional[bytes], aad_context: str = "") -> bytes:
    comp = zlib.compress(payload, level=6)
    if enc_key is not None:
        if not _HAS_AESGCM:
            raise SqliteLaneError("cryptography AESGCM required for encrypted sqlite-lane", exit_code=2)
        nonce = secrets.token_bytes(12)
        aad = MAGIC_ENC + (b":" + aad_context.encode("utf-8") if aad_context else b"")
        ct = AESGCM(enc_key).encrypt(nonce, comp, aad)
        return MAGIC_ENC + nonce + ct
    return MAGIC_PLAIN + comp


def _unpack_blob(blob: bytes, enc_key: Optional[bytes], aad_context: str = "") -> bytes:
    if blob.startswith(MAGIC_PLAIN):
        if enc_key is not None:
            raise SqliteLaneError(
                "Encrypted sqlite-lane restore/GC refused an unencrypted object",
                exit_code=3, reason="unencrypted_object",
            )
        try:
            return zlib.decompress(blob[len(MAGIC_PLAIN) :])
        except zlib.error as e:
            raise SqliteLaneError(f"Corrupt sqlite-lane object: {e}", exit_code=5, reason="corrupt_object") from e
    if blob.startswith(MAGIC_ENC):
        if enc_key is None or not _HAS_AESGCM:
            raise SqliteLaneError("Encrypted sqlite-lane object requires password + cryptography", exit_code=3, reason="decryption_failed")
        nonce = blob[len(MAGIC_ENC) : len(MAGIC_ENC) + 12]
        ct = blob[len(MAGIC_ENC) + 12 :]
        aad = MAGIC_ENC + (b":" + aad_context.encode("utf-8") if aad_context else b"")
        try:
            comp = AESGCM(enc_key).decrypt(nonce, ct, aad)
        except Exception as e:
            raise SqliteLaneError(f"Failed to decrypt sqlite-lane object: {e}", exit_code=3, reason="decryption_failed") from e
        try:
            return zlib.decompress(comp)
        except zlib.error as e:
            raise SqliteLaneError(f"Corrupt sqlite-lane object: {e}", exit_code=5, reason="corrupt_object") from e
    raise SqliteLaneError("Unrecognized sqlite-lane object magic", exit_code=5, reason="corrupt_object")


def _safe_db_id(db_path: str, db_id: Optional[str] = None) -> str:
    # Never silently select another database's state file or remote history.
    raw = os.path.basename(db_path) if db_id is None else db_id
    if raw in (".", "..") or not re.fullmatch(r"[a-zA-Z0-9._-]+", raw):
        raise SqliteLaneError(
            "Use a unique --db-id containing only ASCII letters, digits, dot, underscore or hyphen "
            "(except '.' and '..'). For legacy backups specify the stored ID explicitly.",
            exit_code=2, reason="invalid_args",
        )
    return raw


def _consistent_sqlite_backup(db_path: str, tmp_out: str) -> None:
    """Take a consistent online backup of a live WAL-mode SQLite database."""
    src = sqlite3.connect(_sqlite_uri(db_path), uri=True, timeout=15.0)
    dst = sqlite3.connect(tmp_out)
    try:
        src.backup(dst)
        dst.commit()
    finally:
        dst.close()
        src.close()


class SqliteLaneShipper:
    """Epoch-fenced Litestream-style WAL shipper for one SQLite database."""

    def __init__(
        self,
        store: s3_epoch.EpochStore,
        dataset_id: str,
        host_id: str,
        db_path: str,
        epoch: int,
        *,
        db_id: Optional[str] = None,
        password: Optional[str] = None,
        encrypt: bool = True,
        state_file: Optional[str] = None,
        checkpoint_frame_threshold: int = 1000,
    ) -> None:
        self.store = store
        self.client = store.client
        self.dataset_id = dataset_id
        self.host_id = host_id
        # Resolve symlinks so the -wal/-shm files are found beside the real database (R-03).
        self.db_path = os.path.realpath(db_path)
        self.wal_path = self.db_path + "-wal"
        self.epoch = int(epoch)
        # Keep the logical name: a symlink may have a different basename than its target.
        self.db_id = _safe_db_id(os.path.abspath(db_path), db_id)
        self.encrypt = bool(encrypt)
        self.enc_key = _derive_key(password, dataset_id) if (encrypt and password) else None
        self.state_file = state_file
        self.checkpoint_frame_threshold = int(checkpoint_frame_threshold)
        self.state: Dict[str, Any] = self._load_state()
        self._remote_checked: Optional[Tuple[Any, ...]] = None

    def _base_prefix(self) -> str:
        bp = self.store.base_prefix
        sub = f"_grail_sqlite/{self.dataset_id}/{self.db_id}"
        return f"{bp}/{sub}" if bp else sub

    def _gen_prefix(self, generation: int) -> str:
        return f"{self._base_prefix()}/epoch-{self.epoch}/gen-{generation:06d}"

    def _load_state(self) -> Dict[str, Any]:
        if self.state_file and os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r", encoding="utf-8") as f:
                    d = json.load(f)
                if (
                    int(d.get("epoch", -1)) == self.epoch
                    and d.get("db_id") == self.db_id
                    and d.get("dataset", self.dataset_id) == self.dataset_id
                ):
                    return d
            except Exception:
                pass
        return {
            "dataset": self.dataset_id,
            "db_id": self.db_id,
            "epoch": self.epoch,
            "generation": 0,
            "wal_gen_key": None,
            "page_size": 0,
            "shipped_frames": 0,
            "last_db_mtime_ns": 0,
            "last_db_size": 0,
            "total_puts": 0,
            "total_frames_shipped": 0,
        }

    def _require_encryption(self) -> None:
        if self.encrypt and (self.enc_key is None or not _HAS_AESGCM):
            raise SqliteLaneError(
                "SQLite lane encryption requires a password and cryptography AESGCM; "
                "use explicit encrypt=False / --no-encrypt for plaintext",
                exit_code=3, reason="encryption_required",
            )

    def _save_state(self) -> None:
        if not self.state_file:
            return
        directory = os.path.dirname(os.path.abspath(self.state_file))
        os.makedirs(directory, exist_ok=True)
        tmp = self.state_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.state, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_file)
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def verify_epoch_owner(self) -> None:
        """Verify S3 authoritative ownership matches our host_id and epoch (1 Class B GET)."""
        cur, _ = self.store.get_owner(self.dataset_id)
        if cur is None:
            raise SqliteLaneError(
                f"SQLite lane fenced: no S3 owner record for dataset '{self.dataset_id}'",
                exit_code=4,
                reason="no_owner_record",
            )
        owner_epoch = cur.get("epoch") if isinstance(cur, dict) else None
        if isinstance(owner_epoch, bool) or not isinstance(owner_epoch, int):
            raise SqliteLaneError(
                f"SQLite lane fenced: malformed S3 owner record for dataset '{self.dataset_id}'",
                exit_code=4, reason="invalid_owner_record",
            )
        if cur.get("owner") != self.host_id or owner_epoch != self.epoch:
            raise SqliteLaneError(
                f"SQLite lane fenced: S3 owner={cur.get('owner')} epoch={cur.get('epoch')}, "
                f"local host={self.host_id} epoch={self.epoch}",
                exit_code=4,
                reason="fenced",
            )

    def _put_object(self, key: str, data: bytes, *, create_only: bool = False) -> None:
        headers = {"Content-Type": "application/octet-stream"}
        if create_only:
            headers["If-None-Match"] = "*"
        status, _, body = self.client.request(
            "PUT",
            key,
            body=data,
            extra_headers=headers,
        )
        if create_only and status in (409, 412):
            raise SqliteLaneError(
                f"SQLite lane generation already exists: {key} (HTTP {status})",
                exit_code=5, reason="generation_conflict",
            )
        if status not in (200, 201):
            raise SqliteLaneError(
                f"S3 PUT failed for {key}: HTTP {status} {body[:200]!r}", exit_code=5,
                reason="s3_transient" if status >= 500 or status in (408, 429) else "sqlite_lane_error",
            )

    def _capture_base_snapshot(self) -> Tuple[bytes, Optional[WalHeader], int, bytes, os.stat_result]:
        """Capture a database snapshot and its WAL at exactly the same committed point.

        Writers are blocked only while pinning the SQLite read transaction and copying the raw
        WAL bytes. The backup itself runs afterwards against that pinned transaction.
        """
        lock = None
        reader = None
        try:
            for attempt in range(3):
                writable = os.access(self.db_path, os.W_OK)
                raw_wal = b""
                try:
                    if writable:
                        lock = sqlite3.connect(_sqlite_uri(self.db_path, "rw"), uri=True, timeout=15.0, isolation_level=None)
                        lock.execute("BEGIN IMMEDIATE")
                    reader = sqlite3.connect(_sqlite_uri(self.db_path), uri=True, timeout=15.0, isolation_level=None)
                    reader.execute("BEGIN")
                    reader.execute("SELECT count(*) FROM sqlite_master").fetchall()
                    try:
                        with open(self.wal_path, "rb") as f:
                            raw_wal = f.read()
                    except FileNotFoundError:
                        raw_wal = b""
                    captured_st = os.stat(self.db_path)
                    if lock is not None:
                        lock.rollback()
                        lock.close()
                        lock = None

                    hdr, count, frames = _parse_wal_bytes(raw_wal)
                    with tempfile.TemporaryDirectory(prefix="grail-sqlite-base-") as td:
                        tmp_db = os.path.join(td, "base.db")
                        dst = sqlite3.connect(tmp_db)
                        try:
                            reader.backup(dst)
                            dst.commit()
                        finally:
                            dst.close()
                        with open(tmp_db, "rb") as f:
                            db_bytes = f.read()

                    if writable:
                        return db_bytes, hdr, count, frames, captured_st

                    # A read-only source cannot take a writer lock. Accept only an unchanged WAL
                    # from the pinned snapshot; otherwise fail closed.
                    try:
                        with open(self.wal_path, "rb") as f:
                            later = f.read()
                    except FileNotFoundError:
                        later = b""
                    h2, c2, _ = _parse_wal_bytes(later)
                    current_st = os.stat(self.db_path)
                    same = (hdr.raw if hdr else None) == (h2.raw if h2 else None)
                    unchanged_db = (current_st.st_mtime_ns, current_st.st_size) == (
                        captured_st.st_mtime_ns, captured_st.st_size
                    )
                    # Later appends are unsafe here too, because the initial read may have been
                    # different from the pinned point after a WAL restart.
                    if same and unchanged_db and later == raw_wal:
                        return db_bytes, hdr, count, frames, captured_st
                except sqlite3.Error as e:
                    if attempt == 2:
                        raise SqliteLaneError(
                            f"Cannot capture consistent SQLite snapshot: {e}",
                            exit_code=5, reason="snapshot_inconsistent",
                        ) from e
                finally:
                    if lock is not None:
                        lock.close()
                        lock = None
                    if reader is not None:
                        reader.close()
                        reader = None
            raise SqliteLaneError(
                "Cannot capture consistent SQLite snapshot; retry on the next sync",
                exit_code=5, reason="snapshot_inconsistent",
            )
        finally:
            if lock is not None:
                lock.close()
            if reader is not None:
                reader.close()

    def _upload_captured_base(self, generation: int, db_bytes: bytes) -> int:
        self._require_encryption()
        key = f"{self._gen_prefix(generation)}/base.db.z"
        blob = _pack_blob(db_bytes, self.enc_key, aad_context=key)
        self._put_object(key, blob, create_only=True)
        return len(blob)

    def _upload_base_snapshot(self, generation: int) -> Tuple[Optional[WalHeader], int, bytes, int]:
        self._require_encryption()
        db_bytes, hdr, count, frames, _ = self._capture_base_snapshot()
        size = self._upload_captured_base(generation, db_bytes)
        return hdr, count, frames, size

    def _remote_marker(self) -> Optional[Tuple[Any, ...]]:
        """Fingerprint this process's view of the lane and its persisted state."""
        disk = None
        if self.state_file:
            try:
                with open(self.state_file, "rb") as f:
                    st = os.fstat(f.fileno())
                    data = f.read()
                if json.loads(data) != self.state:
                    return None
            except (OSError, ValueError):
                return None
            disk = (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns, hashlib.sha256(data).hexdigest())
        return (os.getpid(), self._base_prefix(), self.epoch, json.dumps(self.state, sort_keys=True), disk)

    def sync_once(self, *, verify_owner: bool = True) -> Dict[str, Any]:
        """Ship any newly committed WAL frames (or initial base snapshot) to R2.

        Returns a structured summary including puts_made (0 if clean, 1 for incremental WAL ship).
        """
        try:
            return self._sync_once(verify_owner=verify_owner)
        except BaseException:
            # A failed or interrupted operation may have changed R2 or local state.
            self._remote_checked = None
            raise

    def _sync_once(self, *, verify_owner: bool = True) -> Dict[str, Any]:
        t0 = time.monotonic()
        # Only this uninterrupted shipper instance can rely on its previous remote check.
        # A new process, a crash, or a changed local state always starts by reconciling with R2.
        trusted = self._remote_checked is not None and self._remote_marker() == self._remote_checked
        if not self.state_file:
            # No shared state file records another shipper's new generation. Reconcile with R2
            # before appending, otherwise this shipper may extend an older generation that
            # restore will not select.
            trusted = False
        if not trusted:
            self._remote_checked = None
        self._require_encryption()
        if verify_owner:
            self.verify_epoch_owner()
        if not os.path.exists(self.db_path):
            raise SqliteLaneError(f"SQLite DB not found: {self.db_path}", exit_code=2, reason="db_not_found")

        hdr, committed_count, committed_bytes = scan_committed_wal_frames(self.wal_path)
        st = os.stat(self.db_path)

        need_base = False
        cur_gen = int(self.state.get("generation") or 0)
        prev_wal_key = self.state.get("wal_gen_key")
        prev_shipped = int(self.state.get("shipped_frames") or 0)

        if cur_gen == 0 or self.state.get("pending_base"):
            need_base = True
        elif hdr is not None:
            if prev_wal_key != list(hdr.gen_key) or committed_count < prev_shipped:
                need_base = True
        else:
            # No WAL file exists; check if main DB file changed
            if st.st_mtime_ns != self.state.get("last_db_mtime_ns") or st.st_size != self.state.get("last_db_size"):
                need_base = True

        if not need_base and hdr is not None and committed_count > prev_shipped and cur_gen > 0 and not trusted:
            # Before appending WAL, check the remote lane (R-04):
            #  - a newer generation exists (rewound/restored local state),
            #  - this generation has no base remotely (e.g. removed), or
            #  - remote WAL in this generation already extends past prev_shipped
            #    (state rewound within the generation, or crash after PUT before state save).
            # In all these cases start a fresh base after the newest remote generation.
            from sqlite_lane_gc import LANE_KEY_RE, list_all_keys
            prefix = self._base_prefix() + "/"
            gen_marker = f"epoch-{self.epoch}/gen-{cur_gen:06d}/"
            have_base = False
            remote_end = 0
            for k in list_all_keys(self.client, prefix + f"epoch-{self.epoch}/"):
                m = LANE_KEY_RE.fullmatch(k[len(prefix):]) if k.startswith(prefix) else None
                if not m or int(m.group(1)) != self.epoch:
                    continue
                g = int(m.group(2))
                if g > cur_gen:
                    need_base = True
                    break
                if g == cur_gen and k.startswith(prefix + gen_marker):
                    if m.group(3) == "base.db.z":
                        have_base = True
                    elif m.group(5) is not None:
                        remote_end = max(remote_end, int(m.group(5)))
            if not need_base and (not have_base or remote_end > prev_shipped):
                need_base = True

        puts = 0
        bytes_uploaded = 0
        frames_shipped = 0
        action = "noop"

        if need_base:
            from sqlite_lane_gc import LANE_KEY_RE, list_all_keys

            db_bytes, hdr, committed_count, committed_bytes, st = self._capture_base_snapshot()
            prefix = self._base_prefix() + "/"

            def discover(minimum: int) -> int:
                result = minimum
                for k in list_all_keys(self.client, prefix + f"epoch-{self.epoch}/"):
                    m = LANE_KEY_RE.fullmatch(k[len(prefix):]) if k.startswith(prefix) else None
                    if m and int(m.group(1)) == self.epoch:
                        result = max(result, int(m.group(2)) + 1)
                return result

            # Every new base is allocated after all generations present remotely in this epoch,
            # so stale or rewound local state can never reuse or undercut an existing generation (R-04).
            new_gen = discover(cur_gen + 1)

            b_len = 0
            for attempt in range(3):
                # Persist before the first PUT. If interrupted, the next sync starts a fresh generation.
                self.state["generation"] = new_gen
                self.state["pending_base"] = True
                self._save_state()
                try:
                    b_len = self._upload_captured_base(new_gen, db_bytes)
                    break
                except SqliteLaneError as e:
                    if e.reason != "generation_conflict" or attempt == 2:
                        raise
                    new_gen = discover(new_gen + 1)

            puts += 1
            bytes_uploaded += b_len
            action = "base_snapshot"
            self.state["generation"] = new_gen
            self.state["wal_gen_key"] = list(hdr.gen_key) if hdr else None
            self.state["page_size"] = hdr.page_size if hdr else 0
            # The captured WAL ends at the same committed point as base.db.
            self.state["shipped_frames"] = 0
            self.state["last_db_mtime_ns"] = st.st_mtime_ns
            self.state["last_db_size"] = st.st_size
            cur_gen = new_gen
            prev_shipped = 0

        if hdr is not None and committed_count > prev_shipped:
            frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size
            start_f = prev_shipped
            end_f = committed_count
            chunk_frames = committed_bytes[start_f * frame_size : end_f * frame_size]
            meta = json.dumps(
                {
                    "v": 1,
                    "epoch": self.epoch,
                    "generation": cur_gen,
                    "start_frame": start_f,
                    "end_frame": end_f,
                    "page_size": hdr.page_size,
                    "checkpoint_seq": hdr.checkpoint_seq,
                    "salt1": hdr.salt1,
                    "salt2": hdr.salt2,
                },
                separators=(",", ":"),
            ).encode("utf-8")
            # Wire format inside compressed blob: [4B meta_len][meta][32B wal_hdr][raw frames]
            raw_chunk = struct.pack(">I", len(meta)) + meta + hdr.raw + chunk_frames
            key = f"{self._gen_prefix(cur_gen)}/wal-{start_f:08d}-{end_f:08d}.z"
            blob = _pack_blob(raw_chunk, self.enc_key, aad_context=key)
            self._put_object(key, blob)
            puts += 1
            bytes_uploaded += len(blob)
            frames_shipped = end_f - start_f
            self.state["shipped_frames"] = end_f
            self.state["wal_gen_key"] = list(hdr.gen_key)
            self.state["page_size"] = hdr.page_size
            action = "base_and_wal" if action == "base_snapshot" else "wal_delta"

            # Optional passive checkpoint if WAL grew large (all frames up to end_f are now durable on R2)
            if self.checkpoint_frame_threshold > 0 and end_f >= self.checkpoint_frame_threshold:
                try:
                    c = sqlite3.connect(self.db_path, timeout=2.0)
                    try:
                        c.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    finally:
                        c.close()
                except sqlite3.Error:
                    pass

        if puts > 0:
            self.state.pop("pending_base", None)
            self.state["total_puts"] = int(self.state.get("total_puts", 0)) + puts
            self.state["total_frames_shipped"] = int(self.state.get("total_frames_shipped", 0)) + frames_shipped
            self._save_state()
            self._remote_checked = self._remote_marker()

        return {
            "ok": True,
            "action": action,
            "dataset": self.dataset_id,
            "db_id": self.db_id,
            "epoch": self.epoch,
            "generation": cur_gen,
            "frames_shipped": frames_shipped,
            "total_shipped_frames": int(self.state.get("shipped_frames", 0)),
            "puts": puts,
            "bytes_uploaded": bytes_uploaded,
            "encrypted": self.enc_key is not None,
            "elapsed_ms": round((time.monotonic() - t0) * 1000, 1),
        }


_RESTORE_SIDECARS = ("-wal", "-shm", "-journal")
_RESTORE_UNDO_SUFFIX = ".ks-restore-undo"


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _is_regular(path: str) -> bool:
    try:
        return stat.S_ISREG(os.lstat(path).st_mode)
    except FileNotFoundError:
        return False


def _copy_restore_entry(src: str, dst: str) -> None:
    """Durably copy a file or symlink without following the symlink."""
    if os.path.islink(src):
        os.symlink(os.readlink(src), dst)
        return
    shutil.copyfile(src, dst)
    os.chmod(dst, stat.S_IMODE(os.lstat(src).st_mode))
    with open(dst, "rb") as f:
        os.fsync(f.fileno())


def _checkpoint_restore_db(path: str) -> None:
    conn = sqlite3.connect(_sqlite_uri(path, "rw"), uri=True, timeout=2.0, isolation_level=None)
    try:
        conn.execute("PRAGMA synchronous=FULL")
        # Reading the schema also rolls back a hot rollback journal.
        conn.execute("SELECT count(*) FROM sqlite_master").fetchall()
        cp = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if cp is None or cp[0] != 0 or (cp[1] != cp[2] and cp[1] > 0):
            raise SqliteLaneError(
                f"Restore destination is busy; cannot checkpoint its previous database: {path}",
                exit_code=5, reason="restore_destination_busy",
            )
    finally:
        conn.close()
    for suf in ("-wal", "-journal"):
        side = path + suf
        if suf == "-journal" and _is_regular(side):
            # journal_mode=PERSIST keeps an inactive journal whose header has been zeroed.
            with open(side, "rb") as f:
                header = f.read(8)
            if header and header == bytes(len(header)):
                continue
        if os.path.lexists(side) and (not _is_regular(side) or os.path.getsize(side) > 0):
            raise SqliteLaneError(
                f"Restore destination still has an active or uncheckpointed SQLite sidecar: {side}",
                exit_code=5, reason="restore_destination_busy",
            )
    with open(path, "rb") as f:
        os.fsync(f.fileno())


def _consolidate_restore_destination(out_abs: str, stage: str) -> bool:
    """Make an existing SQLite destination self-contained before any sidecar is removed.

    The destination path is never absent. Returns False when the destination cannot be
    interpreted as a SQLite database (the caller then preserves its sidecars in a durable undo log).
    """
    parent = os.path.dirname(out_abs)
    sides = [out_abs + suf for suf in _RESTORE_SIDECARS if os.path.lexists(out_abs + suf)]
    if not _is_regular(out_abs) or not all(_is_regular(x) for x in sides):
        return False
    with open(out_abs, "rb") as f:
        header = f.read(16)
    # A database whose first transaction is still only in the WAL can have an empty main file.
    if header != b"SQLite format 3\x00" and not (header == b"" and os.path.getsize(out_abs) == 0):
        return False

    def sqlite_unavailable(e: sqlite3.Error) -> bool:
        if isinstance(e, sqlite3.OperationalError):
            msg = str(e).lower()
            if "locked" in msg or "busy" in msg:
                raise SqliteLaneError(
                    f"Restore destination is busy: {out_abs}: {e}",
                    exit_code=5, reason="restore_destination_busy",
                ) from e
            if "readonly" in msg or "read-only" in msg:
                return True
            raise e
        return True

    if os.access(out_abs, os.W_OK):
        try:
            _checkpoint_restore_db(out_abs)
            _fsync_dir(parent)
            return True
        except sqlite3.Error as e:
            sqlite_unavailable(e)
            return False

    # Read-only destination: consolidating a private copy keeps the ability to replace it.
    private = os.path.join(stage, "previous-consolidated")
    os.mkdir(private, 0o700)
    copy = os.path.join(private, "old.db")
    _copy_restore_entry(out_abs, copy)
    os.chmod(copy, 0o600)
    for suf in ("-wal", "-journal"):
        if os.path.lexists(out_abs + suf):
            _copy_restore_entry(out_abs + suf, copy + suf)
            os.chmod(copy + suf, 0o600)
    try:
        _checkpoint_restore_db(copy)
    except sqlite3.Error as e:
        sqlite_unavailable(e)
        return False
    os.chmod(copy, stat.S_IMODE(os.lstat(out_abs).st_mode))
    with open(copy, "rb") as f:
        os.fsync(f.fileno())
    # Until the sidecars are removed, the remaining old WAL/journal still describes the
    # same committed state that this consolidated copy contains.
    os.replace(copy, out_abs)
    _fsync_dir(parent)
    return True


def _retire_restore_undo(out_abs: str) -> None:
    parent = os.path.dirname(out_abs)
    undo = out_abs + _RESTORE_UNDO_SUFFIX
    _fsync_dir(parent)
    with tempfile.TemporaryDirectory(prefix=".grail-sqlite-undo-", dir=parent) as td:
        # Remove the undo log from its recovery name atomically.
        os.replace(undo, os.path.join(td, "retired"))
        _fsync_dir(parent)


def _recover_restore_undo(out_abs: str) -> None:
    undo = out_abs + _RESTORE_UNDO_SUFFIX
    if not os.path.lexists(undo):
        return
    if os.path.islink(undo) or not os.path.isdir(undo):
        raise SqliteLaneError(f"Unexpected restore recovery path: {undo}", exit_code=5, reason="restore_recovery_failed")
    new = os.path.join(undo, "new")
    try:
        new_st = os.lstat(new)
        published = False
        if os.path.lexists(out_abs):
            cur = os.lstat(out_abs)
            published = (cur.st_dev, cur.st_ino) == (new_st.st_dev, new_st.st_ino)
    except FileNotFoundError as e:
        raise SqliteLaneError(f"Incomplete restore recovery data: {undo}", exit_code=5, reason="restore_recovery_failed") from e
    if not published:
        parent = os.path.dirname(out_abs)
        with tempfile.TemporaryDirectory(prefix=".grail-sqlite-undo-", dir=parent) as td:
            for suf in _RESTORE_SIDECARS:
                saved = os.path.join(undo, "previous" + suf)
                side = out_abs + suf
                # A sidecar still in place has not been removed. Copy, never move, so a crash
                # during recovery can repeat it.
                if os.path.lexists(saved) and not os.path.lexists(side):
                    tmp = os.path.join(td, "previous" + suf)
                    _copy_restore_entry(saved, tmp)
                    os.replace(tmp, side)
    # After publication the sidecars belong to the new database; never put old ones back.
    _retire_restore_undo(out_abs)


def _create_restore_undo(out_abs: str, stage: str, staged: str) -> None:
    undo = out_abs + _RESTORE_UNDO_SUFFIX
    prepared = os.path.join(stage, "undo")
    os.mkdir(prepared, 0o700)
    for suf in _RESTORE_SIDECARS:
        side = out_abs + suf
        if os.path.lexists(side):
            if not (_is_regular(side) or os.path.islink(side)):
                raise SqliteLaneError(f"Unsupported restore destination sidecar: {side}", exit_code=2, reason="invalid_args")
            _copy_restore_entry(side, os.path.join(prepared, "previous" + suf))
    # The hard link identifies the new database after publication and keeps its inode reserved.
    os.link(staged, os.path.join(prepared, "new"))
    _fsync_dir(prepared)
    os.replace(prepared, undo)
    _fsync_dir(os.path.dirname(out_abs))


def restore_sqlite_lane(
    store: s3_epoch.EpochStore,
    dataset_id: str,
    db_id: str,
    out_path: str,
    *,
    epoch: Optional[int] = None,
    password: Optional[str] = None,
) -> Dict[str, Any]:
    """Restore a SQLite database from R2 sqlite-lane (base snapshot + incremental WAL segments).

    Replays all WAL segments through SQLite itself and verifies PRAGMA integrity_check == 'ok'.
    """
    t0 = time.monotonic()
    bp = store.base_prefix
    safe_id = _safe_db_id(db_id, db_id)
    out_abs = os.path.abspath(out_path)
    _recover_restore_undo(out_abs)
    prefix = f"{bp}/_grail_sqlite/{dataset_id}/{safe_id}/" if bp else f"_grail_sqlite/{dataset_id}/{safe_id}/"
    # Paginated ListObjectsV2 so long-running generations with >1000 WAL segments never truncate
    from sqlite_lane_gc import list_all_keys

    keys: List[str] = list_all_keys(store.client, prefix.lstrip("/"))

    # Group by (epoch, generation)
    gens: Dict[Tuple[int, int], Dict[str, Any]] = {}
    from sqlite_lane_gc import LANE_KEY_RE

    for k in keys:
        if not k.startswith(prefix):
            continue
        m = LANE_KEY_RE.fullmatch(k[len(prefix):])
        if not m:
            continue
        ep = int(m.group(1))
        gen = int(m.group(2))
        fname = m.group(3)
        if epoch is not None and ep != int(epoch):
            continue
        entry = gens.setdefault((ep, gen), {"base": None, "wals": []})
        if fname == "base.db.z":
            entry["base"] = k
        else:
            start_f = int(m.group(4))
            end_f = int(m.group(5))
            entry["wals"].append((start_f, end_f, k))

    valid_gens = [(eg, info) for eg, info in gens.items() if info["base"] is not None]
    if not valid_gens:
        raise SqliteLaneError(f"No restorable sqlite-lane snapshots under {prefix}", exit_code=6, reason="no_snapshot")

    (best_ep, best_gen), chosen = max(valid_gens, key=lambda x: x[0])
    enc_key = _derive_key(password, dataset_id) if password else None

    def _get_bytes(k: str) -> bytes:
        st, _, body = store.client.request("GET", k)
        if st != 200:
            raise SqliteLaneError(f"S3 GET failed for {k}: HTTP {st}", exit_code=5)
        return _unpack_blob(body, enc_key, aad_context=k)

    def corrupt(message: str) -> SqliteLaneError:
        return SqliteLaneError(message, exit_code=5, reason="corrupt_wal")

    base_bytes = _get_bytes(chosen["base"])
    parent = os.path.dirname(out_abs)
    os.makedirs(parent, exist_ok=True)

    # Sort by (start_f ASC, end_f DESC) so overlapping retry segments after shipper crash are deduplicated cleanly
    wals = sorted(chosen["wals"], key=lambda x: (x[0], -x[1]))
    frames_replayed = 0
    wal_segments_applied = 0
    wal_hdr_raw: Optional[bytes] = None
    assembled_frames = bytearray()
    expected_next = 0

    for start_f, end_f, k in wals:
        if start_f > expected_next:
            raise SqliteLaneError(
                f"Non-contiguous WAL segment {k}: expected frame <= {expected_next}, got {start_f}",
                exit_code=5, reason="wal_gap",
            )
        raw_chunk = _get_bytes(k)
        try:
            meta_len = struct.unpack(">I", raw_chunk[:4])[0]
            meta = json.loads(raw_chunk[4 : 4 + meta_len].decode("utf-8"))
            if not isinstance(meta, dict):
                raise ValueError("metadata is not an object")
            hdr_bytes = raw_chunk[4 + meta_len : 4 + meta_len + WAL_HEADER_SIZE]
            frame_bytes = raw_chunk[4 + meta_len + WAL_HEADER_SIZE :]
            hdr = parse_wal_header(hdr_bytes)
            if hdr is None or len(hdr_bytes) != WAL_HEADER_SIZE:
                raise ValueError("invalid WAL header")
            expected_meta = {
                "epoch": best_ep, "generation": best_gen,
                "start_frame": start_f, "end_frame": end_f,
                "page_size": hdr.page_size, "checkpoint_seq": hdr.checkpoint_seq,
                "salt1": hdr.salt1, "salt2": hdr.salt2,
            }
            for name, value in expected_meta.items():
                if meta.get(name) != value:
                    raise ValueError(f"metadata {name}={meta.get(name)!r}, expected {value!r}")
            frame_size = WAL_FRAME_HEADER_SIZE + hdr.page_size
            if end_f <= start_f or len(frame_bytes) != (end_f - start_f) * frame_size:
                raise ValueError("WAL segment length does not match its range")
            if wal_hdr_raw is not None and hdr_bytes != wal_hdr_raw:
                raise ValueError("WAL segments belong to different SQLite WAL generations")
            wal_hdr_raw = hdr_bytes
            overlap_end = min(expected_next, end_f)
            overlap = (overlap_end - start_f) * frame_size
            if assembled_frames[start_f * frame_size : overlap_end * frame_size] != frame_bytes[:overlap]:
                raise ValueError("overlapping WAL segments contain different frames")
        except (ValueError, TypeError, KeyError, struct.error, UnicodeError) as e:
            raise corrupt(f"Invalid WAL segment {k}: {e}") from e
        if end_f <= expected_next:
            continue
        assembled_frames.extend(frame_bytes[(expected_next - start_f) * frame_size :])
        expected_next = end_f
        wal_segments_applied += 1

    frames_replayed = expected_next
    with tempfile.TemporaryDirectory(prefix=".grail-sqlite-restore-", dir=parent) as stage:
        staged = os.path.join(stage, "restored.db")
        published = False
        try:
            fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(base_bytes)

            if frames_replayed:
                wal_data = bytes(wal_hdr_raw or b"") + bytes(assembled_frames)
                parsed, checked, checked_bytes = _parse_wal_bytes(wal_data)
                if parsed is None or checked != frames_replayed or checked_bytes != bytes(assembled_frames):
                    raise corrupt("Restored WAL checksum or commit-boundary validation failed")
                if len(base_bytes) < 100 or not base_bytes.startswith(b"SQLite format 3\x00"):
                    raise corrupt("Cannot replay WAL onto an invalid SQLite base")
                base_page_size = int.from_bytes(base_bytes[16:18], "big")
                if base_page_size == 1:
                    base_page_size = 65536
                if base_bytes[18:20] != b"\x02\x02" or base_page_size != parsed.page_size:
                    raise corrupt("SQLite base is incompatible with the stored WAL")
                with open(staged + "-wal", "wb") as wf:
                    wf.write(wal_data)

            conn = sqlite3.connect(staged)
            try:
                if frames_replayed:
                    cp = conn.execute("PRAGMA wal_checkpoint(FULL)").fetchone()
                    if cp is None or cp[0] != 0 or cp[1] != frames_replayed or cp[2] != frames_replayed:
                        raise corrupt(f"SQLite did not replay all {frames_replayed} WAL frames: {cp}")
                    cp = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                    if cp is None or cp[0] != 0:
                        raise corrupt(f"SQLite WAL checkpoint failed: {cp}")
                rows = conn.execute("PRAGMA integrity_check").fetchall()
                integrity = rows[0][0] if rows else "unknown"
                if integrity != "ok" or len(rows) != 1:
                    raise SqliteLaneError(f"Restored SQLite integrity_check failed: {integrity}", exit_code=5, reason="integrity_failed")
            finally:
                conn.close()

            if os.path.exists(staged + "-wal") and os.path.getsize(staged + "-wal") > 0:
                raise corrupt("Restored SQLite database still has an uncheckpointed WAL")
            with open(staged, "rb") as f:
                os.fsync(f.fileno())
            if os.path.isdir(out_abs):
                raise SqliteLaneError(f"Restore destination is a directory: {out_abs}", exit_code=2, reason="invalid_args")

            # Publish only a fully validated database. The previous destination stays at its
            # path throughout. Fold its WAL/journal into it before removing any sidecar, so
            # every crash point leaves either the complete old database or the new one.
            # If the old destination is not a readable SQLite database, keep a durable undo
            # log of its sidecars instead.
            has_sidecars = any(os.path.lexists(out_abs + suf) for suf in _RESTORE_SIDECARS)
            use_undo = False
            if has_sidecars and not _consolidate_restore_destination(out_abs, stage):
                _create_restore_undo(out_abs, stage, staged)
                use_undo = True
            moved: List[Tuple[str, str]] = []
            try:
                for suf in _RESTORE_SIDECARS:
                    side = out_abs + suf
                    if os.path.lexists(side):
                        backup = os.path.join(stage, "previous" + suf)
                        os.replace(side, backup)
                        moved.append((side, backup))
                if moved:
                    # Sidecar removal must be durable before the new database can replace the
                    # old one; otherwise a power loss could pair old sidecars with the new database.
                    _fsync_dir(parent)
                os.replace(staged, out_abs)
                published = True
            except BaseException:
                if not published:
                    if use_undo:
                        _recover_restore_undo(out_abs)
                    else:
                        for side, backup in reversed(moved):
                            os.replace(backup, side)
                raise
            fd = os.open(parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            if use_undo:
                _retire_restore_undo(out_abs)
        except sqlite3.Error as e:
            raise SqliteLaneError(f"Restored SQLite database is invalid: {e}", exit_code=5, reason="integrity_failed") from e

    return {
        "ok": True,
        "dataset": dataset_id,
        "db_id": safe_id,
        "epoch": best_ep,
        "generation": best_gen,
        "wal_segments_applied": wal_segments_applied,
        "frames_replayed": frames_replayed,
        "integrity": integrity,
        "out_path": out_abs,
        "bytes_restored": os.path.getsize(out_abs),
        "elapsed_ms": round((time.monotonic() - t0) * 1000, 1),
    }

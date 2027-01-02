#!/usr/bin/env python3
"""
Phase 1 Native Single-Node OpenZFS 2.4.5 Storage & PITR Backend for Keelstate.

Key invariants (aligned with DESIGN.md Rev 2 & OpenZFS 2.4.5 semantics):
  - One ZFS dataset per bot: <pool>/<parent>/<dataset_id>
  - Always canmount=noauto + explicit mountpoint=<mount_root>/<dataset_id> (never legacy)
  - Native aes-256-gcm encryption with 32-byte raw key derived via HKDF-SHA256, fed strictly via stdin
  - Resolves encryptionroot before load-key / unload-key; never unloads while siblings are mounted
  - Write barrier BEFORE final snapshot on unmount (unmount + readonly=on -> snapshot)
  - Forward-commit PITR restore preserves @ks-pre-restore-* history
  - Prune respects keep_hot duration string, grace_secs, zfs holds (ks:pin), and clone dependencies
"""
from __future__ import annotations

import contextlib
import datetime
import errno
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol, Sequence, Tuple

from backends.base import (
    BackendAuthError,
    BackendConfigError,
    BackendEpochConflictError,
    BackendError,
    BackendIOError,
    BackendOpError,
    LeaseState,
    compute_zfs_key_verifier,
    derive_zfs_raw_key,
    verify_zfs_key_verifier,
    make_snapshot_name,
    validate_zfs_component,
    validate_zfs_dataset_path,
)

SNAP_PREFIX = "ks-pitr-"
SNAP_NAME_RE = re.compile(
    r"^ks-pitr-(?P<tier>[a-z0-9_-]+)-e(?P<epoch>\d+)-g(?P<gen>\d+)-(?P<ts>\d{8}T\d{6}Z)(?:-(?P<suffix>[a-z0-9_-]+))?$"
)


def _now_utc() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _now_iso() -> str:
    return _now_utc().strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_duration_secs(spec: Any) -> int:
    """Parse duration string like '24h', '30m', '7d', '3600s' or int seconds."""
    if isinstance(spec, (int, float)):
        return max(0, int(spec))
    s = str(spec or "24h").strip().lower()
    m = re.match(r"^(\d+)([smhdw]?)$", s)
    if not m:
        raise BackendConfigError(f"Invalid duration specification: {spec!r}")
    val = int(m.group(1))
    unit = m.group(2) or "s"
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]
    return val * mult


def _parse_rfc3339(ts: str) -> datetime.datetime:
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def _consistent_sqlite_backup_and_check(src_db: Path, dst_db: Path) -> Tuple[bool, str]:
    """Run stdlib sqlite3 online backup + PRAGMA integrity_check."""
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    tmp_dst = dst_db.with_suffix(dst_db.suffix + ".tmp")
    src = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=10.0)
    dst = sqlite3.connect(str(tmp_dst))
    try:
        src.backup(dst)
        res = dst.execute("PRAGMA integrity_check;").fetchone()
        ok = bool(res and res[0] == "ok")
        msg = str(res[0] if res else "unknown")
    finally:
        dst.close()
        src.close()
    if not ok:
        try:
            tmp_dst.unlink(missing_ok=True)
        except OSError:
            pass
        return False, msg
    os.replace(tmp_dst, dst_db)
    return True, "ok"


# ---------------------------------------------------------------------------
# ZFS Command Runner
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ZfsCmdResult:
    returncode: int
    stdout: str
    stderr: str


ZFS_ALLOWED_CIPHERS = frozenset({
    "on", "aes-128-ccm", "aes-192-ccm", "aes-256-ccm", "aes-128-gcm", "aes-192-gcm", "aes-256-gcm",
})


_SECRET_ENV = frozenset({
    "GRAIL_BUNDLE", "GRAIL_MASTER_KEY", "ZEROFS_PASSWORD", "BOT_WS_PASSWORD",
    "BOT_WS_ACCESS_KEY", "BOT_WS_SECRET_KEY", "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN",
})
_SECRET_ENV_PREFIX = ("ZEROFS_PASSWORD_", "BOT_WS_PASSWORD_")
_SECRET_ENV_SUFFIX = ("_PASSWORD", "_SECRET", "_SECRET_KEY", "_SECRET_ACCESS_KEY",
                      "_ACCESS_KEY_ID", "_MASTER_KEY", "_PRIVATE_KEY", "_TOKEN",
                      "_AUTHORIZATION_TOKEN")


def sanitized_zfs_env(env=None):
    """Environment for zfs/sudo/ssh children without Keelstate master secrets or S3 keys."""
    src = os.environ if env is None else env
    return {
        k: v for k, v in src.items()
        if not (k in _SECRET_ENV or k.startswith(_SECRET_ENV_PREFIX) or k.endswith(_SECRET_ENV_SUFFIX))
    }


class ZfsRunner(Protocol):
    def run(
        self,
        cmd: Sequence[str],
        *,
        input_bytes: Optional[bytes] = None,
        check: bool = True,
        timeout: float = 60.0,
    ) -> ZfsCmdResult: ...


class SubprocessZfsRunner:
    """Strict shell=False runner for zfs/zpool commands. Never logs input_bytes."""

    def __init__(self, use_sudo: bool = False, zfs_bin: str = "zfs", zpool_bin: str = "zpool") -> None:
        self.use_sudo = use_sudo
        self.zfs_bin = zfs_bin
        self.zpool_bin = zpool_bin

    def _resolve_argv(self, cmd: Sequence[str]) -> List[str]:
        if not cmd:
            raise BackendConfigError("Empty ZFS command")
        head = cmd[0]
        if head == "zfs":
            argv = [self.zfs_bin, *cmd[1:]]
        elif head == "zpool":
            argv = [self.zpool_bin, *cmd[1:]]
        else:
            raise BackendConfigError(f"Unsupported runner binary: {head!r}")
        if self.use_sudo:
            argv = ["sudo", "-n", *argv]
        return argv

    def run(
        self,
        cmd: Sequence[str],
        *,
        input_bytes: Optional[bytes] = None,
        check: bool = True,
        timeout: float = 60.0,
    ) -> ZfsCmdResult:
        argv = self._resolve_argv(cmd)
        try:
            p = subprocess.run(
                argv,
                input=input_bytes,
                capture_output=True,
                check=False,
                timeout=timeout,
                env=sanitized_zfs_env(),
            )
        except subprocess.TimeoutExpired as e:
            raise BackendIOError(f"ZFS command timed out after {timeout}s: {' '.join(cmd)}") from e
        except FileNotFoundError as e:
            raise BackendConfigError(f"ZFS binary not found: {argv[0]}") from e
        stdout = p.stdout.decode("utf-8", errors="replace")
        stderr = p.stderr.decode("utf-8", errors="replace")
        res = ZfsCmdResult(returncode=p.returncode, stdout=stdout, stderr=stderr)
        if check and res.returncode != 0:
            raise BackendOpError(f"ZFS command failed (rc={res.returncode}): {' '.join(cmd)}: {stderr.strip()}")
        return res


# ---------------------------------------------------------------------------
# Phase 1 Local Single-Node Epoch Authority (atomic flock + fsync + rename)
# ---------------------------------------------------------------------------

class LocalZfsEpochAuthority:
    """Single-node atomic epoch/owner store using flock + fsync + rename.

    Implements the full EpochAuthority protocol matching s3_epoch.EpochStore contracts.
    Phase 3 extends this with SshWitnessEpochAuthority / non-overlapping leases.
    """

    def __init__(self, registry_dir: str) -> None:
        self.base_dir = Path(registry_dir) / "zfs-epoch"
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.last_replaced_rec: Optional[Dict[str, Any]] = None

    def _state_file(self, dataset: str) -> Path:
        ds = validate_zfs_component(dataset, "dataset")
        return self.base_dir / f"{ds}.json"

    def _lock_file(self, dataset: str) -> Path:
        ds = validate_zfs_component(dataset, "dataset")
        return self.base_dir / f"{ds}.lock"

    @staticmethod
    def _etag_of(raw_bytes: bytes) -> str:
        return hashlib.sha256(raw_bytes).hexdigest()[:32]

    def _read_unlocked(self, path: Path) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        if not path.exists():
            return None, None
        raw = path.read_bytes()
        try:
            doc = json.loads(raw.decode("utf-8"))
        except Exception as e:
            raise BackendIOError(f"Corrupt local epoch record {path}: {e}") from e
        if not isinstance(doc, dict):
            raise BackendIOError(f"Corrupt local epoch record {path}: expected JSON object")
        return doc, self._etag_of(raw)

    def _write_atomic_unlocked(self, path: Path, rec: Dict[str, Any]) -> str:
        raw = json.dumps(rec, indent=2, sort_keys=True).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(prefix=".epoch-", suffix=".tmp", dir=str(path.parent))
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, path)
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return self._etag_of(raw)

    def verify_cas_support(self) -> Dict[str, Any]:
        return {"ok": True, "authority": "local_flock", "dir": str(self.base_dir), "verified_at": _now_iso()}

    def get_owner(
        self,
        dataset: str,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        lpath = self._lock_file(dataset)
        spath = self._state_file(dataset)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_SH)
            try:
                return self._read_unlocked(spath)
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def promote_epoch(
        self,
        dataset: str,
        host_id: str,
        expect_epoch: Optional[int] = None,
        promote_id: Optional[str] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        initial_owner: Optional[Tuple[Optional[Dict[str, Any]], Optional[str]]] = None,
        min_new_epoch: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[str]]:
        pid = promote_id or uuid.uuid4().hex
        lpath = self._lock_file(dataset)
        spath = self._state_file(dataset)
        self.last_replaced_rec = None
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                cur, cur_etag = self._read_unlocked(spath)
                if cur is not None and cur.get("promote_id") == pid:
                    return cur, cur_etag
                if initial_owner is not None:
                    _, exp_etag = initial_owner
                    if exp_etag != cur_etag:
                        raise BackendEpochConflictError(
                            f"Concurrent promote conflict for '{dataset}': etag changed"
                        )
                cur_epoch = int(cur.get("epoch", 0)) if cur is not None else 0
                if expect_epoch is not None and expect_epoch != cur_epoch:
                    raise BackendEpochConflictError(
                        f"Epoch mismatch for '{dataset}': expected {expect_epoch}, actual {cur_epoch}"
                    )
                prev = cur or {}
                new_rec: Dict[str, Any] = {
                    **{k: v for k, v in prev.items() if k not in ("flush_id",)},
                    "schema_version": 1,
                    "dataset": dataset,
                    "epoch": max(cur_epoch + 1, int(min_new_epoch or 0)),
                    "owner": host_id,
                    "generation": int(prev.get("generation", 0)) + 1,
                    "promote_id": pid,
                    "promoted_at": _now_iso(),
                    "flushed_at": prev.get("flushed_at"),
                    "prev_owner": prev.get("owner"),
                }
                for k, v in (extra_fields or {}).items():
                    if k not in ("schema_version", "dataset", "epoch", "owner", "generation", "promote_id"):
                        new_rec[k] = v
                new_etag = self._write_atomic_unlocked(spath, new_rec)
                self.last_replaced_rec = cur
                return new_rec, new_etag
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def record_flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        *,
        head_guid: Optional[str] = None,
    ) -> Dict[str, Any]:
        lpath = self._lock_file(dataset)
        spath = self._state_file(dataset)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                cur, _ = self._read_unlocked(spath)
                if cur is None:
                    raise BackendEpochConflictError(f"Dataset '{dataset}' has no owner record")
                if int(cur.get("epoch", 0)) != int(epoch) or cur.get("owner") != host_id:
                    raise BackendEpochConflictError(
                        f"Stale writer for '{dataset}': local (host={host_id}, epoch={epoch}), "
                        f"authoritative (host={cur.get('owner')}, epoch={cur.get('epoch')})"
                    )
                new_rec = dict(cur)
                new_rec["generation"] = int(cur.get("generation", 0)) + 1
                new_rec["flush_id"] = uuid.uuid4().hex
                new_rec["flushed_at"] = _now_iso()
                if head_guid is not None:
                    new_rec["head_guid"] = head_guid
                self._write_atomic_unlocked(spath, new_rec)
                return new_rec
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def rollback_epoch(
        self,
        dataset: str,
        expected_etag: Optional[str],
        prev_rec: Optional[Dict[str, Any]],
    ) -> bool:
        if not expected_etag:
            return False
        lpath = self._lock_file(dataset)
        spath = self._state_file(dataset)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                _, cur_etag = self._read_unlocked(spath)
                if cur_etag != expected_etag:
                    return False
                if prev_rec is None:
                    spath.unlink(missing_ok=True)
                    return True
                self._write_atomic_unlocked(spath, prev_rec)
                return True
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def update_password_verifier(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        pw_salt: str,
        pw_verifier: str,
    ) -> Optional[Dict[str, Any]]:
        lpath = self._lock_file(dataset)
        spath = self._state_file(dataset)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                cur, _ = self._read_unlocked(spath)
                if not cur or cur.get("owner") != host_id or int(cur.get("epoch", 0)) != int(epoch):
                    return None
                updated = dict(cur)
                updated["pw_salt"] = pw_salt
                updated["pw_verifier"] = pw_verifier
                self._write_atomic_unlocked(spath, updated)
                return updated
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


# ---------------------------------------------------------------------------
# Native OpenZFS Storage Backend (Phase 1 Single-Node)
# ---------------------------------------------------------------------------

def default_profile_properties() -> Dict[str, str]:
    """Round 11: default dataset properties from the vendored PROPS-CANDIDATES.json (schema 4.0)."""
    fallback = {"atime": "off", "xattr": "sa", "compression": "lz4"}
    try:
        doc = json.loads(Path(__file__).resolve().with_name("props_candidates.json").read_text())
        props = (doc.get("default_profile") or {}).get("properties") or doc.get("universal_defaults") or {}
        out = {str(k): str(v) for k, v in props.items()}
        return out or fallback
    except Exception:
        return fallback


class ZfsStorageBackend:
    name = "zfs"

    def __init__(
        self,
        *,
        runner: ZfsRunner,
        epoch_authority: LocalZfsEpochAuthority,
        pool: str,
        parent_dataset: str,
        mount_root: str,
        zfs_cfg: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.runner = runner
        self.epoch_authority = epoch_authority
        self.pool = validate_zfs_component(pool, "pool")
        self.parent_dataset = validate_zfs_dataset_path(parent_dataset) if parent_dataset else ""
        self.mount_root = os.path.abspath(mount_root)
        self.zfs_cfg = zfs_cfg or {}
        # Round 7: distributed mode. When a witness authority is bound, every transition to writable
        # goes through the pool gate and a witness check; legacy bypass paths refuse.
        self.witness_authority = None
        self.witness_scope: Optional[str] = None
        self.witness_host: Optional[str] = None
        self.witness_configured = bool(
            self.zfs_cfg.get("distributed_lease") or self.zfs_cfg.get("lease_state_dir")
            or self.zfs_cfg.get("lease_group") or self.zfs_cfg.get("witness")
        )
        enc_cfg = self.zfs_cfg.get("encryption") if isinstance(self.zfs_cfg.get("encryption"), dict) else {}
        self.encryption_enabled = bool(enc_cfg.get("enabled", True))
        self.encryption_cipher = str(enc_cfg.get("cipher", "aes-256-gcm"))
        if self.encryption_enabled and self.encryption_cipher not in ZFS_ALLOWED_CIPHERS:
            raise BackendConfigError(
                f"Unsupported ZFS encryption cipher {self.encryption_cipher!r}; "
                f"expected one of {sorted(ZFS_ALLOWED_CIPHERS)}"
            )
        self.encryption_kdf = str(enc_cfg.get("kdf", "scrypt-v1"))
        self._lock_dir = Path(self.epoch_authority.base_dir).parent / "zfs-locks"
        self._lock_dir.mkdir(parents=True, exist_ok=True)
        self.auto_create = bool(self.zfs_cfg.get("auto_create", True))
        self.dataset_defaults: Dict[str, str] = default_profile_properties()
        raw_defaults = self.zfs_cfg.get("dataset_defaults")
        if isinstance(raw_defaults, dict):
            for k, v in raw_defaults.items():
                if k not in ("canmount", "mountpoint", "encryption", "keyformat", "keylocation"):
                    self.dataset_defaults[str(k)] = str(v)

    def parent_path(self) -> str:
        return f"{self.pool}/{self.parent_dataset}" if self.parent_dataset else self.pool

    def dataset_path(self, dataset: str) -> str:
        ds = validate_zfs_component(dataset, "dataset")
        return f"{self.parent_path()}/{ds}"

    def mountpoint_for(self, dataset: str) -> str:
        ds = validate_zfs_component(dataset, "dataset")
        return os.path.join(self.mount_root, ds)

    def dataset_exists(self, ds_path: str) -> bool:
        r = self.runner.run(["zfs", "list", "-H", "-o", "name", ds_path], check=False)
        if r.returncode == 0:
            return True
        err_l = r.stderr.lower()
        if "does not exist" in err_l or "no such" in err_l:
            return False
        raise BackendOpError(f"Failed to probe ZFS dataset '{ds_path}': {r.stderr.strip()}")

    def get_prop(self, target: str, prop: str) -> str:
        r = self.runner.run(["zfs", "get", "-Hp", "-o", "value", prop, target])
        return r.stdout.strip()

    def get_props(self, target: str, props: Sequence[str]) -> Dict[str, str]:
        r = self.runner.run(["zfs", "get", "-Hp", "-o", "property,value", ",".join(props), target])
        out: Dict[str, str] = {}
        for line in r.stdout.splitlines():
            if "\t" in line:
                k, v = line.split("\t", 1)
                out[k.strip()] = v.strip()
        return out

    def storage_identity(self, dataset: str) -> Dict[str, Any]:
        ds_path = self.dataset_path(dataset)
        pr = self.runner.run(["zpool", "list", "-Hp", "-o", "guid", self.pool], check=False)
        pool_guid = pr.stdout.strip() if pr.returncode == 0 else None
        ds_guid = self.get_prop(ds_path, "guid") if self.dataset_exists(ds_path) else None
        return {
            "backend": "zfs",
            "pool": self.pool,
            "pool_guid": pool_guid,
            "dataset_path": ds_path,
            "dataset_guid": ds_guid,
        }

    def preflight(self, dataset: str) -> Dict[str, Any]:
        ver_r = self.runner.run(["zfs", "--version"], check=False)
        if ver_r.returncode != 0:
            raise BackendConfigError(f"zfs binary unavailable: {ver_r.stderr.strip()}")
        pool_r = self.runner.run(["zpool", "list", "-Hp", "-o", "name,health,guid", self.pool], check=False)
        if pool_r.returncode != 0:
            raise BackendConfigError(f"ZFS pool '{self.pool}' not found or not imported: {pool_r.stderr.strip()}")
        parts = pool_r.stdout.strip().split("\t")
        health = parts[1] if len(parts) > 1 else "UNKNOWN"
        pool_guid = parts[2] if len(parts) > 2 else ""
        if health not in ("ONLINE", "DEGRADED"):
            raise BackendOpError(f"ZFS pool '{self.pool}' unhealthy: {health}")
        json_r = self.runner.run(["zfs", "list", "-j", self.pool], check=False)
        json_ok = json_r.returncode == 0 and json_r.stdout.lstrip().startswith("{")
        ds_path = self.dataset_path(dataset)
        return {
            "ok": True,
            "backend": "zfs",
            "zfs_version": ver_r.stdout.strip(),
            "json_output_supported": json_ok,
            "pool": self.pool,
            "pool_health": health,
            "pool_guid": pool_guid,
            "dataset_path": ds_path,
            "dataset_exists": self.dataset_exists(ds_path),
            "authority": self.epoch_authority.verify_cas_support(),
        }

    @contextlib.contextmanager
    def dataset_lock(self, dataset: str):
        ds = validate_zfs_component(dataset, "dataset")
        lp = self._lock_dir / f"{ds}.lock"
        with open(lp, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def _raw_key(self, dataset: str, master_key: Optional[bytes], *, kdf: Optional[str] = None) -> bytes:
        if master_key is None:
            raise BackendAuthError(
                f"Encryption enabled for ZFS dataset '{dataset}', but no master_key was provided"
            )
        return derive_zfs_raw_key(master_key, dataset, kdf=kdf or self.encryption_kdf)

    def _check_encroot_and_verifier(
        self, dataset: str, ds_path: str, props: Dict[str, str], master_key: Optional[bytes]
    ) -> Tuple[str, bytes]:
        encroot = props.get("encryptionroot") or ds_path
        # Reject inherited ancestor encryptionroot (managed datasets must own their encryptionroot)
        if encroot != ds_path and not ds_path.startswith(encroot + "-"):
            raise BackendAuthError(
                f"Dataset '{ds_path}' inherits foreign encryptionroot '{encroot}'; "
                f"managed Keelstate datasets must own their encryptionroot"
            )
        ds_kdf = props.get("org.keelstate:kdf")
        kdf = ds_kdf if ds_kdf and ds_kdf != "-" else self.encryption_kdf
        raw_key = self._raw_key(dataset, master_key, kdf=kdf)
        stored_ver = props.get("org.keelstate:key_verifier")
        if stored_ver and stored_ver != "-":
            if not verify_zfs_key_verifier(raw_key, dataset, stored_ver):
                raise BackendAuthError(
                    f"Encryption key verifier mismatch for ZFS dataset '{ds_path}'"
                )
        else:
            # No stored verifier: ask ZFS itself. 'zfs load-key -n' checks the wrapping key
            # without loading it, both when the key is unloaded and when it is loaded
            # (verified on OpenZFS 2.4.5 with keylocation=prompt). Fail closed.
            r = self.runner.run(["zfs", "load-key", "-n", encroot], input_bytes=raw_key, check=False)
            if r.returncode != 0:
                raise BackendAuthError(
                    f"Encryption key rejected by 'zfs load-key -n' for ZFS dataset '{ds_path}' "
                    f"(encroot={encroot}, no stored key verifier)"
                )
        return encroot, raw_key

    def validate_key(self, dataset: str, master_key: bytes) -> bool:
        ds_path = self.dataset_path(dataset)
        if not self.dataset_exists(ds_path):
            self._raw_key(dataset, master_key)
            return True
        props = self.get_props(
            ds_path,
            ["encryption", "encryptionroot", "keystatus", "org.keelstate:kdf", "org.keelstate:key_verifier"],
        )
        if props.get("encryption", "off") == "off":
            if self.encryption_enabled:
                raise BackendAuthError(
                    f"Encryption enabled by policy, but existing ZFS dataset '{ds_path}' is unencrypted"
                )
            return True
        encroot, raw_key = self._check_encroot_and_verifier(dataset, ds_path, props, master_key)
        if props.get("keystatus") != "available":
            r = self.runner.run(["zfs", "load-key", "-n", encroot], input_bytes=raw_key, check=False)
            if r.returncode != 0:
                raise BackendAuthError(f"Invalid encryption key for ZFS dataset '{ds_path}' (encroot={encroot})")
        return True

    def _recover_interrupted_restore(self, dataset: str, ds_path: str) -> None:
        """Round 11: if an in-place restore crashed after renaming the live dataset to
        <ds>-prerestore-*, never create a fresh empty dataset. Roll the interrupted restore back
        (rename the pre-restore dataset back) or refuse."""
        parent = ds_path.rsplit("/", 1)[0]
        r = self.runner.run(["zfs", "list", "-Hp", "-r", "-o", "name", parent], check=False)
        if r.returncode != 0:
            err_l = r.stderr.lower()
            if "does not exist" in err_l or "no such" in err_l:
                return
            raise BackendOpError(
                f"Cannot check '{parent}' for interrupted restores of '{ds_path}'; "
                f"refusing to create a new dataset: {r.stderr.strip()}")
        prefix = f"{ds_path}-prerestore-"
        olds = sorted(n.strip() for n in r.stdout.splitlines() if n.strip().startswith(prefix))
        if not olds:
            return
        if len(olds) > 1:
            raise BackendOpError(
                f"Dataset '{ds_path}' is missing and several interrupted-restore copies exist {olds}; "
                f"refusing to create an empty dataset, recover manually")
        old = olds[0]
        mnt = self.mountpoint_for(dataset)
        self.runner.run(["zfs", "rename", old, ds_path])
        self.runner.run(["zfs", "set", f"mountpoint={mnt}", "canmount=noauto", "readonly=on", ds_path], check=False)

    def ensure_dataset(self, dataset: str, master_key: Optional[bytes]) -> str:
        ds_path = self.dataset_path(dataset)
        if self.dataset_exists(ds_path):
            return ds_path
        self._recover_interrupted_restore(dataset, ds_path)
        if self.dataset_exists(ds_path):
            return ds_path
        if not self.auto_create:
            raise BackendConfigError(f"ZFS dataset '{ds_path}' does not exist and auto_create=false")
        parent = self.parent_path()
        if parent != self.pool and not self.dataset_exists(parent):
            self.runner.run(["zfs", "create", "-p", "-o", "canmount=off", "-o", "mountpoint=none", parent])
        mnt = self.mountpoint_for(dataset)
        os.makedirs(mnt, exist_ok=True)
        cmd = ["zfs", "create"]
        input_bytes: Optional[bytes] = None
        if self.encryption_enabled:
            input_bytes = self._raw_key(dataset, master_key)
            key_ver = compute_zfs_key_verifier(input_bytes, dataset)
            cmd += [
                "-o", f"encryption={self.encryption_cipher}",
                "-o", "keyformat=raw",
                "-o", "keylocation=prompt",
                "-o", f"org.keelstate:kdf={self.encryption_kdf}",
                "-o", f"org.keelstate:key_verifier={key_ver}",
            ]
        for k, v in sorted(self.dataset_defaults.items()):
            cmd += ["-o", f"{k}={v}"]
        cmd += [
            "-o", "canmount=noauto",
            "-o", f"mountpoint={mnt}",
            "-o", "readonly=on",
            "-o", "org.keelstate:schema=1",
            "-o", f"org.keelstate:dataset={dataset}",
            "-o", "org.keelstate:role=standby",
            ds_path,
        ]
        self.runner.run(cmd, input_bytes=input_bytes)
        return ds_path

    def _ensure_key_loaded(self, dataset: str, ds_path: str, master_key: Optional[bytes]) -> None:
        props = self.get_props(
            ds_path,
            ["encryption", "encryptionroot", "keystatus", "org.keelstate:kdf", "org.keelstate:key_verifier"],
        )
        if props.get("encryption", "off") == "off":
            if self.encryption_enabled:
                raise BackendAuthError(
                    f"Encryption enabled by policy, but existing ZFS dataset '{ds_path}' is unencrypted"
                )
            return
        encroot, raw_key = self._check_encroot_and_verifier(dataset, ds_path, props, master_key)
        if props.get("keystatus") == "available":
            return
        r = self.runner.run(["zfs", "load-key", encroot], input_bytes=raw_key, check=False)
        if r.returncode != 0:
            raise BackendAuthError(f"Failed to load ZFS key for '{encroot}': {r.stderr.strip()}")

    def _any_mounted_for_encroot(self, encroot: str) -> bool:
        r = self.runner.run(["zfs", "list", "-Hp", "-o", "name,encryptionroot,mounted", "-r", self.pool], check=False)
        if r.returncode != 0:
            return True
        for line in r.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) >= 3 and parts[1] == encroot and parts[2] == "yes":
                return True
        return False

    def promote_mount(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        master_key: Optional[bytes],
    ) -> Dict[str, Any]:
        if self.witness_authority is None:
            if not self.witness_configured:
                pr = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "org.keelstate:witness", self.pool], check=False)
                pv = (pr.stdout or "").strip()
                if pr.returncode != 0 or pv not in ("on", "-", ""):
                    raise BackendConfigError(
                        f"Cannot read witness mode of pool '{self.pool}'; refusing promote (fail closed)")
                if pv == "on":
                    self.witness_configured = True
            if self.witness_configured:
                raise BackendConfigError(
                    "Witness is configured but no witness authority is bound to this backend; refusing promote_mount"
                )
            # Round 10: local promote holds the pool gate and re-reads the persisted witness marker under it,
            # so it cannot race with witness enrollment on this pool.
            from backends.zfs_gate import pool_gate
            with pool_gate(self.pool, self.runner):
                if not self.witness_configured and type(self.runner).__name__ != "FakeZfsRunner":
                    pr2 = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "org.keelstate:witness", self.pool], check=False)
                    if pr2.returncode != 0 or (pr2.stdout or "").strip() == "on":
                        raise BackendConfigError(
                            f"Pool '{self.pool}' is in witness mode (or marker unreadable); refusing local promote")
                return self._promote_mount_unchecked(dataset, host_id, epoch, promote_id, master_key)
        if type(self.runner).__name__ == "FakeZfsRunner":
            # In-memory test runner: no host process exists, so run the same checks in-process under the gate.
            from backends.zfs_gate import pool_gate
            with pool_gate(self.pool, self.runner):
                rec = self._witness_grant(dataset, host_id, epoch, promote_id)
                self._check_host_binding(host_id, rec)
                self._check_provenance(dataset, host_id, rec)
                res = self._promote_mount_unchecked(dataset, host_id, epoch, promote_id, master_key)
                self._witness_grant(dataset, host_id, epoch, promote_id)
                return res
        store = self.witness_authority.store
        witness_file = getattr(store, "base_dir", None)
        if self.witness_host is not None and host_id != self.witness_host:
            raise BackendEpochConflictError(f"Backend is bound to host '{self.witness_host}'; refusing RW request for '{host_id}'")
        ds_path = self.dataset_path(dataset)
        if not self.dataset_exists(ds_path):
            raise BackendOpError(f"Dataset '{ds_path}' does not exist; refusing RW (fail closed)")
        self._ensure_key_loaded(dataset, ds_path, master_key)
        mnt = self.mountpoint_for(dataset)
        os.makedirs(mnt, exist_ok=True)
        from backends.zfs_gate import run_gated_helper, run_gated_helper_relay
        request_ = {
            "pool": self.pool, "ds_path": ds_path, "dataset": dataset, "host": host_id, "epoch": int(epoch),
            "promote_id": promote_id, "witness_file": str(witness_file) if witness_file is not None else None, "scope": self.witness_scope,
            "sudo": bool(getattr(self.runner, "use_sudo", False)),
            "commands": [
                ["zfs", "set", "readonly=off", "canmount=noauto", f"mountpoint={mnt}", "org.keelstate:role=primary",
                 f"org.keelstate:epoch={epoch}", f"org.keelstate:owner={host_id}",
                 f"org.keelstate:promote_id={promote_id}", ds_path],
                ["zfs", "mount", ds_path],
            ],
        }
        if witness_file is None:
            def _read_rec():
                rec_, _ = self.witness_authority.store.get(self.witness_scope)
                return rec_
            res_h = run_gated_helper_relay(self.runner, request_, _read_rec)
        else:
            res_h = run_gated_helper(self.runner, request_)
        if not res_h.get("ok"):
            raise BackendEpochConflictError(f"Gated promote refused for '{dataset}': {res_h.get('error')}")
        return {
            "ok": True, "backend": "zfs", "dataset": dataset, "dataset_path": ds_path, "mountpoint": mnt,
            "epoch": epoch, "owner": host_id, "promote_id": promote_id, "readonly": False,
        }

    def pool_witness_marked(self) -> bool:
        """Round 9: witness mode persisted on the pool; unreadable marker counts as marked (fail closed)."""
        if type(self.runner).__name__ == "FakeZfsRunner" and not hasattr(self.runner, "pool_props"):
            pass
        pr = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "org.keelstate:witness", self.pool], check=False)
        pv = (pr.stdout or "").strip()
        if pr.returncode != 0:
            return True
        return pv == "on"

    def bind_witness(self, authority: Any, scope: str, host_id: str) -> None:
        self.witness_authority = authority
        self.witness_scope = authority.scope_for(scope)
        self.witness_host = host_id
        self.witness_configured = True

    def _witness_grant(self, dataset: str, host_id: str, epoch: int, promote_id: str) -> Dict[str, Any]:
        if self.witness_host is not None and host_id != self.witness_host:
            raise BackendEpochConflictError(
                f"Backend is bound to host '{self.witness_host}'; refusing RW request for '{host_id}'"
            )
        rec, _ = self.witness_authority.store.get(self.witness_scope)
        if rec is None:
            raise BackendEpochConflictError(f"No witness record for '{self.witness_scope}'; refusing RW")
        phase = "released" if rec.get("released") is True else str(rec.get("phase") or "active")
        ho = rec.get("handover") or {}
        granted = (
            rec.get("owner") == host_id and int(rec.get("epoch", -1)) == int(epoch)
            and rec.get("promote_id") == promote_id
            and (phase == "active" or (phase == "handover" and ho.get("stage") == "transferred"
                                       and ho.get("dst_host") == host_id))
        )
        if not granted:
            raise BackendEpochConflictError(
                f"Witness does not grant RW on '{dataset}' to ({host_id}, e={epoch}, pid={promote_id}); "
                f"record owner={rec.get('owner')} epoch={rec.get('epoch')} phase={phase}"
            )
        members = rec.get("datasets")
        if members is not None and dataset not in members:
            raise BackendEpochConflictError(f"Dataset '{dataset}' is not in witness group {members}")
        return rec

    def _check_host_binding(self, host_id: str, rec: Dict[str, Any]) -> None:
        """Same rule as zfs_gate_helper.binding_error (in-memory runner path)."""
        r = self.runner.run(["zpool", "list", "-Hp", "-o", "guid", self.pool], check=False)
        guid = (r.stdout or "").strip().split("	")[-1]
        pools = (rec or {}).get("host_pools") or {}
        parents = (rec or {}).get("host_parents") or {}
        if r.returncode != 0 or pools.get(host_id) != guid:
            raise BackendEpochConflictError(
                f"Pool GUID {guid} is not bound to witness host '{host_id}' ({pools.get(host_id)}); refusing RW")
        if parents.get(host_id) != str(self.parent_dataset or ""):
            raise BackendEpochConflictError(
                f"Parent dataset '{self.parent_dataset}' is not bound to witness host '{host_id}'; refusing RW")

    def _check_provenance(self, dataset: str, host_id: str, rec: Dict[str, Any]) -> None:
        ds_path = self.dataset_path(dataset)
        if not self.dataset_exists(ds_path):
            raise BackendOpError(f"Dataset '{ds_path}' does not exist; refusing RW (fail closed)")
        if self.get_prop(ds_path, "receive_resume_token") not in ("", "-"):
            raise BackendOpError(f"Dataset '{ds_path}' has an incomplete receive; refusing RW")
        if self.get_prop(ds_path, "mounted") == "yes" and self.get_prop(ds_path, "readonly") == "off":
            if self.get_prop(ds_path, "org.keelstate:lease_id") == str(rec.get("lease_id")):
                return  # already writable under this same lease instance
            raise BackendEpochConflictError(f"Dataset '{ds_path}' is writable under a different lease; refusing")
        if self.get_prop(ds_path, "mounted") != "no" or self.get_prop(ds_path, "readonly") != "on":
            raise BackendOpError(f"Dataset '{ds_path}' is in an intermediate mount state; refusing RW")
        if self.get_prop(ds_path, "org.keelstate:lease_id") == str(rec.get("lease_id")):
            return  # re-activation by the same lease instance (e.g. after self-fence of own writes)
        heads = rec.get("heads") or {}
        prev = rec.get("prev_owner")
        if dataset not in heads and rec.get("bootstrap") is True:
            return  # bootstrap lineage: this host created the data and no other host ever owned the scope
        if dataset not in heads:
            raise BackendOpError(f"No witness provenance (heads) for '{dataset}'; refusing RW (fail closed)")
        if self.get_prop(ds_path, "written") not in ("0", "0B"):
            raise BackendOpError(f"Replica '{ds_path}' diverged from its head snapshot; refusing RW")
        r = self.runner.run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", ds_path], check=False)
        rows = [l.split("\t") for l in r.stdout.splitlines() if "\t" in l]
        if r.returncode != 0 or not rows or rows[-1][1].strip() != str(heads[dataset]):
            raise BackendOpError(f"Replica '{ds_path}' head does not match witness provenance {heads[dataset]}")

    def _promote_mount_unchecked(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        master_key: Optional[bytes],
    ) -> Dict[str, Any]:
        ds_path = self.ensure_dataset(dataset, master_key)
        # Abort any stale partial receive & reinspect existence (OpenZFS recv -A may destroy initial recv)
        token = self.get_prop(ds_path, "receive_resume_token")
        if token and token != "-":
            self.runner.run(["zfs", "recv", "-A", ds_path])
            if not self.dataset_exists(ds_path):
                raise BackendOpError(
                    f"Aborted incomplete initial receive destroyed '{ds_path}'; cannot promote without a valid base"
                )
        self._ensure_key_loaded(dataset, ds_path, master_key)
        mnt = self.mountpoint_for(dataset)
        os.makedirs(mnt, exist_ok=True)
        self.runner.run([
            "zfs", "set",
            "readonly=off",
            "canmount=noauto",
            f"mountpoint={mnt}",
            "org.keelstate:role=primary",
            f"org.keelstate:epoch={epoch}",
            f"org.keelstate:owner={host_id}",
            f"org.keelstate:promote_id={promote_id}",
            ds_path,
        ])
        if self.get_prop(ds_path, "mounted") != "yes":
            try:
                self.runner.run(["zfs", "mount", ds_path])
            except Exception:
                self.runner.run(["zfs", "set", "readonly=on", "org.keelstate:role=standby", ds_path], check=False)
                raise
        if (
            isinstance(self.runner, SubprocessZfsRunner)
            and self.runner.use_sudo
            and hasattr(os, "geteuid")
            and os.geteuid() != 0
        ):
            self._claim_root_owned_mountpoint(dataset, ds_path, mnt)
        return {
            "ok": True,
            "backend": "zfs",
            "dataset": dataset,
            "dataset_path": ds_path,
            "mountpoint": mnt,
            "epoch": epoch,
            "owner": host_id,
            "promote_id": promote_id,
            "readonly": False,
        }

    def _claim_root_owned_mountpoint(self, dataset: str, ds_path: str, mnt: str) -> None:
        """Give the unprivileged caller write access to a freshly promoted mountpoint.

        With use_sudo the dataset root is created root:root, so the daemon cannot export into it.
        The privileged helper (backends/zfs_claim_helper.py, run via sudo -n) opens the path with
        O_NOFOLLOW|O_DIRECTORY, checks on that descriptor that it is a root-owned dataset root
        mount of this Keelstate dataset, and fchowns the descriptor, all in one process.
        """
        helper = os.path.join(os.path.dirname(os.path.abspath(__file__)), "zfs_claim_helper.py")
        try:
            r = subprocess.run(
                ["sudo", "-n", sys.executable or "python3", helper, mnt, ds_path, dataset,
                 str(os.getuid()), str(os.getgid())],
                capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=30,
            )
            try:
                res = json.loads((r.stdout or "").strip().splitlines()[-1])
            except (ValueError, IndexError):
                res = {"ok": False, "reason": f"helper_rc={r.returncode}"}
        except (OSError, subprocess.TimeoutExpired) as e:
            res = {"ok": False, "reason": type(e).__name__}
        if not os.access(mnt, os.W_OK):
            raise BackendOpError(
                f"ZFS mountpoint '{mnt}' of '{dataset}' is not writable by uid {os.getuid()} after promote "
                f"(claim: {res.get('reason')})")

    def _run_sqlite_pre_snapshot(self, mnt: str, sqlite_dbs: Optional[Sequence[Dict[str, Any]]]) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        for entry in (sqlite_dbs or []):
            src = Path(entry["source"])
            if not src.exists():
                continue
            dest_rel = entry.get("dest_rel") or src.name
            dst = Path(mnt) / dest_rel
            ok, msg = _consistent_sqlite_backup_and_check(src, dst)
            if not ok:
                raise BackendOpError(f"SQLite backup integrity check failed for {src}: {msg}")
            results.append({"source": str(src), "dest": str(dst), "integrity": msg})
        return results

    def _create_snapshot_unique(self, snap: str, props: Sequence[str]) -> str:
        """Create snapshot snap; if that exact name already exists, retry with -r2, -r3, ...

        Snapshot names carry a one-second timestamp and generation = owner generation + 1.
        Two snapshots in the same second that both use the same next generation (for example a
        flush and a history snapshot, or a retry after a crash between snapshot and
        record_flush) collide, and the failed flush made the daemon back off. The optional
        suffix is part of SNAP_NAME_RE, so listing, selectors and prune keep working.
        """
        for n in range(1, 50):
            cand = snap if n == 1 else f"{snap}-r{n}"
            r = self.runner.run(["zfs", "snapshot", *props, cand], check=False)
            if r.returncode == 0:
                return cand
            err = (r.stderr or "").lower()
            if "already exists" not in err:
                raise BackendOpError(f"ZFS command failed (rc={r.returncode}): zfs snapshot {cand}: {(r.stderr or '').strip()}")
        raise BackendOpError(f"Could not find a free snapshot name for '{snap}'")

    def _next_snap_name(self, ds_path: str, tier: str, epoch: int, generation: int, ts_override: Optional[str] = None) -> str:
        t = validate_zfs_component(tier.lower(), "tier")
        ts = ts_override or _now_utc().strftime("%Y%m%dT%H%M%SZ")
        return make_snapshot_name(ds_path, f"{SNAP_PREFIX}{t}-e{epoch}-g{generation}-{ts}")

    def flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        tier: str = "hot",
        replicate: bool = True,
        sqlite_dbs: Optional[Sequence[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        t0 = time.perf_counter()
        owner_rec, _ = self.epoch_authority.get_owner(dataset)
        if owner_rec is None or int(owner_rec.get("epoch", 0)) != int(epoch) or owner_rec.get("owner") != host_id:
            raise BackendEpochConflictError(
                f"Writer fenced on flush for '{dataset}': local (host={host_id}, epoch={epoch}), "
                f"authoritative={owner_rec}"
            )
        ds_path = self.dataset_path(dataset)
        if not self.dataset_exists(ds_path):
            raise BackendOpError(f"ZFS dataset '{ds_path}' does not exist")
        mounted = self.get_prop(ds_path, "mounted") == "yes"
        mnt = self.get_prop(ds_path, "mountpoint")
        if sqlite_dbs and not mounted:
            raise BackendOpError(f"Cannot write SQLite pre-snapshot backups: '{ds_path}' is not mounted")
        sqlite_res = self._run_sqlite_pre_snapshot(mnt, sqlite_dbs) if (mounted and mnt and os.path.isdir(mnt)) else []
        try:
            os.sync()
        except Exception:
            pass
        next_gen = int(owner_rec.get("generation", 0)) + 1
        snap = self._next_snap_name(ds_path, tier, epoch, next_gen)
        snap = self._create_snapshot_unique(snap, [
            "-o", f"org.keelstate:epoch={epoch}",
            "-o", f"org.keelstate:owner={host_id}",
            "-o", f"org.keelstate:tier={tier}",
        ])
        snap_guid = self.get_prop(snap, "guid")
        updated = self.epoch_authority.record_flush(dataset, host_id, epoch, head_guid=snap_guid)
        self.runner.run([
            "zfs", "set",
            f"org.keelstate:generation={updated['generation']}",
            f"org.keelstate:last_flush_at={updated['flushed_at']}",
            ds_path,
        ])
        dt_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            "ok": True,
            "backend": "zfs",
            "dataset": dataset,
            "dataset_path": ds_path,
            "epoch": epoch,
            "generation": updated["generation"],
            "flush_id": updated["flush_id"],
            "snapshot": snap,
            "snapshot_guid": snap_guid,
            "sqlite_backups": sqlite_res,
            "duration_ms": dt_ms,
        }

    def unmount(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        flush_first: bool = True,
        unload_key: bool = True,
    ) -> Dict[str, Any]:
        owner_rec, _ = self.epoch_authority.get_owner(dataset)
        if owner_rec is not None and (int(owner_rec.get("epoch", 0)) != int(epoch) or owner_rec.get("owner") != host_id):
            raise BackendEpochConflictError(
                f"Writer fenced on unmount for '{dataset}': local (host={host_id}, epoch={epoch}), "
                f"authoritative (host={owner_rec.get('owner')}, epoch={owner_rec.get('epoch')})"
            )
        ds_path = self.dataset_path(dataset)
        if not self.dataset_exists(ds_path):
            return {"ok": True, "backend": "zfs", "dataset": dataset, "already_absent": True}
        # WRITE BARRIER FIRST: unmount + readonly=on BEFORE final quiet snapshot!
        if self.get_prop(ds_path, "mounted") == "yes":
            self.runner.run(["zfs", "unmount", ds_path])
        self.runner.run(["zfs", "set", "readonly=on", "org.keelstate:role=standby", ds_path])

        final_snap = None
        if flush_first:
            owner_rec, _ = self.epoch_authority.get_owner(dataset)
            if owner_rec and int(owner_rec.get("epoch", 0)) == int(epoch) and owner_rec.get("owner") == host_id:
                next_gen = int(owner_rec.get("generation", 0)) + 1
                final_snap = self._next_snap_name(ds_path, "hot", epoch, next_gen)
                final_snap = self._create_snapshot_unique(final_snap, [
                    "-o", f"org.keelstate:epoch={epoch}",
                    "-o", f"org.keelstate:owner={host_id}",
                    "-o", "org.keelstate:tier=hot",
                ])
                snap_guid = self.get_prop(final_snap, "guid")
                self.epoch_authority.record_flush(dataset, host_id, epoch, head_guid=snap_guid)

        key_unloaded = False
        if unload_key:
            props = self.get_props(ds_path, ["encryption", "encryptionroot", "keystatus"])
            if props.get("encryption", "off") != "off" and props.get("keystatus") == "available":
                encroot = props.get("encryptionroot") or ds_path
                if not self._any_mounted_for_encroot(encroot):
                    # Best effort: a failed unload must not undo the completed unmount.
                    ur = self.runner.run(["zfs", "unload-key", encroot], check=False)
                    key_unloaded = ur.returncode == 0

        return {
            "ok": True,
            "backend": "zfs",
            "dataset": dataset,
            "dataset_path": ds_path,
            "mounted": False,
            "readonly": True,
            "final_snapshot": final_snap,
            "key_unloaded": key_unloaded,
        }

    def status(self, dataset: str) -> Dict[str, Any]:
        ds_path = self.dataset_path(dataset)
        owner_rec, _ = self.epoch_authority.get_owner(dataset)
        exists = self.dataset_exists(ds_path)
        if not exists:
            return {
                "ok": True,
                "backend": "zfs",
                "dataset": dataset,
                "dataset_path": ds_path,
                "exists": False,
                "owner_record": owner_rec,
            }
        props = self.get_props(ds_path, [
            "mounted", "mountpoint", "readonly", "canmount", "encryption",
            "encryptionroot", "keystatus", "used", "referenced", "guid",
            "org.keelstate:epoch", "org.keelstate:owner", "org.keelstate:role",
            "org.keelstate:generation", "org.keelstate:last_flush_at",
        ])
        snaps_r = self.runner.run(["zfs", "list", "-H", "-t", "snapshot", "-o", "name", "-d", "1", ds_path], check=False)
        snap_count = len([l for l in snaps_r.stdout.splitlines() if l.strip()]) if snaps_r.returncode == 0 else 0
        return {
            "ok": True,
            "backend": "zfs",
            "dataset": dataset,
            "dataset_path": ds_path,
            "exists": True,
            "mounted": props.get("mounted") == "yes",
            "mountpoint": props.get("mountpoint"),
            "readonly": props.get("readonly") == "on",
            "canmount": props.get("canmount"),
            "encryption": props.get("encryption"),
            "encryptionroot": props.get("encryptionroot"),
            "keystatus": props.get("keystatus"),
            "used_bytes": int(props.get("used", "0") or 0),
            "referenced_bytes": int(props.get("referenced", "0") or 0),
            "guid": props.get("guid"),
            "snapshot_count": snap_count,
            "owner_record": owner_rec,
            "zfs_properties": {k: v for k, v in props.items() if k.startswith("org.keelstate:")},
        }


# ---------------------------------------------------------------------------
# Native OpenZFS PITR Backend (Phase 1)
# ---------------------------------------------------------------------------

def _safe_restore_tree(src_root: Path, dst_root: Path) -> int:
    """Safely copy snapshot tree into dst_root without following symlinks or allowing symlink escape."""
    if dst_root.is_symlink():
        raise BackendOpError(f"Refusing to restore into symlink destination: {dst_root}")
    dst_root.mkdir(parents=True, exist_ok=True)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    copied = 0

    def _copy_dir(cur_src: Path, cur_dst: Path) -> None:
        nonlocal copied
        with os.scandir(cur_src) as _entries:
            entries = list(_entries)
        for entry in entries:
            if cur_src == src_root and entry.name == ".zfs":
                continue
            if entry.name in (".", "..") or "/" in entry.name or "\x00" in entry.name:
                raise BackendOpError(f"Unsafe entry name in snapshot: {entry.name!r}")
            src_item = Path(entry.path)
            dst_item = cur_dst / entry.name
            if dst_item.is_symlink():
                raise BackendOpError(f"Refusing to overwrite symlink at restore destination: {dst_item}")
            st = os.lstat(src_item)
            if stat.S_ISLNK(st.st_mode):
                target = os.readlink(src_item)
                if "\x00" in target:
                    raise BackendOpError(f"Unsafe symlink target in snapshot: {src_item.name!r}")
                if os.path.lexists(str(dst_item)):
                    raise BackendOpError(f"Refusing to overwrite existing path with symlink: {dst_item}")
                os.symlink(target, dst_item)
                copied += 1
            elif stat.S_ISDIR(st.st_mode):
                created_dir = False
                if dst_item.exists():
                    if not dst_item.is_dir() or dst_item.is_symlink():
                        raise BackendOpError(f"Refusing to overwrite non-directory with directory: {dst_item}")
                else:
                    dst_item.mkdir(mode=0o700)
                    created_dir = True
                _copy_dir(src_item, dst_item)
                if created_dir:
                    try:
                        os.chmod(str(dst_item), stat.S_IMODE(st.st_mode) or 0o755)
                        os.utime(str(dst_item), ns=(st.st_atime_ns, st.st_mtime_ns))
                    except (OSError, NotImplementedError):
                        pass
                copied += 1
            elif stat.S_ISREG(st.st_mode):
                if dst_item.is_dir() and not dst_item.is_symlink():
                    raise BackendOpError(f"Refusing to overwrite directory with file: {dst_item}")
                try:
                    existing = os.lstat(dst_item)
                except FileNotFoundError:
                    existing = None
                if existing is not None and not stat.S_ISREG(existing.st_mode):
                    raise BackendOpError(f"Refusing to overwrite non-regular restore destination: {dst_item}")
                src_fd = os.open(str(src_item), os.O_RDONLY | nofollow)
                tmp_path = None
                try:
                    # Replace only after a complete copy so an interrupted restore keeps the old file.
                    dst_fd, tmp_path = tempfile.mkstemp(prefix=".ks-restore-", dir=str(cur_dst))
                    try:
                        while True:
                            chunk = os.read(src_fd, 262144)
                            if not chunk:
                                break
                            view = memoryview(chunk)
                            while view:
                                written = os.write(dst_fd, view)
                                if written <= 0:
                                    raise BackendIOError(f"Short/zero write restoring {dst_item}")
                                view = view[written:]
                        if existing is not None:
                            current = os.fstat(dst_fd)
                            if (existing.st_uid, existing.st_gid) != (current.st_uid, current.st_gid):
                                os.fchown(dst_fd, existing.st_uid, existing.st_gid)
                        try:
                            os.fchmod(dst_fd, stat.S_IMODE(st.st_mode) or 0o644)
                        except OSError:
                            pass
                        if existing is not None and hasattr(os, "listxattr"):
                            try:
                                old_xattrs = {n: os.getxattr(dst_item, n, follow_symlinks=False)
                                              for n in os.listxattr(dst_item, follow_symlinks=False)}
                            except OSError as e:
                                if e.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP):
                                    raise
                                old_xattrs = None
                            if old_xattrs is not None:
                                for n in os.listxattr(dst_fd):
                                    if n not in old_xattrs:
                                        os.removexattr(dst_fd, n)
                                for n, value in old_xattrs.items():
                                    os.setxattr(dst_fd, n, value)
                    finally:
                        os.close(dst_fd)
                    try:
                        os.utime(tmp_path, ns=(st.st_atime_ns, st.st_mtime_ns), follow_symlinks=False)
                    except (OSError, NotImplementedError):
                        pass
                    os.replace(tmp_path, dst_item)
                    tmp_path = None
                finally:
                    os.close(src_fd)
                    if tmp_path is not None:
                        try:
                            os.unlink(tmp_path)
                        except OSError:
                            pass
                copied += 1
            else:
                raise BackendOpError(f"Refusing to restore special file: {src_item}")

    _copy_dir(src_root, dst_root)
    return copied


class ZfsPitrBackend:
    def __init__(
        self,
        *,
        runner: ZfsRunner,
        storage: ZfsStorageBackend,
        epoch_authority: LocalZfsEpochAuthority,
        dataset: str,
        host_id: str,
        master_key: Optional[bytes] = None,
    ) -> None:
        self.runner = runner
        self.storage = storage
        self.epoch_authority = epoch_authority
        self.dataset = validate_zfs_component(dataset, "dataset")
        self.host_id = host_id
        self.master_key = master_key

    def _verify_epoch(self, expected_epoch: Optional[int]) -> Tuple[int, int]:
        rec, _ = self.epoch_authority.get_owner(self.dataset)
        if expected_epoch is not None:
            if rec is None or int(rec.get("epoch", 0)) != int(expected_epoch) or rec.get("owner") != self.host_id:
                raise BackendEpochConflictError(
                    f"PITR epoch/owner fenced for '{self.dataset}': expected (host={self.host_id}, epoch={expected_epoch}), "
                    f"actual (host={rec.get('owner') if rec else None}, epoch={rec.get('epoch') if rec else None})"
                )
        epoch = int(rec.get("epoch", 0)) if rec else (int(expected_epoch) if expected_epoch is not None else 0)
        gen = int(rec.get("generation", 0)) if rec else 0
        return epoch, gen

    def _list_raw_snapshots(self, physical_order: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        ds_path = self.storage.dataset_path(self.dataset)
        if not self.storage.dataset_exists(ds_path):
            return []
        cols = ("name,creation,used,referenced,guid,clones,org.keelstate:epoch,org.keelstate:owner,org.keelstate:tier,"
                "org.keelstate:src_timestamp")
        r = self.runner.run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", cols, ds_path], check=False)
        if r.returncode != 0:
            err_l = r.stderr.lower()
            if "does not exist" in err_l or "no such" in err_l:
                return []
            raise BackendOpError(f"Failed to list snapshots for '{ds_path}': {r.stderr.strip()}")
        snaps: List[Dict[str, Any]] = []
        for line in r.stdout.splitlines():
            if not line.strip():
                continue
            parts = line.split("\t")
            if len(parts) < 6:
                continue
            full_name = parts[0]
            short = full_name.split("@", 1)[1] if "@" in full_name else full_name
            m = SNAP_NAME_RE.match(short)
            tier = parts[8] if len(parts) > 8 and parts[8] != "-" else (m.group("tier") if m else "manual")
            ep_str = parts[6] if len(parts) > 6 and parts[6] != "-" else (m.group("epoch") if m else "0")
            creation_epoch = int(parts[1]) if parts[1].isdigit() else 0
            # Migrated snapshots keep their original PITR time in org.keelstate:src_timestamp;
            # creation is the time the migration wrote them. Listing, since-filters and prune use the original time.
            src_ts = parts[9] if len(parts) > 9 and parts[9] not in ("-", "") else None
            if src_ts:
                try:
                    creation_epoch = int(_parse_rfc3339(src_ts).timestamp())
                except (ValueError, TypeError):
                    pass
            created_iso = datetime.datetime.fromtimestamp(creation_epoch, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            clones = [c for c in parts[5].split(",") if c and c != "-"]
            snaps.append({
                "name": full_name,
                "short_name": short,
                "guid": parts[4],
                "tier": tier,
                "epoch": int(ep_str) if str(ep_str).isdigit() else 0,
                "owner": parts[7] if len(parts) > 7 and parts[7] != "-" else None,
                "created_epoch": creation_epoch,
                "created_at": created_iso,
                "used_bytes": int(parts[2]) if parts[2].isdigit() else 0,
                "referenced_bytes": int(parts[3]) if parts[3].isdigit() else 0,
                "clones": clones,
            })
        if physical_order is not None:
            # Default zfs list order follows snapshot creation on disk.
            physical_order.extend(s["name"] for s in snaps)
        snaps.sort(key=lambda s: (s["created_epoch"], s["short_name"]), reverse=True)
        return snaps

    def _get_holds(self, snap_full: str, fail_closed: bool = False):
        r = self.runner.run(["zfs", "holds", "-H", snap_full], check=False)
        if r.returncode != 0:
            return None if fail_closed else []
        tags: List[str] = []
        for line in r.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) >= 2 and parts[1].strip():
                tags.append(parts[1].strip())
        return tags

    def _resolve_selector(self, selector: str) -> Dict[str, Any]:
        snaps = self._list_raw_snapshots()
        if not snaps:
            raise BackendConfigError(f"No snapshots found for dataset '{self.dataset}'")
        sel = (selector or "latest").strip()
        if sel in ("latest", "head"):
            return snaps[0]
        if sel.startswith("@"):
            sel = sel[1:]
        for s in snaps:
            if s["name"] == sel or s["short_name"] == sel or s["guid"] == sel:
                return s
        matches = [s for s in snaps if s["short_name"].startswith(sel) or s["guid"].startswith(sel)]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise BackendConfigError(f"Ambiguous snapshot selector '{selector}' ({len(matches)} matches)")

        # Time selector parity with S3 PITR: relative ("-30m", "-6h", "-3d") or ISO-8601/RFC3339.
        # PITR floor semantics: latest snapshot with creation time <= target_dt.
        target_dt: Optional[datetime.datetime] = None
        m_rel = re.fullmatch(r"-(\d+(?:\.\d+)?)([smhdw])", sel.lower())
        if m_rel:
            mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[m_rel.group(2)]
            delta = float(m_rel.group(1)) * mult
            target_dt = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=delta)
        else:
            try:
                target_dt = _parse_rfc3339(sel)
            except Exception:
                target_dt = None
        if target_dt is not None:
            target_ts = target_dt.timestamp()
            # snaps is sorted newest-first by (created_epoch, short_name)
            for s in snaps:
                if float(s["created_epoch"]) <= target_ts:
                    return s
            ts_fmt = target_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
            raise BackendConfigError(f"No snapshot at or before {ts_fmt} for dataset '{self.dataset}'")

        raise BackendConfigError(f"Snapshot selector '{selector}' not found for dataset '{self.dataset}'")

    def snapshot(
        self,
        source_dir: str = "",
        tier: str = "hot",
        full: bool = False,
        force: bool = False,
        expected_epoch: Optional[int] = None,
        timestamp_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        epoch, gen = self._verify_epoch(expected_epoch)
        ds_path = self.storage.dataset_path(self.dataset)
        if not self.storage.dataset_exists(ds_path):
            raise BackendOpError(f"ZFS dataset '{ds_path}' does not exist")
        ts_str = None
        if timestamp_override:
            ts_str = _parse_rfc3339(timestamp_override).strftime("%Y%m%dT%H%M%SZ")
        snap = self.storage._next_snap_name(ds_path, tier, epoch, gen + 1, ts_override=ts_str)
        snap = self.storage._create_snapshot_unique(snap, [
            "-o", f"org.keelstate:epoch={epoch}",
            "-o", f"org.keelstate:owner={self.host_id}",
            "-o", f"org.keelstate:tier={tier}",
        ])
        guid = self.storage.get_prop(snap, "guid")
        return {
            "backend": "zfs",
            "snapshot": snap,
            "short_name": snap.split("@", 1)[1],
            "guid": guid,
            "tier": tier,
            "epoch": epoch,
            "created_at": _now_iso(),
        }

    def list_history(
        self,
        tier: Optional[str] = None,
        since: Optional[str] = None,
        limit: int = 50,
        verify: bool = False,
    ) -> Dict[str, Any]:
        snaps = self._list_raw_snapshots()
        if tier:
            snaps = [s for s in snaps if s["tier"] == tier]
        if since:
            since_dt = _parse_rfc3339(since)
            snaps = [s for s in snaps if s["created_epoch"] >= int(since_dt.timestamp())]
        if limit and limit > 0:
            snaps = snaps[:limit]
        return {"backend": "zfs", "count": len(snaps), "snapshots": snaps}

    def show_snapshot(
        self,
        selector: str,
        include_files: bool = False,
        diff_prev: bool = False,
        verify_chunks: bool = False,
    ) -> Dict[str, Any]:
        snap = self._resolve_selector(selector)
        holds = self._get_holds(snap["name"])
        out: Dict[str, Any] = {"backend": "zfs", "snapshot": {**snap, "holds": holds}}
        if include_files:
            ds_path = self.storage.dataset_path(self.dataset)
            mnt = self.storage.get_prop(ds_path, "mountpoint")
            snap_dir = Path(mnt) / ".zfs" / "snapshot" / snap["short_name"]
            if snap_dir.is_dir():
                out["files"] = sorted(
                    str(p.relative_to(snap_dir)) for p in snap_dir.rglob("*") if p.is_file()
                )
            else:
                out["files"] = []
        if diff_prev:
            snaps = self._list_raw_snapshots()
            idx = next((i for i, s in enumerate(snaps) if s["name"] == snap["name"]), -1)
            if idx >= 0 and idx + 1 < len(snaps):
                prev_snap = snaps[idx + 1]["name"]
                dr = self.runner.run(["zfs", "diff", "-H", prev_snap, snap["name"]], check=False)
                out["diff_prev"] = dr.stdout.splitlines() if dr.returncode == 0 else []
            else:
                out["diff_prev"] = []
        return out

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
        if promote:
            # Round 10: hold the pool gate for the whole in-place restore and re-check enrollment inside it.
            from backends.zfs_gate import pool_gate
            with pool_gate(self.storage.pool, self.storage.runner):
                if self.storage.pool_witness_marked() and not (self.storage.witness_configured or self.storage.witness_authority is not None):
                    raise BackendConfigError("Pool is in witness mode; in-place restore promote is disabled")
                return self._restore_impl(selector, to_dir=to_dir, promote=promote, target_dir=target_dir,
                                          verify_only=verify_only, dry_run=dry_run, expected_epoch=expected_epoch)
        return self._restore_impl(selector, to_dir=to_dir, promote=promote, target_dir=target_dir,
                                  verify_only=verify_only, dry_run=dry_run, expected_epoch=expected_epoch)

    def _restore_impl(
        self,
        selector: str,
        to_dir: Optional[str] = None,
        promote: bool = False,
        target_dir: Optional[str] = None,
        verify_only: bool = False,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
    ) -> Dict[str, Any]:
        if promote and (self.storage.witness_configured or self.storage.witness_authority is not None
                        or self.storage.pool_witness_marked()):
            raise BackendConfigError("In-place restore promote is disabled when a witness is configured; restore to a new path")
        epoch, gen = self._verify_epoch(expected_epoch)
        snap = self._resolve_selector(selector)
        ds_path = self.storage.dataset_path(self.dataset)
        if dry_run:
            return {
                "backend": "zfs",
                "mode": "dry_run",
                "selector": selector,
                "resolved_snapshot": snap["name"],
                "guid": snap["guid"],
                "verified": True,
            }
        if verify_only:
            self.storage._ensure_key_loaded(self.dataset, ds_path, self.master_key)
            mnt = self.storage.get_prop(ds_path, "mountpoint")
            snap_dir = Path(mnt) / ".zfs" / "snapshot" / snap["short_name"]
            files_checked = 0
            sqlite_checked = 0
            if not snap_dir.is_dir():
                raise BackendOpError(
                    f"Cannot verify snapshot '{snap['name']}': snapshot directory '{snap_dir}' is not accessible"
                )
            for walk_root, _dirs, fnames in os.walk(snap_dir, followlinks=False):
                for fn in sorted(fnames):
                    p = Path(walk_root) / fn
                    if p.is_file() and not p.is_symlink():
                        with open(p, "rb") as rf:
                            rf.read(4096)
                        files_checked += 1
                        if p.suffix == ".db":
                            quoted_p = urllib.parse.quote(str(p), safe="/:")
                            c = sqlite3.connect(f"file:{quoted_p}?mode=ro&immutable=1", uri=True)
                            try:
                                res = c.execute("PRAGMA integrity_check;").fetchone()
                                if not res or res[0] != "ok":
                                    raise BackendOpError(f"Snapshot SQLite integrity check failed for {p}: {res}")
                                sqlite_checked += 1
                            except sqlite3.Error as e:
                                raise BackendOpError(f"Snapshot SQLite error for {p}: {e}") from e
                            finally:
                                c.close()
            return {
                "backend": "zfs",
                "mode": "verify_only",
                "selector": selector,
                "resolved_snapshot": snap["name"],
                "guid": snap["guid"],
                "files_checked": files_checked,
                "sqlite_checked": sqlite_checked,
                "verified": True,
            }

        if not promote:
            raw_dest = to_dir or target_dir
            if not raw_dest or not str(raw_dest).strip():
                raise BackendConfigError("restore requires to_dir when promote=False")
            dest = Path(raw_dest)
            if dest.is_symlink():
                raise BackendOpError(f"Refusing to restore into symlink destination: {dest}")
            dest.mkdir(parents=True, exist_ok=True)
            clone_name = f"{ds_path}-restore-{uuid.uuid4().hex[:8]}"
            tmp_mnt = tempfile.mkdtemp(prefix="ks-zfs-restore-")
            clone_created = False
            clone_attempted = False
            restore_error = None
            try:
                clone_attempted = True
                self.runner.run([
                    "zfs", "clone",
                    "-o", "readonly=on",
                    "-o", "canmount=noauto",
                    "-o", f"mountpoint={tmp_mnt}",
                    snap["name"],
                    clone_name,
                ])
                clone_created = True
                self.storage._ensure_key_loaded(self.dataset, clone_name, self.master_key)
                self.runner.run(["zfs", "mount", clone_name])
                copied = _safe_restore_tree(Path(tmp_mnt), dest)
                return {
                    "backend": "zfs",
                    "mode": "clone_copy",
                    "selector": selector,
                    "resolved_snapshot": snap["name"],
                    "guid": snap["guid"],
                    "target_path": str(dest),
                    "entries_restored": copied,
                    "verified": True,
                }
            except BaseException as e:
                restore_error = e
                raise
            finally:
                cleanup_error = None
                pending = restore_error
                try:
                    if not clone_created and clone_attempted:
                        # A timeout can occur after ZFS created the uniquely named clone.
                        probe = self.runner.run(["zfs", "list", "-H", "-o", "name", clone_name], check=False)
                        if probe.returncode == 0:
                            origin = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "origin", clone_name], check=False)
                            clone_created = origin.returncode == 0 and origin.stdout.strip() == snap["name"]
                            if not clone_created:
                                cleanup_error = f"Cannot verify ownership of temporary clone '{clone_name}'"
                        elif not ("does not exist" in probe.stderr.lower() or "no such" in probe.stderr.lower()):
                            cleanup_error = f"Cannot determine whether temporary clone '{clone_name}' exists"
                    if clone_created:
                        self.runner.run(["zfs", "unmount", clone_name], check=False)
                        dr = self.runner.run(["zfs", "destroy", clone_name], check=False)
                        if dr.returncode != 0:
                            probe = self.runner.run(["zfs", "list", "-H", "-o", "name", clone_name], check=False)
                            if probe.returncode == 0 or not (
                                "does not exist" in probe.stderr.lower() or "no such" in probe.stderr.lower()
                            ):
                                cleanup_error = f"Failed to remove temporary restore clone '{clone_name}': {dr.stderr.strip()}"
                except Exception as e:
                    cleanup_error = f"Failed to clean up temporary restore clone '{clone_name}': {e}"
                if cleanup_error is None:
                    shutil.rmtree(tmp_mnt, ignore_errors=True)
                else:
                    # Never recursively delete a mount point while its snapshot clone may still be mounted.
                    msg = f"{cleanup_error}; temporary mount point kept at {tmp_mnt}"
                    if pending is not None:
                        pending.add_note(msg)
                    else:
                        raise BackendOpError(msg)

        # Forward-commit in-place restore: preserves pre-restore history & rolls back on swap failure!
        mnt = self.storage.get_prop(ds_path, "mountpoint")
        ts = _now_utc().strftime("%Y%m%dT%H%M%SZ")
        original_mounted = self.storage.get_prop(ds_path, "mounted")
        original_readonly = self.storage.get_prop(ds_path, "readonly")
        if original_readonly not in ("on", "off"):
            raise BackendOpError(f"Cannot read readonly state of '{ds_path}'; refusing in-place restore")
        original_guid = self.storage.get_prop(ds_path, "guid")
        if not original_guid or original_guid == "-":
            raise BackendOpError(f"Cannot read GUID of '{ds_path}'; refusing in-place restore")
        pre_snap = make_snapshot_name(ds_path, f"ks-pre-restore-e{epoch}-{ts}")
        # A retry within the same second must preserve the previous pre-restore snapshot.
        self.storage._create_snapshot_unique(pre_snap, ["-o", f"org.keelstate:epoch={epoch}"])
        old_ds = f"{ds_path}-prerestore-{uuid.uuid4().hex[:8]}"
        renamed = False
        initial_error = None
        try:
            if original_mounted == "yes":
                self.runner.run(["zfs", "unmount", ds_path])
            self.runner.run(["zfs", "rename", ds_path, old_ds])
            renamed = True
        except (Exception, KeyboardInterrupt) as e:
            initial_error = e
        if initial_error is not None:
            # Commands may complete even when the caller times out or is interrupted.
            try:
                old = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", old_ds], check=False)
                current = self.runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", ds_path], check=False)
                if old.returncode == 0 and old.stdout.strip() == original_guid and current.returncode != 0 and (
                        "does not exist" in current.stderr.lower()):
                    renamed = True
                elif current.returncode == 0 and current.stdout.strip() == original_guid:
                    if original_mounted == "yes":
                        mounted = self.runner.run(
                            ["zfs", "get", "-Hp", "-o", "value", "mounted", ds_path], check=False)
                        if mounted.returncode == 0 and mounted.stdout.strip() == "no":
                            remount = self.runner.run(["zfs", "mount", ds_path], check=False)
                            if remount.returncode != 0:
                                initial_error.add_note(
                                    f"Could not remount original dataset '{ds_path}': {remount.stderr.strip()}")
                else:
                    initial_error.add_note(
                        f"Cannot determine state of '{ds_path}' and '{old_ds}'; neither dataset was changed")
            except Exception as probe_error:
                initial_error.add_note(f"Could not restore original dataset state: {probe_error}")
            if not renamed:
                raise initial_error
        created_replacement = False
        clone_attempted = False
        old_snap_ref = f"{old_ds}@{snap['short_name']}"
        try:
            if initial_error is not None:
                raise initial_error
            self.runner.run(["zfs", "set", "canmount=noauto", "readonly=on", "mountpoint=none", old_ds])
            clone_attempted = True
            self.runner.run([
                "zfs", "clone",
                "-o", "readonly=off",
                "-o", "canmount=noauto",
                "-o", f"mountpoint={mnt}",
                old_snap_ref,
                ds_path,
            ])
            created_replacement = True
            self.runner.run(["zfs", "promote", ds_path])
            self.storage._ensure_key_loaded(self.dataset, ds_path, self.master_key)
            self.runner.run(["zfs", "mount", ds_path])
        except (Exception, KeyboardInterrupt):
            if not created_replacement and clone_attempted:
                # A timeout can occur after the replacement clone was created.
                try:
                    current = self.runner.run(
                        ["zfs", "get", "-Hp", "-o", "value", "origin", ds_path], check=False)
                    if current.returncode == 0 and current.stdout.strip() == old_snap_ref:
                        created_replacement = True
                    elif current.returncode == 0 or "does not exist" not in current.stderr.lower():
                        sys.exc_info()[1].add_note(
                            f"Cannot verify ownership of replacement dataset '{ds_path}'; leaving it unchanged")
                except Exception as probe_error:
                    sys.exc_info()[1].add_note(
                        f"Could not check replacement dataset '{ds_path}': {probe_error}")
            if created_replacement:
                self.runner.run(["zfs", "unmount", ds_path], check=False)
                self.runner.run(["zfs", "promote", old_ds], check=False)
                self.runner.run(["zfs", "destroy", ds_path], check=False)
            rb = self.runner.run(["zfs", "rename", old_ds, ds_path], check=False)
            if rb.returncode != 0:
                # The canonical name may still refer to the incomplete replacement.
                sys.exc_info()[1].add_note(
                    f"Restore rollback could not rename '{old_ds}' back to '{ds_path}': {rb.stderr.strip()}")
                raise
            self.runner.run(["zfs", "set", f"mountpoint={mnt}", f"readonly={original_readonly}", ds_path], check=False)
            if original_mounted == "yes":
                self.runner.run(["zfs", "mount", ds_path], check=False)
            raise
        fwd_snap = self.storage._next_snap_name(ds_path, "restore", epoch, gen + 1)
        fwd_snap = self.storage._create_snapshot_unique(fwd_snap, [
            "-o", f"org.keelstate:epoch={epoch}",
            "-o", f"org.keelstate:owner={self.host_id}",
            "-o", f"org.keelstate:restored_from={snap['guid']}",
        ])
        return {
            "backend": "zfs",
            "mode": "forward_promote",
            "selector": selector,
            "resolved_snapshot": snap["name"],
            "pre_restore_dataset": old_ds,
            "forward_snapshot": fwd_snap,
            "mountpoint": mnt,
            "verified": True,
        }

    def prune(
        self,
        keep_hot: str = "24h",
        keep_daily: int = 7,
        keep_weekly: int = 4,
        grace_secs: int = 3600,
        pin_selector: Optional[str] = None,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
        now_override: Optional[str] = None,
        unsafe_grace: bool = False,
    ) -> Dict[str, Any]:
        self._verify_epoch(expected_epoch)
        if not unsafe_grace and int(grace_secs) < 60:
            raise BackendConfigError("grace_secs < 60 requires unsafe_grace=True")
        for label, value in (("keep_daily", keep_daily), ("keep_weekly", keep_weekly)):
            if int(value) < 0:
                raise BackendConfigError(f"{label} must be >= 0, got {value!r}")
        if isinstance(keep_hot, (int, float)) and (not math.isfinite(keep_hot) or keep_hot < 0):
            raise BackendConfigError(f"keep_hot must be finite and >= 0, got {keep_hot!r}")
        _parse_duration_secs(keep_hot)
        pinned_name: Optional[str] = None
        if pin_selector:
            pin_snap = self._resolve_selector(pin_selector)
            pinned_name = pin_snap["name"]
            if not dry_run:
                self.runner.run(["zfs", "hold", "ks:pin", pinned_name], check=True)

        now_dt = _parse_rfc3339(now_override) if now_override else _now_utc()
        now_ts = int(now_dt.timestamp())
        hot_window = _parse_duration_secs(keep_hot)

        # Restrict prune candidates strictly to managed ks-pitr-* snapshots (never manual or ks-pre-restore-*)
        physical_order: List[str] = []
        snaps = [s for s in self._list_raw_snapshots(physical_order) if s["short_name"].startswith(SNAP_PREFIX)]
        keep_set = set()
        if pinned_name:
            keep_set.add(pinned_name)
        # Always keep the newest managed snapshot, both by logical PITR time and on disk.
        if snaps:
            keep_set.add(snaps[0]["name"])
            physical_latest = next(n for n in reversed(physical_order)
                                   if n.split("@", 1)[-1].startswith(SNAP_PREFIX))
            keep_set.add(physical_latest)
        daily_buckets = set()
        weekly_buckets = set()
        for s in snaps:
            age = max(0, now_ts - s["created_epoch"])
            if age <= hot_window or age <= int(grace_secs):
                keep_set.add(s["name"])
                continue
            dt = datetime.datetime.fromtimestamp(s["created_epoch"], tz=datetime.timezone.utc)
            day_key = dt.strftime("%Y-%m-%d")
            week_key = f"{dt.isocalendar().year}-W{dt.isocalendar().week:02d}"
            if len(daily_buckets) < int(keep_daily) and day_key not in daily_buckets:
                daily_buckets.add(day_key)
                keep_set.add(s["name"])
            elif len(weekly_buckets) < int(keep_weekly) and week_key not in weekly_buckets:
                weekly_buckets.add(week_key)
                keep_set.add(s["name"])

        to_destroy: List[str] = []
        held_skipped: List[str] = []
        for s in snaps:
            if s["name"] in keep_set:
                continue
            holds = self._get_holds(s["name"], fail_closed=True)
            if holds is None or holds or s["clones"]:
                held_skipped.append(s["name"])
                continue
            to_destroy.append(s["name"])

        reclaimed_est = 0
        destroyed: List[str] = []
        if to_destroy:
            ds_path = self.storage.dataset_path(self.dataset)
            short_list = ",".join(n.split("@", 1)[1] for n in to_destroy)
            spec = f"{ds_path}@{short_list}"
            if dry_run:
                dr = self.runner.run(["zfs", "destroy", "-nv", spec], check=False)
                m = re.search(r"reclaim\s+(\d+)", dr.stdout)
                if m:
                    reclaimed_est = int(m.group(1))
            else:
                self.runner.run(["zfs", "destroy", spec])
                destroyed = list(to_destroy)

        return {
            "backend": "zfs",
            "dry_run": dry_run,
            "destroyed": destroyed,
            "would_destroy": to_destroy if dry_run else [],
            "kept": sorted(keep_set),
            "held_skipped": held_skipped,
            "reclaimed_bytes_estimate": reclaimed_est,
        }

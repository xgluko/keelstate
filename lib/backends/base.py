#!/usr/bin/env python3
"""
Keelstate pluggable storage backend protocols, errors, memory-hard KDF, and ZFS operand validators.
"""
from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Protocol, Tuple


# ---------------------------------------------------------------------------
# Backend exception hierarchy (exit codes match grailctl_cli.py 0..10)
# ---------------------------------------------------------------------------

class BackendError(Exception):
    exit_code: int = 6
    reason: str = "backend_error"

    def __init__(self, message: str, exit_code: Optional[int] = None, reason: Optional[str] = None) -> None:
        super().__init__(message)
        if exit_code is not None:
            self.exit_code = exit_code
        if reason is not None:
            self.reason = reason


class BackendConfigError(BackendError):
    exit_code = 2
    reason = "invalid_config"


class BackendAuthError(BackendError):
    exit_code = 3
    reason = "auth_failed"


class BackendEpochConflictError(BackendError):
    exit_code = 4
    reason = "epoch_conflict"


class BackendIOError(BackendError):
    exit_code = 5
    reason = "backend_io_error"


class BackendOpError(BackendError):
    exit_code = 6
    reason = "backend_op_error"


# ---------------------------------------------------------------------------
# Versioned KDF (memory-hard scrypt for low-entropy inputs, HKDF-SHA256 for 32B+ raw keys)
# ---------------------------------------------------------------------------

ZFS_SCRYPT_SALT_PREFIX = b"keelstate-zfs-scrypt-v1:"
ZFS_HKDF_SALT_PREFIX = b"keelstate-zfs-hkdf-v1:"
ZFS_HKDF_INFO = b"aes-256-gcm-raw-key"
ZFS_VERIFIER_PREFIX = b"keelstate-zfs-key-verifier-v1:"

# RFC 7914 scrypt parameters: N=32768 (32 MiB RAM), r=8, p=1 (~50-90 ms on x86_64)
SCRYPT_N = 1 << 15
SCRYPT_R = 8
SCRYPT_P = 1
SCRYPT_MAXMEM = 64 * 1024 * 1024


def derive_zfs_raw_key(
    key_material: bytes,
    dataset_id: str,
    *,
    kdf: str = "scrypt-v1",
) -> bytes:
    """Derive a 32-byte raw AES-256-GCM key for OpenZFS.

    - kdf="scrypt-v1" (default): memory-hard RFC 7914 scrypt (N=32768, r=8, p=1),
      memory-hard derivation suitable for low-entropy inputs.
    - kdf="hkdf-v1": RFC 5869 HKDF-SHA256, strictly requires >= 32 bytes of
      high-entropy raw key material (rejects shorter secrets).
    """
    if not isinstance(key_material, (bytes, bytearray)) or len(key_material) < 12:
        raise BackendAuthError("ZFS key material must be bytes with length >= 12")
    validate_zfs_component(dataset_id, "dataset_id")
    if kdf == "scrypt-v1":
        salt = ZFS_SCRYPT_SALT_PREFIX + dataset_id.encode("utf-8")
        return hashlib.scrypt(
            bytes(key_material),
            salt=salt,
            n=SCRYPT_N,
            r=SCRYPT_R,
            p=SCRYPT_P,
            maxmem=SCRYPT_MAXMEM,
            dklen=32,
        )
    if kdf == "hkdf-v1":
        if len(key_material) < 32:
            raise BackendAuthError(
                "hkdf-v1 requires >= 32 bytes of high-entropy key material; use scrypt-v1 for low-entropy inputs"
            )
        salt = ZFS_HKDF_SALT_PREFIX + dataset_id.encode("utf-8")
        try:
            from cryptography.hazmat.primitives import hashes
            from cryptography.hazmat.primitives.kdf.hkdf import HKDF
        except ImportError as e:
            raise BackendConfigError("hkdf-v1 requires the 'cryptography' package") from e
        return HKDF(algorithm=hashes.SHA256(), length=32, salt=salt, info=ZFS_HKDF_INFO).derive(bytes(key_material))
    raise BackendConfigError(f"Unsupported ZFS KDF: {kdf!r} (expected 'scrypt-v1' or 'hkdf-v1')")


def compute_zfs_key_verifier(raw_key: bytes, dataset_id: str) -> str:
    """Compute a non-reversible HMAC-SHA256 verifier for key validation even when keystatus=available."""
    if not isinstance(raw_key, (bytes, bytearray)) or len(raw_key) != 32:
        raise BackendAuthError("raw_key must be exactly 32 bytes")
    validate_zfs_component(dataset_id, "dataset_id")
    return hmac.new(bytes(raw_key), ZFS_VERIFIER_PREFIX + dataset_id.encode("utf-8"), hashlib.sha256).hexdigest()


def verify_zfs_key_verifier(raw_key: bytes, dataset_id: str, expected_verifier: str) -> bool:
    actual = compute_zfs_key_verifier(raw_key, dataset_id)
    return hmac.compare_digest(actual, str(expected_verifier or ""))


# ---------------------------------------------------------------------------
# Strict component-level ZFS operand validation
# ---------------------------------------------------------------------------

_ZFS_COMP_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}$")


def validate_zfs_component(value: str, label: str = "component") -> str:
    """Validate one ZFS path/snapshot/bookmark component (rejects leading '-', '.', '..')."""
    if not isinstance(value, str) or not value:
        raise BackendConfigError(f"Invalid ZFS {label}: must be a non-empty string")
    if value in (".", "..") or value.startswith("-") or "/" in value or "@" in value or "#" in value:
        raise BackendConfigError(f"Invalid ZFS {label}: {value!r}")
    if not _ZFS_COMP_RE.match(value):
        raise BackendConfigError(f"Invalid ZFS {label} characters: {value!r}")
    return value


def validate_zfs_dataset_path(path: str) -> str:
    """Validate a full ZFS dataset path like 'pool/parent/dataset'."""
    if not isinstance(path, str) or not path or "@" in path or "#" in path:
        raise BackendConfigError(f"Invalid ZFS dataset path: {path!r}")
    parts = path.split("/")
    for p in parts:
        validate_zfs_component(p, "dataset path segment")
    return path


def make_snapshot_name(dataset_path: str, snap_component: str) -> str:
    ds = validate_zfs_dataset_path(dataset_path)
    sc = validate_zfs_component(snap_component, "snapshot")
    return f"{ds}@{sc}"


def make_bookmark_name(dataset_path: str, bm_component: str) -> str:
    ds = validate_zfs_dataset_path(dataset_path)
    bc = validate_zfs_component(bm_component, "bookmark")
    return f"{ds}#{bc}"


# ---------------------------------------------------------------------------
# Core Protocols
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class LeaseState:
    lease_id: str
    owner: str
    epoch: int
    promote_id: str
    expires_at_utc: str
    ttl_secs: float
    monotonic_deadline: float


class EpochAuthority(Protocol):
    last_replaced_rec: Optional[Dict[str, Any]]

    def verify_cas_support(self) -> Dict[str, Any]: ...

    def get_owner(
        self,
        dataset: str,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]: ...

    def promote_epoch(
        self,
        dataset: str,
        host_id: str,
        expect_epoch: Optional[int] = None,
        promote_id: Optional[str] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        initial_owner: Optional[Tuple[Optional[Dict[str, Any]], Optional[str]]] = None,
        min_new_epoch: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[str]]: ...

    def record_flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        *,
        head_guid: Optional[str] = None,
    ) -> Dict[str, Any]: ...

    def rollback_epoch(
        self,
        dataset: str,
        expected_etag: Optional[str],
        prev_rec: Optional[Dict[str, Any]],
    ) -> bool: ...

    def update_password_verifier(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        pw_salt: str,
        pw_verifier: str,
    ) -> Optional[Dict[str, Any]]: ...


class StorageBackend(Protocol):
    name: str

    def storage_identity(self, dataset: str) -> Dict[str, Any]: ...

    def preflight(self, dataset: str) -> Dict[str, Any]: ...

    def validate_key(self, dataset: str, master_key: bytes) -> bool: ...

    def promote_mount(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        master_key: Optional[bytes],
    ) -> Dict[str, Any]: ...

    def flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        tier: str = "hot",
        replicate: bool = True,
    ) -> Dict[str, Any]: ...

    def unmount(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        flush_first: bool = True,
        unload_key: bool = False,
    ) -> Dict[str, Any]: ...

    def status(self, dataset: str) -> Dict[str, Any]: ...


class PitrBackend(Protocol):
    def snapshot(
        self,
        source_dir: str,
        tier: str = "hot",
        full: bool = False,
        force: bool = False,
        expected_epoch: Optional[int] = None,
        timestamp_override: Optional[str] = None,
    ) -> Dict[str, Any]: ...

    def list_history(
        self,
        tier: Optional[str] = None,
        since: Optional[str] = None,
        limit: int = 50,
        verify: bool = False,
    ) -> Dict[str, Any]: ...

    def show_snapshot(
        self,
        selector: str,
        include_files: bool = False,
        diff_prev: bool = False,
        verify_chunks: bool = False,
    ) -> Dict[str, Any]: ...

    def restore(
        self,
        selector: str,
        to_dir: Optional[str] = None,
        promote: bool = False,
        target_dir: Optional[str] = None,
        verify_only: bool = False,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
    ) -> Dict[str, Any]: ...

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
    ) -> Dict[str, Any]: ...

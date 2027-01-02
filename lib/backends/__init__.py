#!/usr/bin/env python3
"""Backend registry and factory for Keelstate storage backends."""
from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from backends.base import (
    BackendAuthError,
    BackendConfigError,
    BackendEpochConflictError,
    BackendError,
    BackendIOError,
    BackendOpError,
    EpochAuthority,
    LeaseState,
    PitrBackend,
    StorageBackend,
    compute_zfs_key_verifier,
    derive_zfs_raw_key,
    make_bookmark_name,
    make_snapshot_name,
    validate_zfs_component,
    validate_zfs_dataset_path,
    verify_zfs_key_verifier,
)
from backends.zfs import (
    LocalZfsEpochAuthority,
    SubprocessZfsRunner,
    ZfsCmdResult,
    ZfsPitrBackend,
    ZfsRunner,
    ZfsStorageBackend,
)
from backends.zfs_repl import SshZfsRunner, ZfsReplicator
from backends.zfs_daemon import ZfsReplicationDaemon
from backends.zfs_lease import (
    CommandFenceHook,
    ExternalFenceHook,
    compute_s3_lease_cost,
    CasRecordStore,
    FileCasRecordStore,
    LeaseEpochAuthority,
    LeasePolicy,
    S3EpochCasRecordStore,
    ZfsLeaseWatchdog,
    reconcile_returning_primary,
)


def build_zfs_backends(
    cfg: Dict[str, Any],
    dataset_id: str,
    runner: Optional[ZfsRunner] = None,
) -> Tuple[ZfsStorageBackend, LocalZfsEpochAuthority, ZfsPitrBackend]:
    zfs_cfg = cfg.get("zfs") if isinstance(cfg.get("zfs"), dict) else {}
    pool = zfs_cfg.get("pool")
    if not pool:
        raise BackendConfigError("ZFS backend requires zfs.pool in config")
    parent = zfs_cfg.get("parent_dataset", "bots")
    use_sudo = bool(zfs_cfg.get("use_sudo", False))
    r = runner if runner is not None else SubprocessZfsRunner(use_sudo=use_sudo)
    epoch_auth = LocalZfsEpochAuthority(registry_dir=cfg["registry_dir"])
    storage = ZfsStorageBackend(
        runner=r,
        epoch_authority=epoch_auth,
        pool=pool,
        parent_dataset=parent,
        mount_root=cfg["mount_root"],
        zfs_cfg=zfs_cfg,
    )
    pitr = ZfsPitrBackend(
        runner=r,
        storage=storage,
        epoch_authority=epoch_auth,
        dataset=dataset_id,
        host_id=cfg["host_id"],
    )
    return storage, epoch_auth, pitr


__all__ = [
    "BackendError",
    "BackendConfigError",
    "BackendAuthError",
    "BackendEpochConflictError",
    "BackendIOError",
    "BackendOpError",
    "EpochAuthority",
    "LeaseState",
    "PitrBackend",
    "StorageBackend",
    "ZfsCmdResult",
    "ZfsRunner",
    "SubprocessZfsRunner",
    "LocalZfsEpochAuthority",
    "ZfsStorageBackend",
    "ZfsPitrBackend",
    "ZfsReplicator",
    "SshZfsRunner",
    "CasRecordStore",
    "FileCasRecordStore",
    "S3EpochCasRecordStore",
    "LeasePolicy",
    "LeaseEpochAuthority",
    "ZfsLeaseWatchdog",
    "reconcile_returning_primary",
    "CommandFenceHook",
    "ExternalFenceHook",
    "compute_s3_lease_cost",
    "ZfsReplicationDaemon",
    "build_zfs_backends",
    "compute_zfs_key_verifier",
    "derive_zfs_raw_key",
    "verify_zfs_key_verifier",
    "make_bookmark_name",
    "make_snapshot_name",
    "validate_zfs_component",
    "validate_zfs_dataset_path",
]

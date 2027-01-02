#!/usr/bin/env python3
"""Periodic ZFS incremental replication daemon loop for Keelstate."""
from __future__ import annotations

import datetime
import math
import signal
import threading
import uuid
from typing import Any, Callable, Dict, Optional

from backends.base import BackendConfigError, BackendEpochConflictError, BackendIOError, make_snapshot_name
from backends.zfs import ZfsStorageBackend
from backends.zfs_repl import ZfsReplicator


class ZfsReplicationDaemon:
    """Periodically snapshots and replicates a ZFS dataset to a standby peer."""

    def __init__(
        self,
        *,
        dataset: str,
        src_storage: ZfsStorageBackend,
        dst_ds: str,
        peer_id: str,
        replicator: ZfsReplicator,
        interval_secs: float = 30.0,
        dst_mountpoint: Optional[str] = None,
        on_cycle: Optional[Callable[[Dict[str, Any]], None]] = None,
        retention_keep: Optional[int] = None,
        retention_dry_run: bool = False,
    ) -> None:
        if not math.isfinite(interval_secs) or interval_secs <= 0:
            raise BackendConfigError(f"interval_secs must be finite > 0, got {interval_secs!r}")
        if retention_keep is not None and (
            isinstance(retention_keep, bool) or not isinstance(retention_keep, int) or retention_keep < 1
        ):
            raise BackendConfigError(f"retention_keep must be an integer >= 1, got {retention_keep!r}")
        if retention_dry_run and retention_keep is None:
            raise BackendConfigError("retention_dry_run requires retention_keep")
        self.retention_keep = retention_keep
        self.retention_dry_run = bool(retention_dry_run)
        self.dataset = dataset
        self.src_storage = src_storage
        self.dst_ds = dst_ds
        self.peer_id = peer_id
        self.replicator = replicator
        self.interval_secs = interval_secs
        self.dst_mountpoint = dst_mountpoint
        self.on_cycle = on_cycle
        self._stop = threading.Event()
        self.cycles = 0
        self.errors = 0
        self.last_result: Optional[Dict[str, Any]] = None
        self._pending_snapshot: Optional[str] = None

    def _notify(self, payload: Dict[str, Any]) -> None:
        if self.on_cycle is not None:
            try:
                self.on_cycle(payload)
            except Exception:
                pass

    def run_once(self) -> Dict[str, Any]:
        src_ds = self.src_storage.dataset_path(self.dataset)
        # Round 8 (#3): bind published heads to the lease that is current when this cycle starts,
        # so a cycle delayed across an ownership change cannot certify its replica under the new lease.
        cycle_binding = None
        if self.replicator.dst_witness is not None:
            auth0, scope0 = self.replicator.dst_witness
            rec0, _ = auth0.store.get(auth0.scope_for(scope0))
            if rec0 is not None:
                src_owner = self.src_storage.get_prop(src_ds, "org.keelstate:owner")
                # Round 10: the owner property can be stamped on a standby by reconciliation, so also require
                # that the source is writable and lives on the pool bound to the witness owner.
                src_state = (self.src_storage.get_prop(src_ds, "mounted"), self.src_storage.get_prop(src_ds, "readonly"))
                pools0 = rec0.get("host_pools") or {}
                parents0 = rec0.get("host_parents") or {}
                gr = self.src_storage.runner.run(["zpool", "list", "-Hp", "-o", "guid", self.src_storage.pool], check=False)
                src_guid = (gr.stdout or "").strip().split("\t")[-1] if gr.returncode == 0 else None
                bound_ok = (src_guid is not None and pools0.get(rec0.get("owner")) == src_guid
                            and parents0.get(rec0.get("owner")) == str(self.src_storage.parent_dataset or ""))
                if (rec0.get("released") is True or src_owner != rec0.get("owner")
                        or src_state != ("yes", "off") or not bound_ok):
                    raise BackendEpochConflictError(
                        f"Replication source '{src_ds}' owner '{src_owner}' is not the current witness owner "
                        f"'{rec0.get('owner')}' (released={rec0.get('released')}, state={src_state}, pool_bound={bound_ok}); refusing cycle")
                cycle_binding = (rec0.get("owner"), int(rec0.get("epoch", -1)), rec0.get("lease_id"))
        enc = self.src_storage.get_prop(src_ds, "encryption")
        if enc == "":
            raise BackendIOError(f"Cannot read encryption of source '{src_ds}'; refusing to replicate")
        use_raw = enc not in ("-", "off")

        # Reuse the snapshot from a failed cycle instead of accumulating one snapshot per outage retry.
        snap_short = None
        if self._pending_snapshot is not None:
            pending = make_snapshot_name(src_ds, self._pending_snapshot)
            probe = self.src_storage.runner.run(["zfs", "list", "-H", "-t", "snapshot", pending], check=False)
            if probe.returncode == 0:
                snap_short = self._pending_snapshot
            elif "does not exist" in probe.stderr.lower() or "no such" in probe.stderr.lower():
                self._pending_snapshot = None
            else:
                raise BackendIOError(f"Cannot probe pending replication snapshot '{pending}': {probe.stderr.strip()}")
        if snap_short is None:
            ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            snap_short = f"ks-repl-{ts}-{self.cycles + 1}-{uuid.uuid4().hex[:6]}"
            snap_full = make_snapshot_name(src_ds, snap_short)
            # Record before issuing the command: a timeout may happen after the snapshot was created.
            self._pending_snapshot = snap_short
            self.src_storage.runner.run(["zfs", "snapshot", snap_full])
        res = self.replicator.replicate_snapshot(
            src_ds=src_ds,
            dst_ds=self.dst_ds,
            snap_short=snap_short,
            peer_id=self.peer_id,
            raw=use_raw,
            dst_mountpoint=self.dst_mountpoint,
        )
        if res.get("guid"):
            if self.replicator.dst_witness is not None:
                auth_, scope_ = self.replicator.dst_witness
                rec_, _ = auth_.store.get(auth_.scope_for(scope_))
                if cycle_binding is not None:
                    self.replicator.heads_binding = cycle_binding
                    self.replicator.publish_heads({self.dataset: str(res["guid"])})
        self._pending_snapshot = None
        retention = None
        if self.retention_keep is not None:
            from backends.zfs_repl_retention import apply_retention

            def fence_check() -> set:
                if self.replicator.dst_witness is None:
                    return set()
                auth, scope = self.replicator.dst_witness
                rec, _ = auth.store.get(auth.scope_for(scope))
                if cycle_binding is None:
                    if rec is not None:
                        raise BackendEpochConflictError("Witness appeared during replication; refusing retention")
                    return set()
                if rec is None:
                    raise BackendEpochConflictError("Witness disappeared during replication; refusing retention")
                phase = "released" if rec.get("released") is True else str(rec.get("phase") or "active")
                binding = (rec.get("owner"), int(rec.get("epoch", -1)), rec.get("lease_id"))
                if binding != cycle_binding or phase != "active":
                    raise BackendEpochConflictError("Witness owner/epoch/lease changed; refusing retention")
                return {str(v) for v in (rec.get("heads") or {}).values()}

            try:
                if not res.get("ok") or not res.get("guid"):
                    raise BackendIOError("Replication did not return a verified snapshot; refusing retention")
                current_witness_heads = fence_check()
                retention = apply_retention(
                    src_runner=self.src_storage.runner,
                    dst_runner=self.replicator.dst_runner,
                    src_ds=src_ds,
                    dst_ds=self.dst_ds,
                    keep=self.retention_keep,
                    current_guid=str(res["guid"]),
                    dry_run=self.retention_dry_run,
                    protected_guids=current_witness_heads,
                    fence_check=fence_check,
                )
            except Exception as e:
                retention = {"ok": False, "dry_run": self.retention_dry_run, "keep": self.retention_keep,
                             "would_destroy": [], "destroyed": [], "skipped": {}, "errors": [str(e)]}
        self.cycles += 1
        self.last_result = {"ok": True, "cycle": self.cycles, "snapshot": snap_short, **res}
        if retention is not None:
            self.last_result["retention"] = retention
        self._notify(self.last_result)
        return self.last_result

    def stop(self) -> None:
        self._stop.set()

    def run_forever(self, *, max_cycles: Optional[int] = None, install_signals: bool = True) -> Dict[str, Any]:
        if max_cycles is not None and max_cycles <= 0:
            raise BackendConfigError(f"max_cycles must be > 0, got {max_cycles!r}")
        if install_signals and threading.current_thread() is threading.main_thread():
            def _handle(signum, frame):
                self._stop.set()
            signal.signal(signal.SIGTERM, _handle)
            signal.signal(signal.SIGINT, _handle)

        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as e:
                self.errors += 1
                self.last_result = {"ok": False, "error": str(e), "cycle": self.cycles}
                self._notify(self.last_result)
            if max_cycles is not None and (self.cycles + self.errors) >= max_cycles:
                break
            self._stop.wait(timeout=self.interval_secs)
        return {
            "ok": self.errors == 0,
            "cycles": self.cycles,
            "errors": self.errors,
            "last_result": self.last_result,
        }

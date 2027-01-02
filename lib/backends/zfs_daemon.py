#!/usr/bin/env python3
"""Periodic ZFS incremental replication daemon loop for Keelstate."""
from __future__ import annotations

import datetime
import math
import signal
import threading
import uuid
from typing import Any, Callable, Dict, Optional

from backends.base import BackendConfigError, BackendEpochConflictError, make_snapshot_name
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
    ) -> None:
        if not math.isfinite(interval_secs) or interval_secs <= 0:
            raise BackendConfigError(f"interval_secs must be finite > 0, got {interval_secs!r}")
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
        ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        snap_short = f"ks-repl-{ts}-{self.cycles + 1}-{uuid.uuid4().hex[:6]}"
        snap_full = make_snapshot_name(src_ds, snap_short)
        self.src_storage.runner.run(["zfs", "snapshot", snap_full])
        enc = self.src_storage.get_prop(src_ds, "encryption")
        use_raw = enc not in ("", "-", "off")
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
        self.cycles += 1
        self.last_result = {"ok": True, "cycle": self.cycles, "snapshot": snap_short, **res}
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

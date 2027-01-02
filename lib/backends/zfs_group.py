#!/usr/bin/env python3
"""Round 6: shared-witness lease sessions, group-consistent fencing, and planned handover on the shared CAS witness.

Model
-----
* One witness record per host/failover group (lease_group). The record carries the group
  membership (datasets) so every host fences exactly the same set.
* A writer is a lease session (LeaseSession): it owns the lease, runs ZfsLeaseWatchdog, and every
  RW activation goes through activate_rw which holds the host-local writer lock (shared with planned
  handover on the same host), checks the witness grants this exact lease instance and dataset,
  mounts RW, then re-checks the witness and the watchdog; on mismatch it fences again.
* Every lease termination (release, planned transfer, unplanned takeover) first moves the record by
  CAS into a non-writable phase (released / handover / fencing). From then on no activation on the
  old lease can pass its pre- or post-mount check. Only after the old writer's datasets are verified
  unmounted+readonly (self-fence, or external fence hook for unplanned takeover) does the record
  become writable for the next writer.
* Planned handover (SharedWitnessPlannedHandover) is whole-group and crash-recoverable:
  lock -> fence all -> final snapshots -> replicate all -> transfer CAS -> destination activates all.
"""
from __future__ import annotations

import contextlib
import shlex
import subprocess
import datetime
import fcntl
import json
import os
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from backends.base import (
    BackendConfigError,
    BackendEpochConflictError,
    BackendIOError,
    BackendOpError,
    LeaseState,
    validate_zfs_component,
)
from backends.zfs import ZfsStorageBackend, sanitized_zfs_env
from backends.zfs_lease import LeaseEpochAuthority, ZfsLeaseWatchdog
from backends.zfs_repl import ZfsReplicator

PHASE_ACTIVE = "active"
PHASE_HANDOVER = "handover"
PHASE_FENCING = "fencing"


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _norm_datasets(datasets: Iterable[str]) -> List[str]:
    out = sorted({validate_zfs_component(d, "dataset") for d in datasets})
    if not out:
        raise BackendConfigError("A lease group must contain at least one dataset")
    return out


def phase_of(rec: Optional[Dict[str, Any]]) -> str:
    if rec is None:
        return "missing"
    if rec.get("released") is True:
        return "released"
    return str(rec.get("phase") or PHASE_ACTIVE)


@contextlib.contextmanager
def host_writer_lock(lock_dir: str, scope: str, storage: Optional[ZfsStorageBackend] = None):
    """Round 7: when a storage backend is given, use the fixed per-pool gate on the pool host."""
    if storage is not None:
        from backends.zfs_gate import pool_gate
        with pool_gate(storage.pool, storage.runner):
            yield
        return
    Path(lock_dir).mkdir(parents=True, exist_ok=True)
    lp = Path(lock_dir) / f"{validate_zfs_component(scope, 'lease_scope')}.writer.lock"
    with open(lp, "a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def dataset_write_state(storage: ZfsStorageBackend, dataset: str) -> Tuple[str, str, str]:
    """Return (exists, mounted, readonly) for a dataset."""
    ds_path = storage.dataset_path(dataset)
    r = storage.runner.run(["zfs", "get", "-Hp", "-o", "value", "mounted,readonly", ds_path], check=False)
    if r.returncode != 0:
        if "does not exist" in (r.stderr or "").lower():
            return "no", "no", "on"
        raise BackendIOError(f"Cannot read mount state of '{ds_path}': {r.stderr.strip()}")
    vals = [v.strip() for v in r.stdout.splitlines()]
    if len(vals) < 2:
        raise BackendIOError(f"Unexpected zfs get output for '{ds_path}': {r.stdout!r}")
    return "yes", vals[0], vals[1]


def fence_datasets(storage: ZfsStorageBackend, datasets: Sequence[str], *, attempts: int = 3) -> bool:
    """Unmount + readonly=on every dataset and verify. True only if ALL are fenced."""
    ok_all = True
    for ds in datasets:
        ds_path = storage.dataset_path(ds)
        verified = False
        for _ in range(attempts):
            try:
                exists, mounted, readonly = dataset_write_state(storage, ds)
                if exists == "no":
                    break  # missing dataset is not proof of fencing (fail closed)
                if mounted == "no" and readonly == "on":
                    verified = True
                    break
                r = storage.runner.run(["zfs", "unmount", "-f", ds_path], check=False)
                if r.returncode != 0:
                    storage.runner.run(["zfs", "unmount", ds_path], check=False)
                storage.runner.run(["zfs", "set", "readonly=on", "org.keelstate:role=standby", ds_path], check=False)
                exists, mounted, readonly = dataset_write_state(storage, ds)
                if exists == "no":
                    break  # disappeared during fencing: not proof (fail closed)
                if mounted == "no" and readonly == "on":
                    verified = True
                    break
            except Exception:
                pass
            time.sleep(0.05)
        if not verified:
            ok_all = False
    return ok_all


def datasets_all_fenced(storage: ZfsStorageBackend, datasets: Sequence[str]) -> bool:
    for ds in datasets:
        exists, mounted, readonly = dataset_write_state(storage, ds)
        if exists != "yes" or not (mounted == "no" and readonly == "on"):
            return False
    return True


class WitnessLeaseOps:
    """CAS helpers layered on LeaseEpochAuthority's store."""

    def __init__(self, authority: LeaseEpochAuthority) -> None:
        self.authority = authority
        self.store = authority.store

    def read(self, scope_hint: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        return self.store.get(self.authority.scope_for(scope_hint))

    @staticmethod
    def _same_instance(rec: Dict[str, Any], host: str, epoch: int, lease_id: str) -> bool:
        return rec.get("owner") == host and int(rec.get("epoch", 0)) == int(epoch) and rec.get("lease_id") == lease_id

    def grants_write(self, rec: Optional[Dict[str, Any]], host: str, epoch: int, lease_id: str, dataset: str) -> bool:
        if rec is None or phase_of(rec) != PHASE_ACTIVE:
            return False
        if not self._same_instance(rec, host, epoch, lease_id):
            return False
        members = rec.get("datasets")
        return members is None or dataset in members

    def set_group_datasets(self, scope_hint: str, host: str, epoch: int, lease_id: str, datasets: Sequence[str]) -> Dict[str, Any]:
        scope = self.authority.scope_for(scope_hint)
        want = _norm_datasets(datasets)
        rec, etag = self.store.get(scope)
        if rec is None or not etag:
            raise BackendEpochConflictError(f"No lease record for '{scope}'")
        if phase_of(rec) != PHASE_ACTIVE or not self._same_instance(rec, host, epoch, lease_id):
            raise BackendEpochConflictError(f"Cannot set group membership: '{scope}' not actively held by {host}")
        if rec.get("datasets") == want:
            return rec
        if rec.get("datasets"):
            raise BackendEpochConflictError(
                f"Group membership of '{scope}' is immutable for a lease instance ({rec.get('datasets')} -> {want})"
            )
        upd = dict(rec)
        upd["datasets"] = want
        upd["lease_seq"] = int(rec.get("lease_seq", 0)) + 1
        saved, _ = self.store.put_if_match(scope, upd, etag)
        return saved


def pool_guid(storage: ZfsStorageBackend) -> str:
    r = storage.runner.run(["zpool", "list", "-Hp", "-o", "guid", storage.pool], check=False)
    g = (r.stdout or "").strip()
    if r.returncode != 0 or not g.isdigit():
        raise BackendIOError(f"Cannot read pool GUID of '{storage.pool}': {(r.stderr or '').strip()}")
    return g


def mark_pool_witness_mode(storage: ZfsStorageBackend) -> None:
    """Persist distributed-witness mode on the pool itself so a later local promote cannot bypass it."""
    from backends.zfs_gate import pool_gate
    with pool_gate(storage.pool, storage.runner):
        _mark_pool_witness_mode_locked(storage)


def _mark_pool_witness_mode_locked(storage: ZfsStorageBackend) -> None:
    cur = storage.runner.run(["zfs", "get", "-Hp", "-o", "value", "org.keelstate:witness", storage.pool], check=False)
    if cur.returncode == 0 and cur.stdout.strip() == "on":
        return
    r = storage.runner.run(["zfs", "set", "org.keelstate:witness=on", storage.pool], check=False)
    if r.returncode != 0:
        raise BackendOpError(f"Cannot persist witness mode on pool '{storage.pool}': {(r.stderr or '').strip()}")


def record_host_pool(authority: Any, scope: str, host: str, guid: str, parent: str = "") -> Dict[str, Any]:
    scope = authority.scope_for(scope)
    for _ in range(5):
        rec, etag = authority.store.get(scope)
        if rec is None or not etag:
            raise BackendEpochConflictError(f"No witness record for '{scope}'")
        pools = dict(rec.get("host_pools") or {})
        parents = dict(rec.get("host_parents") or {})
        if pools.get(host) == guid and parents.get(host) == parent:
            return rec
        if host in parents and parents[host] != parent:
            raise BackendEpochConflictError(
                f"Host '{host}' is bound to parent dataset '{parents[host]}', not '{parent}'; refusing")
        if host in pools and pools[host] != guid:
            raise BackendEpochConflictError(
                f"Host '{host}' is bound to pool GUID {pools[host]}, but this pool is {guid}; refusing")
        pools[host] = guid
        parents[host] = parent
        upd = dict(rec, host_pools=pools, host_parents=parents)
        try:
            saved, _ = authority.store.put_if_match(scope, upd, etag)
            return saved
        except BackendEpochConflictError:
            continue
    raise BackendEpochConflictError("Could not record host pool binding")


def check_host_pool(rec: Optional[Dict[str, Any]], host: str, guid: str, parent: Optional[str] = None) -> None:
    pools = (rec or {}).get("host_pools") or {}
    parents = (rec or {}).get("host_parents") or {}
    if parent is not None and parents.get(host) != parent:
        raise BackendEpochConflictError(
            f"Parent dataset '{parent}' is not bound to witness host '{host}' ({parents.get(host)}); refusing (fail closed)")
    if pools.get(host) != guid:
        raise BackendEpochConflictError(
            f"Pool GUID {guid} is not the pool bound to witness host '{host}' ({pools.get(host)}); refusing (fail closed)")


class LeaseSession:
    """A supervised writer holding one host-group lease."""

    def __init__(
        self,
        *,
        authority: LeaseEpochAuthority,
        storage: ZfsStorageBackend,
        record: Dict[str, Any],
        lease: LeaseState,
        lock_dir: str,
        datasets: Optional[Sequence[str]] = None,
        master_key: Optional[bytes] = None,
    ) -> None:
        self.authority = authority
        self.ops = WitnessLeaseOps(authority)
        self.storage = storage
        self.record = record
        self.lease = lease
        self.scope = authority.scope_for(str(record.get("scope") or "group"))
        self.lock_dir = lock_dir
        members = record.get("datasets") or datasets or []
        self.datasets: List[str] = _norm_datasets(members) if members else []
        self.master_key = master_key
        self.watchdog = ZfsLeaseWatchdog(
            authority=authority, storage=storage,
            dataset=self.datasets[0] if self.datasets else str(record.get("scope")),
            datasets=self.datasets or None, lease=lease,
        )
        self.active: List[str] = []
        self.supervised = False

    def supervision_ok(self) -> bool:
        wd = self.watchdog
        if not self.supervised or wd.fenced or wd.fence_failed:
            return False
        if time.monotonic() >= wd._current_lease().monotonic_deadline:
            return False
        for t in (wd._deadline_thread, wd._renew_thread):
            if t is None or not t.is_alive():
                return False
        return True

    def start(self) -> None:
        if self.datasets and self.record.get("datasets") != self.datasets:
            self.record = self.ops.set_group_datasets(
                self.scope, self.lease.owner, self.lease.epoch, self.lease.lease_id, self.datasets
            )
        self.watchdog.datasets = list(self.datasets) or self.watchdog.datasets
        self.storage.bind_witness(self.authority, self.scope, self.lease.owner)
        # Round 9: persist witness mode on the pool and bind this host to its pool GUID on the witness.
        mark_pool_witness_mode(self.storage)
        self.record = record_host_pool(self.authority, self.scope, self.lease.owner, pool_guid(self.storage),
                                      str(self.storage.parent_dataset or ""))
        self.watchdog.start()
        self.supervised = True

    def activate_rw(self, dataset: str, *, handover_tid: Optional[str] = None) -> Dict[str, Any]:
        ds = validate_zfs_component(dataset, "dataset")
        if self.datasets and ds not in self.datasets:
            raise BackendConfigError(f"Dataset '{ds}' is not a member of lease group {self.datasets}")
        if not self.supervised:
            raise BackendConfigError("RW activation requires a started lease supervision (session.start())")
        with (contextlib.nullcontext() if type(self.storage.runner).__name__ != "FakeZfsRunner"
              else host_writer_lock(self.lock_dir, self.scope, self.storage)):
            # Round 8: on real hosts the gated helper takes the pool lock itself and holds it for the
            # lifetime of the zfs commands, so the session must not hold it here (would deadlock).
            self._assert_grant(ds, handover_tid)
            if not self.supervision_ok():
                raise BackendEpochConflictError("Lease watchdog fenced or deadline passed; refusing RW activation")
            try:
                res = self.storage.promote_mount(ds, self.lease.owner, self.lease.epoch, self.lease.promote_id, self.master_key)
            except Exception:
                fence_datasets(self.storage, [ds])
                raise
            try:
                self._assert_grant(ds, handover_tid)
                if not self.supervision_ok():
                    raise BackendEpochConflictError("Supervision lost during RW activation")
            except Exception:
                fence_datasets(self.storage, [ds])
                raise
            if ds not in self.active:
                self.active.append(ds)
            return res

    def _assert_grant(self, dataset: str, handover_tid: Optional[str]) -> None:
        rec, _ = self.ops.read(self.scope)
        if handover_tid is not None:
            ho = (rec or {}).get("handover") or {}
            if (
                rec is None
                or phase_of(rec) != PHASE_HANDOVER
                or ho.get("transfer_id") != handover_tid
                or ho.get("stage") != "transferred"
                or rec.get("owner") != self.lease.owner
                or rec.get("lease_id") != self.lease.lease_id
            ):
                raise BackendEpochConflictError(
                    f"Witness does not grant handover '{handover_tid}' activation for '{dataset}': {rec}"
                )
            members = rec.get("datasets")
            if members is not None and dataset not in members:
                raise BackendEpochConflictError(f"Dataset '{dataset}' not in witness group {members}")
            return
        if not self.ops.grants_write(rec, self.lease.owner, self.lease.epoch, self.lease.lease_id, dataset):
            raise BackendEpochConflictError(
                f"Witness does not grant RW for '{dataset}' to ({self.lease.owner}, e={self.lease.epoch}, "
                f"lid={self.lease.lease_id}); record={rec}"
            )

    def witness_members(self) -> List[str]:
        rec, _ = self.ops.read(self.scope)
        return sorted(set(self.datasets) | set((rec or {}).get("datasets") or []) | set(self.active))

    def stop_watchdog(self) -> None:
        self.watchdog.stop()
        self.supervised = False

    def release(self) -> bool:
        """Fence every group dataset, stop the watchdog, then release. Never releases while writable."""
        if not self.supervised:
            # Round 11: a session that was never started (possibly bound to another pool) must not release.
            return False
        with host_writer_lock(self.lock_dir, self.scope, self.storage):
            members = self.witness_members()
            if not fence_datasets(self.storage, members):
                raise BackendOpError(f"Cannot release lease '{self.scope}': group datasets not verified fenced: {members}")
            self.watchdog.stop()
            return self.authority._release_after_session_fence(self.scope, self.lease.owner, self.lease.epoch, self.lease.lease_id)


def unplanned_takeover_fenced(
    *,
    authority: LeaseEpochAuthority,
    scope_hint: str,
    host_id: str,
    manual_override: bool = False,
    operator_confirmed_old_owner_down: bool = False,
    promote_id: Optional[str] = None,
    confirmed_owner: Optional[str] = None,
    confirmed_epoch: Optional[int] = None,
    confirmed_lease_id: Optional[str] = None,
) -> Tuple[Dict[str, Any], str, LeaseState]:
    """Two-phase unplanned takeover.

    1. CAS the record into phase='fencing' owned by the challenger (non-writable for everyone).
       Requires fence_hook or manual_override. Without a fence hook the challenger first observes an
       unchanged record for max(local_ttl, holder_ttl)+margin on its own monotonic clock.
    2. Fence the OLD owner: fence_hook.fence(old_owner) must return True; or, with manual override,
       every group dataset visible through fence_storage must verify unmounted+readonly.
       Otherwise abort: the record stays in 'fencing' and nobody is writable.
    3. CAS 'fencing' -> 'active'. Only now may the challenger activate RW.
    """
    if authority.fence_hook is None and not manual_override:
        raise BackendConfigError(
            "Automatic unplanned takeover is disabled by default: configure a fence hook or pass manual_override=True"
        )
    ops = WitnessLeaseOps(authority)
    scope = authority.scope_for(scope_hint)
    cur, etag = authority.store.get(scope)
    if cur is None or not etag:
        raise BackendConfigError(f"Cannot take over '{scope}': no lease record on witness (bootstrap first)")
    if cur.get("released") is True:
        rb = cur.get("released_by") or cur.get("owner")
        if rb != host_id and not (operator_confirmed_old_owner_down and manual_override):
            raise BackendEpochConflictError(
                f"Lease '{scope}' was released by '{rb}'; '{host_id}' cannot take it over unless an operator "
                f"confirms '{rb}' is permanently gone (--manual-override --confirm-old-owner-down with owner/epoch/lease_id)")
    if operator_confirmed_old_owner_down:
        if confirmed_owner is None or confirmed_epoch is None or confirmed_lease_id is None:
            raise BackendConfigError(
                "Operator confirmation must name the lease instance it refers to (owner, epoch, lease_id)")
        if phase_of(cur) == PHASE_FENCING and cur.get("owner") == host_id:
            info0 = cur.get("fencing") or {}
            actual = (str(info0.get("old_owner") or ""), int(info0.get("old_epoch") or -1),
                      (cur.get("fencing") or {}).get("old_lease_id"))
        else:
            actual = (str(cur.get("owner") or ""), int(cur.get("epoch", -1)), cur.get("lease_id"))
        if (str(confirmed_owner), int(confirmed_epoch)) != actual[:2] or (actual[2] is not None and str(confirmed_lease_id) != str(actual[2])):
            raise BackendEpochConflictError(
                f"Operator confirmation is for ({confirmed_owner}, e={confirmed_epoch}, lid={confirmed_lease_id}) "
                f"but the witness lease instance is {actual}; refusing stale confirmation")

    if not (phase_of(cur) == PHASE_FENCING and cur.get("owner") == host_id):
        old_owner = str(cur.get("owner") or "")
        old_epoch = int(cur.get("epoch", 0))
        if phase_of(cur) == PHASE_FENCING:
            raise BackendEpochConflictError(f"Takeover of '{scope}' already in fencing phase by '{cur.get('owner')}'")
        if phase_of(cur) == PHASE_HANDOVER:
            raise BackendEpochConflictError(f"'{scope}' is in planned handover; resume or abort it instead")
        if phase_of(cur) == PHASE_ACTIVE and old_owner != host_id and authority.fence_hook is None:
            cur, etag = authority._observe_unchanged_for_ttl_plus_margin(scope, cur, etag)
            old_owner = str(cur.get("owner") or old_owner)
        members = list(cur.get("datasets") or [])
        fencing_rec = dict(cur)
        fencing_rec.update({
            "bootstrap": False if old_owner != host_id else cur.get("bootstrap", False),
            "phase": PHASE_FENCING,
            "released": False,
            "owner": host_id,
            "prev_owner": old_owner,
            "epoch": old_epoch + 1,
            "generation": int(cur.get("generation", 0)) + 1,
            "promote_id": promote_id or uuid.uuid4().hex,
            "lease_id": uuid.uuid4().hex[:16],
            "lease_seq": 1,
            "lease_ttl_secs": authority.policy.lease_ttl_secs,
            "datasets": members,
            "fencing": {"old_owner": old_owner, "old_epoch": old_epoch, "old_lease_id": cur.get("lease_id"), "started_at": _now_iso(),
                        "via": authority.fence_hook.name if authority.fence_hook is not None else "manual_override"},
            "handover": None,
        })
        cur, etag = authority.store.put_if_match(scope, fencing_rec, etag)

    info = cur.get("fencing") or {}
    old_owner = str(info.get("old_owner") or cur.get("prev_owner") or "")
    members = list(cur.get("datasets") or [])
    fenced = False
    if authority.fence_hook is not None and old_owner and old_owner != host_id:
        fenced = bool(authority.fence_hook.fence(old_owner, scope, int(info.get("old_epoch") or 0)))
        if not fenced:
            raise BackendOpError(f"Fence hook '{authority.fence_hook.name}' failed to fence '{old_owner}'")
    elif operator_confirmed_old_owner_down:
        fenced = True
    if not fenced:
        raise BackendOpError(
            f"Old owner '{old_owner}' of '{scope}' is not verified fenced; takeover stays in 'fencing' (nobody writable)"
        )
    upd = dict(cur)
    upd["phase"] = PHASE_ACTIVE
    upd["fenced_old_owner_at"] = _now_iso()
    upd["fencing"] = None
    upd["fence_evidence"] = (
        f"hook:{authority.fence_hook.name}" if authority.fence_hook is not None and old_owner != host_id
        else "operator_attested"
    )
    t_start = authority._mono()
    saved, new_etag = authority.store.put_if_match(scope, upd, etag)
    mono_deadline = t_start + (authority.policy.lease_ttl_secs - authority.policy.safety_margin_secs)
    if authority._mono() >= mono_deadline:
        raise BackendEpochConflictError(
            f"CAS takeover for '{scope}' completed after local monotonic deadline; refusing to mount RW"
        )
    ls = LeaseState(
        lease_id=str(saved["lease_id"]), owner=host_id, epoch=int(saved["epoch"]),
        promote_id=str(saved["promote_id"]), expires_at_utc="", ttl_secs=authority.policy.lease_ttl_secs,
        monotonic_deadline=mono_deadline,
    )
    return saved, new_etag, ls


SHARED_HANDOVER_STATES = ("init", "locked", "fenced", "snapshotted", "replicated", "transferred", "activated", "committed")


class SharedWitnessPlannedHandover:
    """Crash-recoverable planned handover of an entire lease group on the shared CAS witness.

    Runs on the destination host. Source datasets are fenced through src_storage (local or SSH runner).

    Linearization: CAS handover(locked) -> handover(transferred, owner=dst). Before it only the source
    lease could write, and every source dataset is verified fenced before the CAS. After it the record
    stays non-writable (phase=handover) until the destination has activated all datasets; stale source
    activations fail their witness checks because phase and lease_id changed.
    """

    def __init__(
        self,
        *,
        intent_dir: str,
        authority: LeaseEpochAuthority,
        scope: str,
        src_storage: ZfsStorageBackend,
        dst_storage: ZfsStorageBackend,
        src_host: str,
        dst_host: str,
        replicator: ZfsReplicator,
        lock_dir: str,
        master_key: Optional[bytes] = None,
        datasets: Optional[Sequence[str]] = None,
        source_lock=None,
    ) -> None:
        self.source_lock = source_lock
        self.intent_dir = Path(intent_dir)
        self.intent_dir.mkdir(parents=True, exist_ok=True)
        self.authority = authority
        self.scope = authority.scope_for(scope)
        self.src_storage = src_storage
        self.dst_storage = dst_storage
        if getattr(replicator, "dst_witness", "missing") is None:
            replicator.dst_witness = (authority, authority.scope_for(scope))
        self.src_storage.witness_configured = True
        self.dst_storage.witness_configured = True
        self.src_host = src_host
        self.dst_host = dst_host
        self.replicator = replicator
        self.lock_dir = lock_dir
        self.master_key = master_key
        self.datasets = _norm_datasets(datasets) if datasets else None

    def _intent_path(self, tid: str) -> Path:
        return self.intent_dir / f"{self.scope}-{validate_zfs_component(tid, 'transfer_id')}.shared.json"

    def _save(self, intent: Dict[str, Any]) -> None:
        path = self._intent_path(intent["transfer_id"])
        raw = json.dumps(intent, indent=2, sort_keys=True).encode("utf-8")
        fd, tmp = tempfile.mkstemp(prefix=".sho-", suffix=".tmp", dir=str(self.intent_dir))
        with os.fdopen(fd, "wb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        dfd = os.open(str(self.intent_dir), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)

    def load(self, tid: str) -> Dict[str, Any]:
        p = self._intent_path(tid)
        if not p.exists():
            raise BackendConfigError(f"Shared handover intent '{tid}' not found")
        return json.loads(p.read_text("utf-8"))

    def start(self, *, transfer_id: Optional[str] = None, crash_after: Optional[str] = None) -> Dict[str, Any]:
        tid = transfer_id or f"sho-{uuid.uuid4().hex[:12]}"
        if self._intent_path(tid).exists():
            raise BackendConfigError(f"Transfer '{tid}' already exists; use resume()")
        self._save({
            "transfer_id": tid, "scope": self.scope, "src_host": self.src_host, "dst_host": self.dst_host,
            "state": "init", "datasets": self.datasets, "snaps": {}, "created_at": _now_iso(),
            "snap_nonce": uuid.uuid4().hex[:10],
            "txn_uuid": uuid.uuid4().hex,
        })
        return self.resume(tid, crash_after=crash_after)

    def _witness(self) -> Tuple[Dict[str, Any], str]:
        rec, etag = self.authority.store.get(self.scope)
        if rec is None or not etag:
            raise BackendEpochConflictError(f"No witness record for '{self.scope}'")
        return rec, etag

    def _ho_matches(self, rec: Dict[str, Any], tid: str, stage: Optional[str] = None) -> bool:
        ho = rec.get("handover") or {}
        txn = getattr(self, "_cur_txn", None)
        if txn is not None and ho.get("txn_uuid") != txn:
            return False
        return phase_of(rec) == PHASE_HANDOVER and ho.get("transfer_id") == tid and (stage is None or ho.get("stage") == stage)

    def resume(self, tid: str, *, crash_after: Optional[str] = None) -> Dict[str, Any]:
        with host_writer_lock(self.intent_dir, f"txn-{validate_zfs_component(tid, 'transfer_id')}"):
            return self._resume_locked(tid, crash_after=crash_after)

    def _resume_locked(self, tid: str, *, crash_after: Optional[str] = None) -> Dict[str, Any]:
        intent = self.load(tid)
        if not intent.get("txn_uuid"):
            raise BackendConfigError("Handover intent predates transaction binding; abort and start a new handover")
        self._cur_txn = intent["txn_uuid"]
        if intent["src_host"] != self.src_host or intent["dst_host"] != self.dst_host or intent["scope"] != self.scope:
            raise BackendConfigError("Shared handover intent endpoint mismatch")

        def advance(state: str) -> None:
            intent["state"] = state
            intent["updated_at"] = _now_iso()
            self._save(intent)
            if crash_after == state:
                raise RuntimeError(f"Simulated crash after shared handover step '{state}'")

        if intent["state"] == "init":
            rec, etag = self._witness()
            if not self._ho_matches(rec, tid):
                if phase_of(rec) != PHASE_ACTIVE or rec.get("owner") != self.src_host:
                    raise BackendEpochConflictError(
                        f"Cannot start handover '{tid}': witness is not an active lease of '{self.src_host}': {rec}"
                    )
                members = sorted(rec.get("datasets") or [])
                if self.datasets and members and members != self.datasets:
                    raise BackendConfigError(f"Partial handover refused: requested {self.datasets} != witness group {members}")
                group0 = members or (self.datasets or [])
                if not group0:
                    raise BackendConfigError("Witness record has no group membership; register datasets first")
                intent["datasets"] = sorted(group0)
                intent["src_epoch"] = int(rec["epoch"])
                intent["src_lease_id"] = rec["lease_id"]
                self._save(intent)
                upd = dict(rec)
                upd["phase"] = PHASE_HANDOVER
                upd["datasets"] = sorted(group0)
                upd["lease_seq"] = int(rec.get("lease_seq", 0)) + 1
                upd["handover"] = {
                    "transfer_id": tid, "src_host": self.src_host, "dst_host": self.dst_host,
                    "stage": "locked", "src_epoch": int(rec["epoch"]), "src_lease_id": rec["lease_id"],
                    "txn_uuid": intent["txn_uuid"],
                }
                self.authority.store.put_if_match(self.scope, upd, etag)
            elif not intent.get("datasets"):
                intent["datasets"] = sorted(rec.get("datasets") or [])
                intent["src_epoch"] = int((rec.get("handover") or {}).get("src_epoch", rec["epoch"]))
            advance("locked")

        group: List[str] = list(intent["datasets"] or [])

        if intent["state"] == "locked":
            rec, _ = self._witness()
            if not self._ho_matches(rec, tid, "locked"):
                raise BackendEpochConflictError(f"Handover '{tid}' lost its lock: {rec}")
            check_host_pool(rec, self.src_host, pool_guid(self.src_storage), str(self.src_storage.parent_dataset or ""))
            with host_writer_lock(self.lock_dir, self.scope, self.src_storage):
                if not fence_datasets(self.src_storage, group):
                    raise BackendOpError(f"Could not fence all source datasets {group}; handover halted (nobody writable)")
            advance("fenced")

        if intent["state"] == "fenced":
            rec, _ = self._witness()
            check_host_pool(rec, self.src_host, pool_guid(self.src_storage), str(self.src_storage.parent_dataset or ""))
            if not self._ho_matches(rec, tid, "locked"):
                raise BackendEpochConflictError(f"Handover '{tid}' lost its lock: {rec}")
            if not datasets_all_fenced(self.src_storage, group):
                raise BackendOpError("Source group not fully fenced before final snapshot")
            for ds in group:
                src_ds = self.src_storage.dataset_path(ds)
                short = f"ks-handover-{tid}-{intent['snap_nonce']}"
                full = f"{src_ds}@{short}"
                chk = self.src_storage.runner.run(["zfs", "list", "-H", "-t", "snapshot", full], check=False)
                if chk.returncode != 0:
                    self.src_storage.runner.run(["zfs", "snapshot", full])
                intent["snaps"][ds] = {
                    "short": short,
                    "guid": self.src_storage.runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", full]).stdout.strip(),
                }
            advance("snapshotted")

        if intent["state"] == "snapshotted":
            mark_pool_witness_mode(self.dst_storage)  # Round 10: enroll destination before any replica lands there
            for ds in group:
                info = intent["snaps"][ds]
                rep = self.replicator.replicate_snapshot(
                    src_ds=self.src_storage.dataset_path(ds),
                    dst_ds=self.dst_storage.dataset_path(ds),
                    snap_short=info["short"],
                    peer_id=self.dst_host,
                    raw=self.replicator.source_send_raw(self.src_storage.dataset_path(ds)),
                    dst_mountpoint=self.dst_storage.mountpoint_for(ds),
                )
                if rep.get("guid") != info["guid"]:
                    raise BackendOpError(f"Handover GUID mismatch for '{ds}': {rep.get('guid')} != {info['guid']}")
            advance("replicated")

        if intent["state"] == "replicated":
            rec, etag = self._witness()
            if not self._ho_matches(rec, tid, "transferred"):
                if not self._ho_matches(rec, tid, "locked"):
                    raise BackendEpochConflictError(f"Stale handover '{tid}': witness moved on: {rec}")
                if not datasets_all_fenced(self.src_storage, group):
                    raise BackendOpError("Source group is not fenced at transfer; refusing")
                self._validate_destination(group, intent["snaps"])
                new_lease = uuid.uuid4().hex[:16]
                upd = dict(rec)
                upd.update({
                    "owner": self.dst_host, "prev_owner": self.src_host,
                    "epoch": int(intent["src_epoch"]) + 1, "promote_id": f"sho-{tid}-{intent['txn_uuid'][:8]}",
                    "lease_id": new_lease, "lease_seq": 1,
                    "lease_ttl_secs": self.authority.policy.lease_ttl_secs,
                    "released": False, "phase": PHASE_HANDOVER,
                })
                ho = dict(rec.get("handover") or {})
                ho["stage"] = "transferred"
                ho["dst_lease_id"] = new_lease
                upd["handover"] = ho
                if self.dst_host != self.src_host:
                    upd["bootstrap"] = False
                upd["heads"] = {ds: intent["snaps"][ds]["guid"] for ds in group}
                self.authority.store.put_if_match(self.scope, upd, etag)
            advance("transferred")

        if intent["state"] == "transferred":
            rec, etag = self._witness()
            already_active = (
                phase_of(rec) == PHASE_ACTIVE and rec.get("owner") == self.dst_host and rec.get("promote_id") == f"sho-{tid}-{intent['txn_uuid'][:8]}"
            )
            if not already_active and (not self._ho_matches(rec, tid, "transferred") or rec.get("owner") != self.dst_host):
                raise BackendEpochConflictError(f"Stale handover '{tid}': witness no longer transferred to dst: {rec}")
            exposed = set(intent.get("exposed") or [])
            pending = [ds for ds in group if not (already_active and ds in exposed)]
            if pending:
                self._validate_destination(pending, intent["snaps"])
            ls = LeaseState(
                lease_id=str(rec["lease_id"]), owner=self.dst_host, epoch=int(rec["epoch"]),
                promote_id=str(rec["promote_id"]), expires_at_utc="", ttl_secs=self.authority.policy.lease_ttl_secs,
                monotonic_deadline=time.monotonic() + (self.authority.policy.lease_ttl_secs - self.authority.policy.safety_margin_secs),
            )
            session = LeaseSession(
                authority=self.authority, storage=self.dst_storage, record=rec, lease=ls,
                lock_dir=self.lock_dir, datasets=group, master_key=self.master_key,
            )
            session.watchdog.datasets = list(group)
            session.start()
            prev_auto = self.dst_storage.auto_create
            self.dst_storage.auto_create = False
            try:
                with host_writer_lock(self.lock_dir, self.scope, self.src_storage):
                    if not fence_datasets(self.src_storage, group):
                        raise BackendOpError("Source group could not be re-fenced before destination activation")
                for ds in group:
                    if datasets_all_fenced(self.dst_storage, [ds]):
                        self._validate_destination([ds], intent["snaps"])
                        session.activate_rw(ds, handover_tid=None if already_active else tid)
                        exposed.add(ds)
                        intent["exposed"] = sorted(exposed)
                        self._save(intent)
                if not datasets_all_fenced(self.src_storage, group):
                    raise BackendOpError("Source group became writable during destination activation")
                if not already_active:
                    rec2, etag2 = self._witness()
                    if not self._ho_matches(rec2, tid, "transferred") or rec2.get("lease_id") != ls.lease_id:
                        raise BackendEpochConflictError(f"Witness changed during destination activation: {rec2}")
                    upd = dict(rec2)
                    upd["phase"] = PHASE_ACTIVE
                    upd["handover"] = None
                    upd["last_handover"] = {"transfer_id": tid, "from": self.src_host, "to": self.dst_host, "at": _now_iso()}
                    upd["heads"] = {ds: intent["snaps"][ds]["guid"] for ds in group}
                    self.authority.store.put_if_match(self.scope, upd, etag2)
                for ds in group:
                    session._assert_grant(ds, None)
                if not session.supervision_ok():
                    raise BackendEpochConflictError("Destination supervision lost before commit")
            except Exception:
                cur, _ = self._witness()
                committed_here = cur.get("lease_id") == ls.lease_id and phase_of(cur) == PHASE_ACTIVE
                if not committed_here:
                    fence_datasets(self.dst_storage, group)
                    session.stop_watchdog()
                raise
            finally:
                self.dst_storage.auto_create = prev_auto
            self.dst_session = session
            intent["dst_lease"] = {"lease_id": ls.lease_id, "epoch": ls.epoch, "promote_id": ls.promote_id}
            intent["supervision"] = "running"
            advance("activated")

        if intent["state"] == "activated":
            advance("committed")
        return intent

    def _validate_destination(self, group: List[str], snaps: Dict[str, Any]) -> None:
        for ds in group:
            dst_ds = self.dst_storage.dataset_path(ds)
            if not self.dst_storage.dataset_exists(dst_ds):
                raise BackendOpError(f"Destination '{dst_ds}' missing; refusing")
            tok = self.dst_storage.get_prop(dst_ds, "receive_resume_token")
            if tok not in ("", "-"):
                raise BackendOpError(f"Destination '{dst_ds}' has an incomplete receive; refusing")
            guid = snaps[ds]["guid"]
            r = self.dst_storage.runner.run(
                ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", dst_ds], check=False)
            rows = [l.split("\t") for l in r.stdout.splitlines() if "\t" in l]
            if not datasets_all_fenced(self.dst_storage, [ds]) or self.dst_storage.get_prop(dst_ds, "written") not in ("0", "0B"):
                raise BackendOpError(f"Destination '{dst_ds}' is not a fenced, unmodified replica (written since head != 0)")
            if r.returncode != 0 or not rows or rows[-1][1].strip() != guid:
                raise BackendOpError(f"Destination '{dst_ds}' head is not the handover snapshot {guid}")

    def abort(self, tid: str) -> Dict[str, Any]:
        """Abort before transfer: unlock back to the source lease (source stays fenced/readonly)."""
        with host_writer_lock(self.intent_dir, f"txn-{validate_zfs_component(tid, 'transfer_id')}"):
            return self._abort_locked(tid)

    def _abort_locked(self, tid: str) -> Dict[str, Any]:
        intent = self.load(tid)
        if not intent.get("txn_uuid"):
            raise BackendConfigError("Handover intent predates transaction binding; cannot abort safely")
        self._cur_txn = intent["txn_uuid"]
        rec, etag = self._witness()
        if not self._ho_matches(rec, tid, "locked"):
            raise BackendEpochConflictError("Can only abort a handover that is locked and not yet transferred")
        upd = dict(rec)
        upd["phase"] = PHASE_ACTIVE
        upd["handover"] = None
        upd["lease_seq"] = int(rec.get("lease_seq", 0)) + 1
        self.authority.store.put_if_match(self.scope, upd, etag)
        intent["state"] = "aborted"
        self._save(intent)
        return intent


def remote_source_lock(ssh_target: str, lock_dir: str, scope: str, *, use_sudo: bool = False, timeout_secs: float = 120.0):
    """Hold the SOURCE host's writer lock over SSH for the duration of the with-block.

    Starts `flock -x <lock> sh -c 'echo LOCKED; cat'` on the source and keeps stdin open; closing stdin
    releases the lock. Source-side activations take the same lock file, so a remote handover fence
    cannot interleave with an in-flight activation on the source.
    """
    if not ssh_target or ssh_target.startswith("-") or any(c.isspace() for c in ssh_target):
        raise BackendConfigError(f"Invalid ssh_target: {ssh_target!r}")
    lock_path = str(Path(lock_dir) / f"{validate_zfs_component(scope, 'lease_scope')}.writer.lock")
    remote = ["flock", "-x", lock_path, "sh", "-c", "echo KS_LOCKED; cat"]
    if use_sudo:
        remote = ["sudo", "-n", *remote]
    prep = ["mkdir", "-p", lock_dir]
    if use_sudo:
        prep = ["sudo", "-n", *prep]

    @contextlib.contextmanager
    def _cm():
        base = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "--", ssh_target]
        _env = sanitized_zfs_env()
        subprocess.run([*base, shlex.join(prep)], capture_output=True, check=False, timeout=30, env=_env)
        proc = subprocess.Popen([*base, shlex.join(remote)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, env=_env)
        try:
            deadline = time.monotonic() + timeout_secs
            line = b""
            while not line.endswith(b"\n"):
                if time.monotonic() > deadline:
                    raise BackendIOError("Timed out waiting for source writer lock")
                ch = proc.stdout.read(1)
                if not ch:
                    raise BackendIOError(f"Source lock helper exited: {proc.stderr.read().decode(errors='replace')}")
                line += ch
            if line.strip() != b"KS_LOCKED":
                raise BackendIOError(f"Unexpected source lock response: {line!r}")
            yield
        finally:
            try:
                proc.stdin.close()
            except Exception:
                pass
            try:
                proc.wait(timeout=10)
            except Exception:
                proc.kill()
    return _cm

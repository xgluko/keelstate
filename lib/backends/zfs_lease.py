#!/usr/bin/env python3
"""
Phase 3 Consolidated Lease-Based Epoch Authority, Monotonic Self-Fencing Watchdog,
External Fencing Hooks, and Zero-Copy Divergence Quarantine.

Key Guarantees & Design:
  1. ZERO cross-host wall-clock dependence:
     - Holder self-fences on its OWN time.monotonic() clock at T_renew_start + (TTL - safety_margin).
     - Challenger verifies expiry by observing an UNCHANGED (ETag, lease_seq) record on its OWN
       time.monotonic() clock for at least (TTL + takeover_margin), then commits via real CAS.
  2. Per-host / per-group lease scoping (lease_group):
     - One lease covers all datasets belonging to a host or failover group (e.g. 38 datasets = 1 lease).
     - Default policy: TTL=60s, renew=20s, safety_margin=10s, takeover_margin=10s -> 129,600 PUTs/mo
       ($0.00/mo inside Cloudflare R2's 1M Class A free tier; $0.58/mo paid).
  3. Pluggable external fencing hook (ExternalFenceHook / CommandFenceHook):
     - Automatic unplanned takeover is OFF by default unless a fencing hook is configured
       (or explicit operator manual_override=True is passed).
  4. Delphix DOSE lessons preserved:
     - DOSE-662: dedicated non-blocking monotonic deadline thread + local TTL constant.
     - DOSE-548: restart settle window before re-claiming a lapsed lease.
     - Returning primary stays strictly readonly=on + zero-copy divergence quarantine.
"""
from __future__ import annotations

import datetime
import fcntl
import hashlib
import json
import math
import os
import subprocess
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Protocol, Sequence, Tuple

from backends.base import (
    BackendConfigError,
    BackendEpochConflictError,
    BackendIOError,
    BackendOpError,
    LeaseState,
    make_snapshot_name,
    validate_zfs_component,
)
from backends.zfs import ZfsStorageBackend, sanitized_zfs_env
from backends.zfs_repl import ZfsReplicator


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class LeasePolicy:
    """Production defaults: 1 lease per host/group, TTL=60s, renew=20s -> 129,600 PUTs/mo ($0 R2 free tier)."""
    lease_ttl_secs: float = 60.0
    renew_interval_secs: float = 20.0
    safety_margin_secs: float = 10.0       # holder self-fences at TTL - safety_margin
    takeover_margin_secs: float = 10.0     # challenger observes unchanged record for TTL + takeover_margin
    observe_poll_secs: float = 1.0         # polling interval during challenger monotonic observation
    settle_window_secs: float = 3.0        # DOSE-548 restart settle wait

    def __post_init__(self) -> None:
        for name, val in (
            ("lease_ttl_secs", self.lease_ttl_secs),
            ("renew_interval_secs", self.renew_interval_secs),
            ("safety_margin_secs", self.safety_margin_secs),
            ("takeover_margin_secs", self.takeover_margin_secs),
            ("observe_poll_secs", self.observe_poll_secs),
            ("settle_window_secs", self.settle_window_secs),
        ):
            if not math.isfinite(val):
                raise BackendConfigError(f"{name} must be finite, got {val!r}")
        if self.lease_ttl_secs <= 0 or self.renew_interval_secs <= 0 or self.observe_poll_secs <= 0:
            raise BackendConfigError("lease_ttl_secs, renew_interval_secs, observe_poll_secs must be > 0")
        if self.safety_margin_secs < 0 or self.takeover_margin_secs < 0 or self.settle_window_secs < 0:
            raise BackendConfigError("margins and settle_window_secs must be >= 0")
        if self.renew_interval_secs >= (self.lease_ttl_secs - self.safety_margin_secs):
            raise BackendConfigError(
                f"Invalid LeasePolicy: renew_interval_secs ({self.renew_interval_secs}) must be "
                f"< lease_ttl_secs - safety_margin_secs ({self.lease_ttl_secs - self.safety_margin_secs})"
            )


def compute_s3_lease_cost(
    *,
    num_datasets: int,
    num_lease_groups: int,
    renew_interval_secs: float,
    price_per_million_class_a_usd: float = 4.50,
    free_tier_class_a: int = 1_000_000,
) -> Dict[str, Any]:
    """Compute monthly S3/R2 Class A PUT volume & cost for per-dataset vs per-group leasing."""
    secs_per_month = 30 * 86400
    per_ds_puts = int(num_datasets * (secs_per_month / renew_interval_secs))
    per_grp_puts = int(num_lease_groups * (secs_per_month / renew_interval_secs))
    def _usd(puts: int, apply_free: bool) -> float:
        billable = max(0, puts - (free_tier_class_a if apply_free else 0))
        return round((billable / 1_000_000.0) * price_per_million_class_a_usd, 2)
    return {
        "num_datasets": num_datasets,
        "num_lease_groups": num_lease_groups,
        "renew_interval_secs": renew_interval_secs,
        "per_dataset_puts_month": per_ds_puts,
        "per_dataset_usd_month_paid": _usd(per_ds_puts, False),
        "per_dataset_usd_month_after_free_tier": _usd(per_ds_puts, True),
        "per_group_puts_month": per_grp_puts,
        "per_group_usd_month_paid": _usd(per_grp_puts, False),
        "per_group_usd_month_after_free_tier": _usd(per_grp_puts, True),
        "reduction_factor": round(per_ds_puts / max(1, per_grp_puts), 1),
    }


# ---------------------------------------------------------------------------
# Pluggable External Fencing Hooks (STONITH / Hypervisor / IPMI / PDU)
# ---------------------------------------------------------------------------

class ExternalFenceHook(Protocol):
    """External fencing hook called before unplanned takeover commits CAS."""
    name: str
    def fence(self, target_host: str, lease_scope: str, epoch: int) -> bool: ...


class CommandFenceHook:
    """Runs an external STONITH command (shell=False) with {host}, {scope}, {epoch} placeholders."""

    def __init__(self, argv_template: Sequence[str], *, timeout_secs: float = 30.0, name: str = "command") -> None:
        if not argv_template:
            raise BackendConfigError("CommandFenceHook requires a non-empty argv_template")
        self.argv_template = list(argv_template)
        self.timeout_secs = timeout_secs
        self.name = name

    def fence(self, target_host: str, lease_scope: str, epoch: int) -> bool:
        validate_zfs_component(target_host, "target_host")
        validate_zfs_component(lease_scope, "lease_scope")
        argv = [
            tok.replace("{host}", target_host).replace("{scope}", lease_scope).replace("{epoch}", str(epoch))
            for tok in self.argv_template
        ]
        try:
            p = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=self.timeout_secs, env=sanitized_zfs_env())
        except subprocess.TimeoutExpired as e:
            raise BackendOpError(f"External fence hook '{self.name}' timed out after {self.timeout_secs}s") from e
        if p.returncode != 0:
            raise BackendOpError(
                f"External fence hook '{self.name}' failed (rc={p.returncode}): {p.stderr.strip()}"
            )
        return True


# ---------------------------------------------------------------------------
# Pluggable Real CAS Stores (File CAS & S3 EpochStore CAS)
# ---------------------------------------------------------------------------

class CasRecordStore(Protocol):
    def get(self, scope: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]: ...
    def put_if_absent(self, scope: str, rec: Dict[str, Any]) -> Tuple[Dict[str, Any], str]: ...
    def put_if_match(self, scope: str, rec: Dict[str, Any], expected_etag: str) -> Tuple[Dict[str, Any], str]: ...


class FileCasRecordStore:
    """Atomic flock + fsync + rename CAS store (for local witness or multi-process lab tests)."""

    def __init__(self, state_dir: str) -> None:
        self.base_dir = Path(state_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.partitioned: bool = False

    def _paths(self, scope: str) -> Tuple[Path, Path]:
        sc = validate_zfs_component(scope, "lease_scope")
        return self.base_dir / f"{sc}.lease.json", self.base_dir / f"{sc}.lease.lock"

    @staticmethod
    def _etag(raw: bytes) -> str:
        return hashlib.sha256(raw).hexdigest()[:32]

    def _check_partition(self) -> None:
        if self.partitioned:
            raise BackendIOError("Witness unreachable (simulated network partition)")

    def get(self, scope: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        self._check_partition()
        spath, lpath = self._paths(scope)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_SH)
            try:
                if not spath.exists():
                    return None, None
                raw = spath.read_bytes()
                return json.loads(raw.decode("utf-8")), self._etag(raw)
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def _write_atomic(self, spath: Path, rec: Dict[str, Any]) -> str:
        raw = json.dumps(rec, indent=2, sort_keys=True).encode("utf-8")
        fd, tmp = tempfile.mkstemp(prefix=".lease-", suffix=".tmp", dir=str(spath.parent))
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, spath)
            dfd = os.open(str(spath.parent), os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        return self._etag(raw)

    def put_if_absent(self, scope: str, rec: Dict[str, Any]) -> Tuple[Dict[str, Any], str]:
        self._check_partition()
        spath, lpath = self._paths(scope)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                if spath.exists():
                    raise BackendEpochConflictError(f"CAS put_if_absent conflict for '{scope}'")
                etag = self._write_atomic(spath, rec)
                return rec, etag
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def put_if_match(self, scope: str, rec: Dict[str, Any], expected_etag: str) -> Tuple[Dict[str, Any], str]:
        self._check_partition()
        spath, lpath = self._paths(scope)
        with open(lpath, "a+") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                if not spath.exists():
                    raise BackendEpochConflictError(f"CAS put_if_match missing record for '{scope}'")
                cur_etag = self._etag(spath.read_bytes())
                if cur_etag != expected_etag:
                    raise BackendEpochConflictError(
                        f"CAS put_if_match ETag mismatch for '{scope}': expected {expected_etag}, got {cur_etag}"
                    )
                etag = self._write_atomic(spath, rec)
                return rec, etag
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


class S3EpochCasRecordStore:
    """Reuses Keelstate's existing s3_epoch.EpochStore / S3Client conditional PUTs (If-None-Match / If-Match)."""

    def __init__(self, epoch_store: Any) -> None:
        self._epoch_store = epoch_store
        self._client = epoch_store.client

    def get(self, scope: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        try:
            return self._epoch_store.get_owner(scope)
        except Exception as e:
            raise BackendIOError(f"S3 CAS get failed for '{scope}': {e}") from e

    def put_if_absent(self, scope: str, rec: Dict[str, Any]) -> Tuple[Dict[str, Any], str]:
        key = self._epoch_store.owner_key(scope)
        body = json.dumps(rec, indent=2, sort_keys=True).encode("utf-8")
        st, etag, rbody = self._client.request(
            "PUT", key, body=body,
            extra_headers={"If-None-Match": "*", "Content-Type": "application/json"},
        )
        if st in (409, 412):
            raise BackendEpochConflictError(f"S3 CAS If-None-Match conflict (HTTP {st}) for '{scope}'")
        if not (200 <= st < 300):
            raise BackendIOError(f"S3 CAS PUT failed (HTTP {st}): {rbody[:160]!r}")
        return rec, (etag or "").strip('"')

    def put_if_match(self, scope: str, rec: Dict[str, Any], expected_etag: str) -> Tuple[Dict[str, Any], str]:
        key = self._epoch_store.owner_key(scope)
        body = json.dumps(rec, indent=2, sort_keys=True).encode("utf-8")
        st, etag, rbody = self._client.request(
            "PUT", key, body=body,
            extra_headers={"If-Match": f'"{expected_etag}"', "Content-Type": "application/json"},
        )
        if st in (409, 412):
            raise BackendEpochConflictError(f"S3 CAS If-Match conflict (HTTP {st}) for '{scope}'")
        if not (200 <= st < 300):
            raise BackendIOError(f"S3 CAS PUT failed (HTTP {st}): {rbody[:160]!r}")
        return rec, (etag or "").strip('"')


# ---------------------------------------------------------------------------
# Wall-Clock-Free, Group-Scoped Lease Epoch Authority
# ---------------------------------------------------------------------------

class LeaseEpochAuthority:
    """Real-CAS lease authority with ZERO cross-host wall-clock dependence.

    - Supports per-host / per-group leasing via lease_group (default 'host-group-default').
    - Holder self-fences on its own time.monotonic() clock.
    - Challenger verifies expiry by observing an unchanged (ETag, lease_seq, lease_id) record
      for >= (lease_ttl_secs + takeover_margin_secs) on its OWN time.monotonic() clock.
    - Automatic unplanned takeover is OFF by default unless fence_hook is configured (or
      explicit manual_override=True is passed by an operator).
    """

    def __init__(
        self,
        store: CasRecordStore,
        policy: Optional[LeasePolicy] = None,
        *,
        lease_group: Optional[str] = None,
        fence_hook: Optional[ExternalFenceHook] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        mono_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.store = store
        self.policy = policy or LeasePolicy()
        self.lease_group = validate_zfs_component(lease_group, "lease_group") if lease_group else None
        self.fence_hook = fence_hook
        self._sleep = sleep_fn
        self._mono = mono_fn
        self.last_replaced_rec: Optional[Dict[str, Any]] = None

    def scope_for(self, dataset_or_group: str) -> str:
        """Resolve CAS record key: uses shared lease_group if configured, else dataset_or_group."""
        return self.lease_group if self.lease_group is not None else validate_zfs_component(dataset_or_group, "dataset")

    def get_owner(self, dataset_or_group: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        return self.store.get(self.scope_for(dataset_or_group))

    def _observe_unchanged_for_ttl_plus_margin(
        self,
        scope: str,
        initial_rec: Dict[str, Any],
        initial_etag: str,
    ) -> Tuple[Dict[str, Any], str]:
        """Observe CAS record on challenger's OWN monotonic clock for TTL + takeover_margin.

        Returns (rec, etag) only if the record stays unchanged for the entire window (or becomes released=True).
        Raises BackendEpochConflictError immediately if (etag, lease_seq, lease_id) advances (holder is alive).
        """
        if initial_rec.get("released") is True:
            return initial_rec, initial_etag

        holder_ttl = float(initial_rec.get("lease_ttl_secs", self.policy.lease_ttl_secs))
        if not math.isfinite(holder_ttl) or holder_ttl <= 0:
            raise BackendOpError(f"Invalid persisted holder lease_ttl_secs={holder_ttl!r} for '{scope}'")
        wait_secs = max(self.policy.lease_ttl_secs, holder_ttl) + self.policy.takeover_margin_secs
        t_start = self._mono()
        obs_seq = initial_rec.get("lease_seq")
        obs_lid = initial_rec.get("lease_id")
        obs_owner = initial_rec.get("owner")
        obs_epoch = initial_rec.get("epoch")

        while True:
            elapsed = self._mono() - t_start
            if elapsed >= wait_secs:
                break
            rem = wait_secs - elapsed
            self._sleep(min(self.policy.observe_poll_secs, rem))
            cur, cur_etag = self.store.get(scope)
            if cur is None or not cur_etag:
                raise BackendEpochConflictError(f"Lease record for '{scope}' disappeared during observation")
            same_instance = (
                cur.get("lease_id") == obs_lid
                and cur.get("owner") == obs_owner
                and cur.get("epoch") == obs_epoch
            )
            if same_instance and cur.get("released") is True:
                return cur, cur_etag
            if cur_etag != initial_etag or cur.get("lease_seq") != obs_seq or not same_instance:
                raise BackendEpochConflictError(
                    f"Lease holder '{cur.get('owner')}' (epoch={cur.get('epoch')}, seq={cur.get('lease_seq')}) "
                    f"is alive; record changed during monotonic observation window"
                )

        # Final re-read at end of observation window
        final_rec, final_etag = self.store.get(scope)
        if final_rec is None or not final_etag:
            raise BackendEpochConflictError(f"Lease record for '{scope}' vanished during observation")
        final_same_instance = (
            final_rec.get("lease_id") == obs_lid
            and final_rec.get("owner") == obs_owner
            and final_rec.get("epoch") == obs_epoch
        )
        if final_same_instance and final_rec.get("released") is True:
            return final_rec, final_etag
        if (
            not final_same_instance
            or final_etag != initial_etag
            or final_rec.get("lease_seq") != obs_seq
        ):
            raise BackendEpochConflictError(
                f"Lease holder '{final_rec.get('owner')}' renewed before observation completed"
            )
        return final_rec, final_etag

    def acquire_or_promote(
        self,
        dataset_or_group: str,
        host_id: str,
        *,
        expect_epoch: Optional[int] = None,
        promote_id: Optional[str] = None,
        is_restart: bool = False,
        wait_for_expiry: bool = False,
    ) -> Tuple[Dict[str, Any], str, LeaseState]:
        """Acquire or advance epoch + lease via real CAS with zero wall-clock comparison.

        - If an unreleased lease exists and wait_for_expiry=False: fails closed immediately.
        - If is_restart=True and owner == host_id: waits DOSE-548 settle_window_secs and re-reads CAS;
          still requires wait_for_expiry=True (or released=True) if an active lease record exists.
        - Replay of promote_id requires matching owner, released!=True, and a live CAS renew_lease.
        """
        scope = self.scope_for(dataset_or_group)
        pid = promote_id or uuid.uuid4().hex
        cur, etag = self.store.get(scope)

        # Idempotent replay ONLY via real CAS renewal of a live, unreleased, matching lease
        if cur is not None and cur.get("promote_id") == pid:
            if (cur.get("phase") or "active") != "active":
                raise BackendEpochConflictError(f"Cannot replay promote_id={pid}: '{scope}' is in phase {cur.get('phase')}")
            if cur.get("owner") != host_id or cur.get("released") is True:
                raise BackendEpochConflictError(
                    f"Cannot replay promote_id={pid} for '{scope}': owner/release state mismatch"
                )
            ls = self.renew_lease(scope, host_id, int(cur["epoch"]), pid, str(cur["lease_id"]))
            refreshed, new_etag = self.store.get(scope)
            return refreshed or cur, new_etag or (etag or ""), ls

        # DOSE-548 restart settle window
        if is_restart and cur is not None and cur.get("owner") == host_id:
            self._sleep(self.policy.settle_window_secs)
            cur, etag = self.store.get(scope)

        if cur is not None and cur.get("released") is not True:
            raise BackendEpochConflictError(
                f"Active unreleased lease (lid={cur.get('lease_id')}, seq={cur.get('lease_seq')}) "
                f"held by '{cur.get('owner')}' (epoch={cur.get('epoch')}); use unplanned_takeover or release first"
            )

        if cur is not None and cur.get("released") is True:
            released_by = cur.get("released_by") or cur.get("owner")
            if released_by != host_id:
                raise BackendEpochConflictError(
                    f"Lease '{scope}' was released by '{released_by}'; host '{host_id}' cannot acquire it. "
                    f"Only the releasing host may reacquire; another host needs a planned handover"
                )

        cur_epoch = int(cur.get("epoch", 0)) if cur is not None else 0
        if expect_epoch is not None and expect_epoch != cur_epoch:
            raise BackendEpochConflictError(
                f"Epoch mismatch for '{scope}': expected {expect_epoch}, actual {cur_epoch}"
            )

        t_start_mono = self._mono()
        lease_id = uuid.uuid4().hex[:16]
        new_rec: Dict[str, Any] = {
            "schema_version": 3,
            "scope": scope,
            "lease_group": self.lease_group,
            "epoch": cur_epoch + 1,
            "owner": host_id,
            "generation": int((cur or {}).get("generation", 0)) + 1,
            "promote_id": pid,
            "promoted_at": _now_iso(),
            "prev_owner": (cur or {}).get("owner"),
            "lease_id": lease_id,
            "lease_seq": 1,
            "lease_ttl_secs": self.policy.lease_ttl_secs,
            "released": False,
            "phase": "active",
            "handover": None,
            "datasets": list((cur or {}).get("datasets") or []),
            "heads": dict((cur or {}).get("heads") or {}),
            # Bootstrap lineage: true only while no host other than the creator has ever owned the scope.
            "bootstrap": (cur is None) or (cur.get("bootstrap") is True and (cur.get("owner") == host_id)),
            "host_pools": dict((cur or {}).get("host_pools") or {}),
            "host_parents": dict((cur or {}).get("host_parents") or {}),
        }
        if cur is not None and (cur.get("phase") or "active") in ("handover", "fencing") and cur.get("released") is not True:
            raise BackendEpochConflictError(
                f"Lease '{scope}' is in phase '{cur.get('phase')}'; resume/abort that transition instead of acquiring"
            )
        if cur is None:
            saved, new_etag = self.store.put_if_absent(scope, new_rec)
        else:
            if not etag:
                raise BackendIOError(f"Missing ETag on existing lease record for '{scope}'")
            saved, new_etag = self.store.put_if_match(scope, new_rec, etag)

        mono_deadline = t_start_mono + (self.policy.lease_ttl_secs - self.policy.safety_margin_secs)
        if self._mono() >= mono_deadline:
            raise BackendEpochConflictError(
                f"CAS acquire for '{scope}' completed after local monotonic deadline; refusing to mount RW"
            )

        self.last_replaced_rec = cur
        ls = LeaseState(
            lease_id=lease_id,
            owner=host_id,
            epoch=saved["epoch"],
            promote_id=pid,
            expires_at_utc="",  # monotonic-only; no cross-host wall-clock expiry
            ttl_secs=self.policy.lease_ttl_secs,
            monotonic_deadline=mono_deadline,
        )
        return saved, new_etag, ls

    def unplanned_takeover(
        self,
        dataset_or_group: str,
        host_id: str,
        *,
        manual_override: bool = False,
        skip_observation_after_fence: bool = False,
        promote_id: Optional[str] = None,
        operator_confirmed_old_owner_down: bool = False,
        confirmed_owner: Optional[str] = None,
        confirmed_epoch: Optional[int] = None,
        confirmed_lease_id: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], str, LeaseState]:
        """Unplanned takeover guarded by external fencing hook (OFF by default!).

        Safety rules:
        - Refuses automatic unplanned takeover unless self.fence_hook is configured OR
          explicit operator manual_override=True is supplied.
        - Observes unchanged (ETag, lease_seq) for TTL + takeover_margin on challenger's own
          monotonic clock (unless skip_observation_after_fence=True AND fence_hook succeeds).
        - Runs self.fence_hook.fence(prev_owner, scope, prev_epoch) BEFORE committing CAS.
        """
        if self.fence_hook is None and not manual_override:
            raise BackendConfigError(
                "Automatic unplanned takeover is disabled by default: configure an external "
                "fencing hook (fence_hook) or pass manual_override=True after confirming the old primary is down"
            )
        from backends.zfs_group import unplanned_takeover_fenced
        return unplanned_takeover_fenced(
            authority=self, scope_hint=dataset_or_group, host_id=host_id,
            manual_override=manual_override,
            operator_confirmed_old_owner_down=bool(operator_confirmed_old_owner_down),
            confirmed_owner=confirmed_owner, confirmed_epoch=confirmed_epoch, confirmed_lease_id=confirmed_lease_id,
            promote_id=promote_id,
        )

    def renew_lease(
        self,
        dataset_or_group: str,
        host_id: str,
        epoch: int,
        promote_id: str,
        lease_id: str,
        *,
        prev_monotonic_deadline: Optional[float] = None,
    ) -> LeaseState:
        """Renew lease via real CAS; increments lease_seq & anchors monotonic deadline BEFORE RPC."""
        scope = self.scope_for(dataset_or_group)
        t_start_mono = self._mono()
        if prev_monotonic_deadline is not None and t_start_mono >= prev_monotonic_deadline:
            raise BackendEpochConflictError(
                f"Local monotonic deadline already expired for '{scope}' before renewal started"
            )
        cur, etag = self.store.get(scope)
        if cur is None or not etag:
            raise BackendEpochConflictError(f"Lease lost for '{scope}': record missing")
        if (
            cur.get("owner") != host_id
            or int(cur.get("epoch", 0)) != int(epoch)
            or cur.get("promote_id") != promote_id
            or cur.get("lease_id") != lease_id
            or cur.get("released") is True
            or (cur.get("phase") or "active") != "active"
        ):
            raise BackendEpochConflictError(
                f"Lease fenced for '{scope}': local=({host_id}, e={epoch}, lid={lease_id}), "
                f"authoritative=({cur.get('owner')}, e={cur.get('epoch')}, lid={cur.get('lease_id')})"
            )
        updated = dict(cur)
        updated["lease_seq"] = int(cur.get("lease_seq", 0)) + 1
        updated["lease_ttl_secs"] = self.policy.lease_ttl_secs
        updated["renewed_at"] = _now_iso()
        self.store.put_if_match(scope, updated, etag)
        mono_deadline = t_start_mono + (self.policy.lease_ttl_secs - self.policy.safety_margin_secs)
        now_after = self._mono()
        if now_after >= mono_deadline or (prev_monotonic_deadline is not None and now_after >= prev_monotonic_deadline):
            raise BackendEpochConflictError(
                f"Lease renewal for '{scope}' completed after local monotonic deadline"
            )
        return LeaseState(
            lease_id=lease_id,
            owner=host_id,
            epoch=epoch,
            promote_id=promote_id,
            expires_at_utc="",
            ttl_secs=self.policy.lease_ttl_secs,
            monotonic_deadline=mono_deadline,
        )

    def release_lease(self, dataset_or_group: str, host_id: str, epoch: int, lease_id: str) -> bool:
        raise BackendConfigError(
            "Direct lease release is refused: release only through LeaseSession.release(), which fences and verifies "
            "every group dataset before publishing the lease as released"
        )

    def _release_after_session_fence(self, dataset_or_group: str, host_id: str, epoch: int, lease_id: str) -> bool:
        scope = self.scope_for(dataset_or_group)
        cur, etag = self.store.get(scope)
        if cur is None or not etag:
            return False
        if cur.get("owner") != host_id or int(cur.get("epoch", 0)) != int(epoch) or cur.get("lease_id") != lease_id:
            return False
        if (cur.get("phase") or "active") != "active":
            return False
        updated = dict(cur)
        updated["released"] = True
        updated["released_at"] = _now_iso()
        updated["released_by"] = host_id
        try:
            self.store.put_if_match(scope, updated, etag)
            return True
        except BackendEpochConflictError:
            return False


# ---------------------------------------------------------------------------
# Monotonic Self-Fencing Watchdog (Two-Thread, Group-Capable)
# ---------------------------------------------------------------------------

class ZfsLeaseWatchdog:
    """Two-thread watchdog supporting 1 dataset or a list of datasets under a shared host/group lease."""

    def __init__(
        self,
        *,
        authority: LeaseEpochAuthority,
        storage: ZfsStorageBackend,
        dataset: str,
        lease: LeaseState,
        datasets: Optional[Sequence[str]] = None,
        poll_interval_secs: Optional[float] = None,
        mono_fn: Callable[[], float] = time.monotonic,
        on_fence_failure: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.authority = authority
        self.storage = storage
        self.dataset = dataset
        self.datasets: List[str] = list(datasets) if datasets else [dataset]
        self._lease_lock = threading.Lock()
        self.lease = lease
        self.poll_interval = poll_interval_secs or min(authority.policy.renew_interval_secs / 2.0, 0.2)
        self._mono = mono_fn
        self._on_fence_failure = on_fence_failure
        self._stop = threading.Event()
        self._deadline_thread: Optional[threading.Thread] = None
        self._renew_thread: Optional[threading.Thread] = None
        self._fence_lock = threading.Lock()
        self.fenced = False
        self.fence_failed = False
        self.fence_reason: Optional[str] = None
        self.renew_count = 0

    def _current_lease(self) -> LeaseState:
        with self._lease_lock:
            return self.lease

    def _self_fence(self, reason: str, *, force_reverify: bool = False) -> bool:
        if getattr(self.storage, "witness_configured", False):
            from backends.zfs_gate import pool_gate
            with pool_gate(self.storage.pool, self.storage.runner):
                return self._self_fence_locked(reason, force_reverify=force_reverify)
        return self._self_fence_locked(reason, force_reverify=force_reverify)

    def _self_fence_locked(self, reason: str, *, force_reverify: bool = False) -> bool:
        with self._fence_lock:
            if self.fenced and not force_reverify:
                return True
            self.fence_reason = reason
            all_verified = True
            cmd_timeout = max(2.0, min(15.0, self.authority.policy.safety_margin_secs / 2.0))
            for ds_name in self.datasets:
                verified = False
                try:
                    ds_path = self.storage.dataset_path(ds_name)
                    ex_r = self.storage.runner.run(["zfs", "list", "-H", "-o", "name", ds_path], check=False, timeout=cmd_timeout)
                    if ex_r.returncode != 0 and "does not exist" in ex_r.stderr.lower():
                        verified = False  # missing dataset is not proof of fencing (fail closed)
                    else:
                        for _attempt in range(3):
                            try:
                                r_u = self.storage.runner.run(["zfs", "unmount", "-f", ds_path], check=False, timeout=cmd_timeout)
                                if r_u.returncode != 0:
                                    self.storage.runner.run(["zfs", "unmount", ds_path], check=False, timeout=cmd_timeout)
                                self.storage.runner.run(
                                    ["zfs", "set", "readonly=on", "org.keelstate:role=standby", ds_path],
                                    check=False, timeout=cmd_timeout,
                                )
                                pr = self.storage.runner.run(
                                    ["zfs", "get", "-Hp", "-o", "value", "mounted,readonly", ds_path],
                                    check=False, timeout=cmd_timeout,
                                )
                                vals = [v.strip() for v in pr.stdout.splitlines()]
                                if pr.returncode == 0 and len(vals) >= 2 and vals[0] == "no" and vals[1] == "on":
                                    verified = True
                                    break
                            except Exception:
                                pass
                            time.sleep(0.05)
                except Exception:
                    verified = False
                if not verified:
                    all_verified = False
            if all_verified:
                self.fenced = True
                self.fence_failed = False
                self._stop.set()
                return True
            self.fence_failed = True
            if self._on_fence_failure is not None:
                try:
                    self._on_fence_failure(f"Failed to verify self-fence on {self.datasets}: {reason}")
                except Exception:
                    pass
            return False

    def step_once(self) -> bool:
        if self.fenced:
            return False
        cur_ls = self._current_lease()
        if self._mono() >= cur_ls.monotonic_deadline:
            self._self_fence("monotonic_lease_deadline_expired")
            return False
        try:
            new_lease = self.authority.renew_lease(
                self.dataset,
                cur_ls.owner,
                cur_ls.epoch,
                cur_ls.promote_id,
                cur_ls.lease_id,
                prev_monotonic_deadline=cur_ls.monotonic_deadline,
            )
            with self._lease_lock:
                if self.fenced:
                    return False
                self.lease = new_lease
                self.renew_count += 1
            return True
        except BackendEpochConflictError as e:
            self._self_fence(f"epoch_fenced: {e}")
            return False
        except Exception:
            if self._mono() >= self._current_lease().monotonic_deadline:
                self._self_fence("witness_unreachable_past_deadline")
                return False
            return True

    def _deadline_loop(self) -> None:
        while not self._stop.is_set():
            try:
                if self._mono() >= self._current_lease().monotonic_deadline:
                    if self._self_fence("monotonic_lease_deadline_expired"):
                        break
            except Exception:
                pass
            self._stop.wait(timeout=self.poll_interval)

    def _renew_loop(self) -> None:
        next_renew = self._mono() + self.authority.policy.renew_interval_secs
        while not self._stop.is_set():
            try:
                now = self._mono()
                if now >= next_renew:
                    if not self.step_once():
                        break
                    next_renew = self._mono() + self.authority.policy.renew_interval_secs
            except Exception:
                pass
            self._stop.wait(timeout=self.poll_interval)

    def start(self) -> None:
        self._deadline_thread = threading.Thread(target=self._deadline_loop, daemon=True)
        self._renew_thread = threading.Thread(target=self._renew_loop, daemon=True)
        self._deadline_thread.start()
        self._renew_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._deadline_thread is not None:
            self._deadline_thread.join(timeout=timeout)
        if self._renew_thread is not None:
            self._renew_thread.join(timeout=timeout)


# ---------------------------------------------------------------------------
# Returning Old Primary Reconciliation & Zero-Copy Divergence Quarantine
# ---------------------------------------------------------------------------

def reconcile_returning_primary(
    *,
    dataset: str,
    local_host: str,
    local_storage: ZfsStorageBackend,
    auth_storage: ZfsStorageBackend,
    authority: LeaseEpochAuthority,
    auth_latest_snap_short: str,
    reverse_replicator: Optional[ZfsReplicator] = None,
    master_key: Optional[bytes] = None,
) -> Dict[str, Any]:
    if getattr(local_storage.runner, "ssh_target", None):
        raise BackendConfigError(
            "Remote reconcile_returning_primary is refused: the remote pool gate is held by a separate SSH "
            "connection whose loss would not stop the destructive sequence; run reconcile on the pool host")
    from backends.zfs_gate import pool_gate
    with pool_gate(local_storage.pool, local_storage.runner):
        return _reconcile_returning_primary_locked(
            dataset=dataset, local_host=local_host, local_storage=local_storage, auth_storage=auth_storage,
            authority=authority, auth_latest_snap_short=auth_latest_snap_short,
            reverse_replicator=reverse_replicator, master_key=master_key,
        )


def _reconcile_returning_primary_locked(
    *,
    dataset: str,
    local_host: str,
    local_storage: ZfsStorageBackend,
    auth_storage: ZfsStorageBackend,
    authority: LeaseEpochAuthority,
    auth_latest_snap_short: str,
    reverse_replicator: Optional[ZfsReplicator] = None,
    master_key: Optional[bytes] = None,
) -> Dict[str, Any]:
    """Ensure a returning old primary stays read-only, quarantines any diverged local tail
    via zero-copy (rename -> clone @common -> promote), and resyncs from authoritative primary.
    """
    auth_rec, _ = authority.get_owner(dataset)
    if auth_rec is None:
        raise BackendConfigError(f"No authoritative owner record found for '{dataset}'")
    if auth_rec.get("owner") == local_host and auth_rec.get("released") is not True:
        return {"ok": True, "action": "still_authoritative", "epoch": auth_rec["epoch"]}
    if auth_rec.get("owner") == local_host:
        raise BackendEpochConflictError(
            f"Local host '{local_host}' lease for '{dataset}' is released; cannot stay primary"
        )

    local_ds = local_storage.dataset_path(dataset)
    auth_ds = auth_storage.dataset_path(dataset)
    auth_epoch = int(auth_rec["epoch"])
    auth_owner = str(auth_rec["owner"])

    if local_storage.get_prop(local_ds, "mounted") == "yes":
        local_storage.runner.run(["zfs", "unmount", "-f", local_ds], check=False)
        local_storage.runner.run(["zfs", "unmount", local_ds], check=False)
    local_storage.runner.run(["zfs", "set", "readonly=on", "org.keelstate:role=standby", local_ds])
    if local_storage.get_prop(local_ds, "mounted") != "no" or local_storage.get_prop(local_ds, "readonly") != "on":
        raise BackendOpError(f"Failed to enforce readonly/unmounted state on returning primary '{local_ds}'")

    local_ep = local_storage.get_prop(local_ds, "org.keelstate:epoch")
    ep_tag = local_ep if local_ep.isdigit() else "0"
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    uniq = uuid.uuid4().hex[:6]
    div_snap = make_snapshot_name(local_ds, f"ks-diverged-e{ep_tag}-{ts}-{uniq}")
    local_storage.runner.run(["zfs", "snapshot", div_snap])

    local_snaps_r = local_storage.runner.run(
        ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", local_ds]
    )
    local_snaps = [l.split("\t") for l in local_snaps_r.stdout.splitlines() if "\t" in l]
    ar = auth_storage.runner.run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", auth_ds])
    auth_guid_set = {l.split("\t")[1].strip() for l in ar.stdout.splitlines() if "\t" in l}

    common_short: Optional[str] = None
    for sname, sguid in reversed(local_snaps):
        if sguid.strip() in auth_guid_set:
            common_short = sname.strip().split("@", 1)[1]
            break

    mnt = local_storage.mountpoint_for(dataset)
    quarantine_ds = f"{local_ds}-quarantine-e{ep_tag}-{ts}-{uniq}"
    local_storage.runner.run(["zfs", "rename", local_ds, quarantine_ds])
    local_storage.runner.run([
        "zfs", "set", "readonly=on", "canmount=noauto", "mountpoint=none",
        "org.keelstate:role=quarantine", quarantine_ds,
    ])
    if common_short is not None:
        local_storage.runner.run([
            "zfs", "clone",
            "-o", "readonly=on",
            "-o", "canmount=noauto",
            "-o", f"mountpoint={mnt}",
            f"{quarantine_ds}@{common_short}",
            local_ds,
        ])
        local_storage.runner.run(["zfs", "promote", local_ds])
        mode = "zero_copy_quarantine_incremental"
    else:
        mode = "quarantine_full_reseed"

    auth_enc = auth_storage.get_prop(auth_ds, "encryption")
    use_raw = (auth_enc not in ("", "-", "off"))
    rev_repl = reverse_replicator or ZfsReplicator(src_runner=auth_storage.runner, dst_runner=local_storage.runner)
    rep_res = rev_repl.replicate_snapshot(
        src_ds=auth_ds,
        dst_ds=local_ds,
        snap_short=auth_latest_snap_short,
        peer_id=local_host,
        raw=use_raw,
        dst_mountpoint=mnt,
    )

    post_rec, _ = authority.get_owner(dataset)
    if post_rec is None or int(post_rec.get("epoch", 0)) != auth_epoch or post_rec.get("owner") != auth_owner:
        raise BackendEpochConflictError(
            f"Authoritative owner changed during quarantine reconciliation for '{dataset}' "
            f"(was {auth_owner}@e{auth_epoch}, now {post_rec})"
        )

    local_storage.runner.run([
        "zfs", "set",
        "readonly=on",
        "canmount=noauto",
        f"org.keelstate:epoch={auth_epoch}",
        f"org.keelstate:owner={auth_owner}",
        "org.keelstate:role=standby",
        local_ds,
    ])
    return {
        "ok": True,
        "action": "quarantined_and_resynced",
        "mode": mode,
        "quarantine_dataset": quarantine_ds,
        "common_snapshot": common_short,
        "authoritative_epoch": auth_epoch,
        "authoritative_owner": auth_owner,
        "readonly": True,
        "mounted": False,
        "replication": rep_res,
    }

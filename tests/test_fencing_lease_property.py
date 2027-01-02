#!/usr/bin/env python3
"""Randomized model-based property tests (fixed seeds, local fakes) for:

1. S3 epoch CAS fencing (lib/s3_epoch.py::EpochStore)
2. ZFS lease / takeover / watchdog logic (lib/backends/zfs_lease.py, lib/backends/zfs_group.py)
3. Privileged ZFS mountpoint claim helper (lib/backends/zfs_claim_helper.py)

Covers crashes between steps, ambiguous PUT timeouts, stale writers, concurrent promoters,
TOCTOU owner swaps, and monotonic clock skew — all in-process with zero external network or ZFS calls.
"""
from __future__ import annotations

import errno
import hashlib
import io
import json
import os
import random
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import s3_epoch  # noqa: E402
from backends.base import (  # noqa: E402
    BackendConfigError,
    BackendEpochConflictError,
    BackendIOError,
    BackendOpError,
    LeaseState,
)
from backends import zfs_claim_helper  # noqa: E402
from backends.zfs_lease import (  # noqa: E402
    FileCasRecordStore,
    LeaseEpochAuthority,
    LeasePolicy,
    S3EpochCasRecordStore,
    ZfsLeaseWatchdog,
)


# ===========================================================================
# Local Fake S3 CAS Client with Deterministic Fault Injection
# ===========================================================================

class FaultInjectingS3CasClient:
    """In-memory S3 CAS client supporting real If-None-Match / If-Match and scripted faults."""

    def __init__(self) -> None:
        self.endpoint = "http://127.0.0.1:0"
        self.bucket = "fake-bucket"
        self.objects: Dict[str, Tuple[bytes, str]] = {}
        self.lock = threading.Lock()
        self.fault_queue: List[Tuple[str, str]] = []  # list of (method, fault_kind)
        self.put_seq = 0
        self.on_before_put: Optional[Callable[[str], None]] = None

    def queue_fault(self, method: str, kind: str) -> None:
        self.fault_queue.append((method, kind))

    def _pop_fault(self, method: str) -> Optional[str]:
        with self.lock:
            for idx, (m, k) in enumerate(self.fault_queue):
                if m == method:
                    self.fault_queue.pop(idx)
                    return k
        return None

    def request(
        self,
        method: str,
        key: str,
        body: bytes = b"",
        extra_headers: Optional[Dict[str, str]] = None,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
    ) -> Tuple[int, Optional[str], bytes]:
        headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
        fault = self._pop_fault(method)

        if method == "GET":
            if fault == "timeout":
                raise s3_epoch.S3RemoteTimeoutError("Injected GET timeout")
            if fault == "503":
                return 503, None, b"ServiceUnavailable"
            with self.lock:
                item = self.objects.get(key)
            if item is None:
                return 404, None, b"NoSuchKey"
            data, etag = item
            return 200, f'"{etag}"', data

        if method == "DELETE":
            with self.lock:
                self.objects.pop(key, None)
            return 204, None, b""

        if method == "PUT":
            if self.on_before_put is not None:
                cb = self.on_before_put
                self.on_before_put = None
                cb(key)
            if fault == "timeout_before_commit":
                raise s3_epoch.S3RemoteTimeoutError("Injected PUT timeout before commit")
            if fault == "503_before_commit":
                return 503, None, b"ServiceUnavailable"

            if_none_match = headers.get("if-none-match")
            if_match = headers.get("if-match")
            with self.lock:
                cur = self.objects.get(key)
                if if_none_match == "*" and cur is not None:
                    return 412, None, b"PreconditionFailed"
                if if_match is not None:
                    want = if_match.strip('"')
                    if cur is None or cur[1] != want:
                        return 412, None, b"PreconditionFailed"
                self.put_seq += 1
                etag = hashlib.sha256(body + f":{self.put_seq}".encode()).hexdigest()[:32]
                self.objects[key] = (body, etag)

            # Faults AFTER commit (server persisted write, client did not get 200)
            if fault == "timeout_after_commit":
                raise s3_epoch.S3RemoteTimeoutError("Injected PUT timeout after commit")
            if fault == "503_after_commit":
                return 503, None, b"ServiceUnavailable"
            return 200, f'"{etag}"', b""

        raise AssertionError(f"Unexpected method {method}")


# ===========================================================================
# Suite 1: Randomized Model-Based Property Tests for S3 Epoch CAS Fencing
# ===========================================================================

class TestS3EpochPropertyModel(unittest.TestCase):
    HOSTS = ("host-a", "host-b", "host-c", "host-d")

    def _run_seed(self, seed: int, steps: int = 80) -> None:
        rng = random.Random(seed)
        client = FaultInjectingS3CasClient()
        store = s3_epoch.EpochStore(client, base_prefix="prop-test")
        ds = f"ds-{seed}"

        # Reference model state
        auth_rec: Optional[Dict[str, Any]] = None
        auth_etag: Optional[str] = None
        committed_epochs: Dict[int, Tuple[str, str]] = {}  # epoch -> (owner, promote_id)
        # Each host's last known local view: (epoch, etag, rec, pending_pid)
        views: Dict[str, Dict[str, Any]] = {
            h: {"epoch": 0, "etag": None, "rec": None, "pending_pid": None} for h in self.HOSTS
        }
        pid_counter = 0

        def next_pid(host: str) -> str:
            nonlocal pid_counter
            pid_counter += 1
            return f"pid-{seed}-{host}-{pid_counter}"

        def sync_model_and_check(context: str) -> None:
            nonlocal auth_rec, auth_etag
            real_rec, real_etag = store.get_owner(ds)
            if auth_rec is None:
                if real_rec is not None:
                    auth_rec, auth_etag = real_rec, real_etag
            else:
                self.assertIsNotNone(real_rec, f"seed={seed} {context}: owner record disappeared")
                auth_rec, auth_etag = real_rec, real_etag

            if auth_rec is not None:
                ep = int(auth_rec["epoch"])
                owner = auth_rec["owner"]
                pid = auth_rec["promote_id"]
                self.assertGreaterEqual(ep, 1, f"seed={seed} {context}: invalid epoch")
                if ep in committed_epochs:
                    # Same epoch can only belong to the same (owner, promote_id) unless rolled back & re-promoted
                    pass
                else:
                    committed_epochs[ep] = (owner, pid)

        with mock.patch.object(s3_epoch.time, "sleep", return_value=None):
            for step in range(steps):
                op = rng.choices(
                    [
                        "promote",
                        "promote_crash_replay",
                        "promote_wrong_owner_replay",
                        "concurrent_promote",
                        "flush_active",
                        "flush_stale",
                        "pw_verifier",
                        "rollback",
                    ],
                    weights=[22, 16, 8, 12, 16, 14, 6, 6],
                    k=1,
                )[0]
                host = rng.choice(self.HOSTS)
                cur_rec, cur_etag = store.get_owner(ds)
                cur_epoch = int(cur_rec["epoch"]) if cur_rec else 0

                if op == "promote":
                    pid = next_pid(host)
                    use_expect = rng.choice([True, False])
                    expect = cur_epoch if (use_expect and rng.random() < 0.75) else (
                        max(0, cur_epoch - 1) if use_expect else None
                    )
                    min_new = cur_epoch + rng.choice([0, 1, 2]) if rng.random() < 0.25 else None
                    extra = {"tag": f"s{step}"} if rng.random() < 0.3 else None
                    if expect is not None and expect != cur_epoch:
                        with self.assertRaises(s3_epoch.EpochConflictError):
                            store.promote_epoch(ds, host, expect_epoch=expect, promote_id=pid)
                    else:
                        new_rec, new_etag = store.promote_epoch(
                            ds, host, expect_epoch=expect, promote_id=pid,
                            extra_fields=extra, min_new_epoch=min_new,
                        )
                        expected_ep = max(cur_epoch + 1, int(min_new or 0))
                        self.assertEqual(new_rec["epoch"], expected_ep)
                        self.assertEqual(new_rec["owner"], host)
                        self.assertEqual(new_rec["promote_id"], pid)
                        self.assertNotIn("flush_id", new_rec)
                        if cur_rec is not None:
                            self.assertEqual(new_rec["generation"], int(cur_rec["generation"]) + 1)
                            if "pw_verifier" in cur_rec:
                                self.assertEqual(new_rec["pw_verifier"], cur_rec["pw_verifier"])
                        views[host] = {"epoch": new_rec["epoch"], "etag": new_etag, "rec": new_rec, "pending_pid": pid}

                elif op == "promote_crash_replay":
                    pid = next_pid(host)
                    fault = rng.choice(["timeout_after_commit", "timeout_before_commit", "503_after_commit", "503_before_commit"])
                    client.queue_fault("PUT", fault)
                    if rng.random() < 0.4:
                        client.queue_fault("GET", "timeout")
                    # May either recover inside promote_epoch or raise S3RemoteTimeoutError
                    try:
                        rec1, etag1 = store.promote_epoch(ds, host, expect_epoch=cur_epoch, promote_id=pid)
                        self.assertEqual(rec1["owner"], host)
                        self.assertEqual(rec1["promote_id"], pid)
                        self.assertEqual(rec1["epoch"], cur_epoch + 1)
                        views[host] = {"epoch": rec1["epoch"], "etag": etag1, "rec": rec1, "pending_pid": pid}
                    except s3_epoch.S3RemoteTimeoutError:
                        pass
                    # Idempotent replay with same promote_id MUST converge to exact epoch cur_epoch + 1 (never double-advance!)
                    rec2, etag2 = store.promote_epoch(ds, host, expect_epoch=cur_epoch, promote_id=pid)
                    self.assertEqual(rec2["owner"], host)
                    self.assertEqual(rec2["promote_id"], pid)
                    self.assertEqual(rec2["epoch"], cur_epoch + 1)
                    views[host] = {"epoch": rec2["epoch"], "etag": etag2, "rec": rec2, "pending_pid": pid}

                elif op == "promote_wrong_owner_replay":
                    if cur_rec is not None:
                        other = rng.choice([h for h in self.HOSTS if h != cur_rec["owner"]])
                        with self.assertRaises(s3_epoch.EpochConflictError):
                            store.promote_epoch(ds, other, promote_id=cur_rec["promote_id"])

                elif op == "concurrent_promote":
                    racers = rng.sample(self.HOSTS, k=rng.randint(2, len(self.HOSTS)))
                    barrier = threading.Barrier(len(racers))
                    winners: List[Tuple[str, Dict[str, Any], Optional[str]]] = []
                    conflicts = 0
                    lock = threading.Lock()

                    def _race(h: str, rpid: str) -> None:
                        nonlocal conflicts
                        barrier.wait()
                        try:
                            r, e = store.promote_epoch(ds, h, expect_epoch=cur_epoch, promote_id=rpid)
                            with lock:
                                winners.append((h, r, e))
                        except s3_epoch.EpochConflictError:
                            with lock:
                                conflicts += 1

                    threads = [threading.Thread(target=_race, args=(h, next_pid(h))) for h in racers]
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join(timeout=5)
                        self.assertFalse(t.is_alive())
                    self.assertEqual(len(winners), 1, f"seed={seed} step={step}: expected exactly 1 winner, got {len(winners)}")
                    self.assertEqual(conflicts, len(racers) - 1)
                    wh, wr, we = winners[0]
                    self.assertEqual(wr["epoch"], cur_epoch + 1)
                    views[wh] = {"epoch": wr["epoch"], "etag": we, "rec": wr, "pending_pid": wr["promote_id"]}

                elif op == "flush_active":
                    if cur_rec is not None:
                        active_host = cur_rec["owner"]
                        active_ep = int(cur_rec["epoch"])
                        prev_gen = int(cur_rec["generation"])
                        use_initial = rng.choice([True, False])
                        # Optionally simulate a benign concurrent ETag move on initial_owner
                        init_arg = (cur_rec, "stale-etag-000") if (use_initial and rng.random() < 0.4) else (
                            (cur_rec, cur_etag) if use_initial else None
                        )
                        if rng.random() < 0.35:
                            client.queue_fault("PUT", rng.choice(["timeout_after_commit", "503_after_commit", "503_before_commit"]))
                        flushed = store.record_flush(ds, active_host, active_ep, initial_owner=init_arg)
                        self.assertEqual(flushed["owner"], active_host)
                        self.assertEqual(int(flushed["epoch"]), active_ep)
                        self.assertEqual(int(flushed["generation"]), prev_gen + 1)
                        self.assertTrue(flushed.get("flush_id"))

                elif op == "flush_stale":
                    if cur_rec is None:
                        with self.assertRaises(s3_epoch.EpochConflictError):
                            store.record_flush(ds, host, 1)
                    else:
                        # Either wrong host at current epoch, or current host at stale epoch
                        if rng.random() < 0.5:
                            stale_host = rng.choice([h for h in self.HOSTS if h != cur_rec["owner"]])
                            stale_ep = cur_epoch
                        else:
                            stale_host = cur_rec["owner"]
                            stale_ep = max(0, cur_epoch - rng.randint(1, 3))
                        before_raw = client.objects[store.owner_key(ds)]
                        with self.assertRaises(s3_epoch.EpochConflictError):
                            store.record_flush(ds, stale_host, stale_ep)
                        self.assertEqual(client.objects[store.owner_key(ds)], before_raw)

                elif op == "pw_verifier":
                    if cur_rec is not None:
                        if rng.random() < 0.5:
                            # Active writer updates verifier
                            res = store.update_password_verifier(
                                ds, cur_rec["owner"], cur_epoch, f"salt-{step}", f"ver-{step}"
                            )
                            self.assertIsNotNone(res)
                            self.assertEqual(res["pw_verifier"], f"ver-{step}")
                        else:
                            # Stale writer MUST be rejected (returns None, does not mutate)
                            other = rng.choice([h for h in self.HOSTS if h != cur_rec["owner"]])
                            before_raw = client.objects[store.owner_key(ds)]
                            res = store.update_password_verifier(ds, other, cur_epoch, "bad-salt", "bad-ver")
                            self.assertIsNone(res)
                            self.assertEqual(client.objects[store.owner_key(ds)], before_raw)

                elif op == "rollback":
                    if cur_rec is not None:
                        # Stale rollback with wrong ETag MUST fail and never overwrite
                        before_raw = client.objects[store.owner_key(ds)]
                        ok = store.rollback_epoch(ds, "wrong-etag-xyz", {"epoch": 1, "owner": "stale"})
                        self.assertFalse(ok)
                        self.assertEqual(client.objects[store.owner_key(ds)], before_raw)

                sync_model_and_check(f"step={step} op={op}")

    def test_randomized_s3_epoch_model_10_seeds(self) -> None:
        for seed in (10801, 10802, 10803, 10804, 10805, 10806, 10807, 10808, 10809, 10810):
            with self.subTest(seed=seed):
                self._run_seed(seed, steps=80)

    def test_promote_fences_in_flight_flush_on_concurrent_race(self) -> None:
        """If a promoter commits between a writer's GET and PUT in record_flush, flush MUST be fenced."""
        client = FaultInjectingS3CasClient()
        store = s3_epoch.EpochStore(client, base_prefix="race")
        rec1, etag1 = store.promote_epoch("bot-x", "host-a", expect_epoch=0, promote_id="p1")

        # Hook right before host-a's flush PUT: host-b promotes to epoch 2!
        def _interleave(_key: str) -> None:
            store.promote_epoch("bot-x", "host-b", expect_epoch=1, promote_id="p2")

        client.on_before_put = _interleave
        with mock.patch.object(s3_epoch.time, "sleep", return_value=None):
            with self.assertRaises(s3_epoch.EpochConflictError):
                store.record_flush("bot-x", "host-a", 1, initial_owner=(rec1, etag1))
        final_rec, _ = store.get_owner("bot-x")
        self.assertEqual(final_rec["epoch"], 2)
        self.assertEqual(final_rec["owner"], "host-b")


# ===========================================================================
# Local Fake CAS Store, Fence Hook, and ZFS Runner for Suite 2
# ===========================================================================

class InMemoryCasStore:
    """Thread-safe CasRecordStore with real ETag CAS and optional fault / latency hooks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: Dict[str, Tuple[Dict[str, Any], str]] = {}
        self.partitioned = False
        self.put_seq = 0
        self.on_put_hook: Optional[Callable[[str], None]] = None
        self.on_get_hook: Optional[Callable[[str], None]] = None

    def get(self, scope: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        if self.on_get_hook is not None:
            self.on_get_hook(scope)
        if self.partitioned:
            raise BackendIOError("Simulated partition")
        with self._lock:
            item = self._records.get(scope)
            if item is None:
                return None, None
            return json.loads(json.dumps(item[0])), item[1]

    def put_if_absent(self, scope: str, rec: Dict[str, Any]) -> Tuple[Dict[str, Any], str]:
        if self.on_put_hook is not None:
            self.on_put_hook(scope)
        if self.partitioned:
            raise BackendIOError("Simulated partition")
        with self._lock:
            if scope in self._records:
                raise BackendEpochConflictError(f"put_if_absent conflict for '{scope}'")
            self.put_seq += 1
            raw = json.dumps(rec, sort_keys=True).encode("utf-8")
            etag = hashlib.sha256(raw + f":{self.put_seq}".encode()).hexdigest()[:32]
            saved = json.loads(raw.decode("utf-8"))
            self._records[scope] = (saved, etag)
            return json.loads(json.dumps(saved)), etag

    def put_if_match(self, scope: str, rec: Dict[str, Any], expected_etag: str) -> Tuple[Dict[str, Any], str]:
        if self.on_put_hook is not None:
            self.on_put_hook(scope)
        if self.partitioned:
            raise BackendIOError("Simulated partition")
        with self._lock:
            cur = self._records.get(scope)
            if cur is None or cur[1] != expected_etag:
                raise BackendEpochConflictError(f"put_if_match conflict for '{scope}'")
            self.put_seq += 1
            raw = json.dumps(rec, sort_keys=True).encode("utf-8")
            etag = hashlib.sha256(raw + f":{self.put_seq}".encode()).hexdigest()[:32]
            saved = json.loads(raw.decode("utf-8"))
            self._records[scope] = (saved, etag)
            return json.loads(json.dumps(saved)), etag


class FakeFenceHook:
    def __init__(self, *, should_succeed: bool = True, advance_clock: Optional[Callable[[float], None]] = None, delay: float = 0.0) -> None:
        self.name = "fake-stonith"
        self.should_succeed = should_succeed
        self.advance_clock = advance_clock
        self.delay = delay
        self.fenced_hosts: List[Tuple[str, str, int]] = []

    def fence(self, target_host: str, lease_scope: str, epoch: int) -> bool:
        if self.advance_clock is not None and self.delay > 0:
            self.advance_clock(self.delay)
        if not self.should_succeed:
            return False
        self.fenced_hosts.append((target_host, lease_scope, epoch))
        return True


class FakeZfsRunner:
    """In-memory fake ZFS CLI runner for ZfsLeaseWatchdog property tests."""

    def __init__(self, datasets: List[str], *, fail_unmount_for: Optional[str] = None, missing_ds: Optional[str] = None) -> None:
        self.state: Dict[str, Dict[str, str]] = {
            ds: {"mounted": "yes", "readonly": "off", "role": "primary"} for ds in datasets
        }
        self.fail_unmount_for = fail_unmount_for
        self.missing_ds = missing_ds
        self.commands: List[List[str]] = []

    def run(self, argv: List[str], check: bool = True, timeout: Optional[float] = None) -> subprocess.CompletedProcess:
        self.commands.append(list(argv))
        ds = argv[-1]
        if ds == self.missing_ds:
            return subprocess.CompletedProcess(argv, 1, "", f"cannot open '{ds}': dataset does not exist")
        if argv[:2] == ["zfs", "list"]:
            if ds in self.state:
                return subprocess.CompletedProcess(argv, 0, f"{ds}\n", "")
            return subprocess.CompletedProcess(argv, 1, "", f"cannot open '{ds}': dataset does not exist")
        if argv[:2] == ["zfs", "unmount"]:
            if ds == self.fail_unmount_for:
                return subprocess.CompletedProcess(argv, 1, "", "dataset is busy")
            self.state[ds]["mounted"] = "no"
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "set"]:
            for tok in argv[2:-1]:
                if tok == "readonly=on":
                    self.state[ds]["readonly"] = "on"
                elif tok == "org.keelstate:role=standby":
                    self.state[ds]["role"] = "standby"
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "get"]:
            st = self.state[ds]
            return subprocess.CompletedProcess(argv, 0, f"{st['mounted']}\n{st['readonly']}\n", "")
        return subprocess.CompletedProcess(argv, 0, "", "")


class FakeZfsStorage:
    def __init__(self, pool: str, datasets: List[str], runner: FakeZfsRunner) -> None:
        self.pool = pool
        self.runner = runner
        self.witness_configured = False
        self._datasets = datasets

    def dataset_path(self, name: str) -> str:
        return f"{self.pool}/{name}"


# ===========================================================================
# Suite 2: Randomized Model-Based Property Tests for ZFS Leases & Takeover
# ===========================================================================

class TestZfsLeasePropertyModel(unittest.TestCase):
    HOSTS = ("node-0", "node-1", "node-2", "node-3")

    def _run_seed(self, seed: int, steps: int = 75) -> None:
        rng = random.Random(seed)
        store = InMemoryCasStore()
        policy = LeasePolicy(
            lease_ttl_secs=10.0,
            renew_interval_secs=3.0,
            safety_margin_secs=2.0,
            takeover_margin_secs=2.0,
            observe_poll_secs=1.0,
            settle_window_secs=1.0,
        )
        scope = f"grp-{seed}"

        # Independent per-host monotonic clocks (simulating arbitrary skew/drift!)
        clocks: Dict[str, float] = {h: 1000.0 + rng.uniform(0.0, 500.0) for h in self.HOSTS}

        def make_auth(h: str, fence_hook: Optional[FakeFenceHook] = None) -> LeaseEpochAuthority:
            def _mono() -> float:
                return clocks[h]

            def _sleep(dt: float) -> None:
                clocks[h] += max(0.0, dt)

            return LeaseEpochAuthority(
                store, policy, lease_group=scope, fence_hook=fence_hook, mono_fn=_mono, sleep_fn=_sleep,
            )

        # Model state per host: last LeaseState held by host (may be stale!)
        held: Dict[str, Optional[LeaseState]] = {h: None for h in self.HOSTS}
        max_epoch = 0
        max_gen = 0

        def check_invariants(ctx: str) -> None:
            nonlocal max_epoch, max_gen
            rec, _ = store.get(scope)
            if rec is None:
                return
            ep = int(rec["epoch"])
            gen = int(rec.get("generation", 0))
            self.assertGreaterEqual(ep, max_epoch, f"seed={seed} {ctx}: epoch regressed {ep} < {max_epoch}")
            self.assertGreaterEqual(gen, max_gen, f"seed={seed} {ctx}: generation regressed {gen} < {max_gen}")
            max_epoch = ep
            max_gen = gen
            # At most one host's currently-valid LeaseState matches the authoritative active record
            if rec.get("released") is not True and (rec.get("phase") or "active") == "active":
                matching = [
                    h for h, ls in held.items()
                    if ls is not None
                    and ls.owner == rec["owner"]
                    and ls.epoch == ep
                    and ls.lease_id == rec["lease_id"]
                ]
                self.assertLessEqual(len(matching), 1, f"seed={seed} {ctx}: multiple active holders {matching}")

        for step in range(steps):
            # Advance each host's monotonic clock by an independent random delta (zero cross-host wall clock)
            for h in self.HOSTS:
                clocks[h] += rng.uniform(0.0, 2.5)

            cur, _ = store.get(scope)
            op = rng.choices(
                [
                    "acquire",
                    "renew",
                    "release",
                    "takeover_hook",
                    "takeover_manual_observe",
                    "takeover_crash_and_resume",
                    "concurrent_race",
                    "slow_cas_deadline",
                ],
                weights=[18, 22, 14, 14, 12, 8, 6, 6],
                k=1,
            )[0]
            h = rng.choice(self.HOSTS)

            if op == "acquire":
                auth = make_auth(h)
                is_restart = rng.choice([True, False])
                if cur is None:
                    rec, _, ls = auth.acquire_or_promote(scope, h, expect_epoch=0, is_restart=is_restart)
                    self.assertEqual(rec["epoch"], 1)
                    self.assertGreater(ls.monotonic_deadline, clocks[h])
                    held[h] = ls
                elif cur.get("released") is True and (cur.get("released_by") or cur.get("owner")) == h:
                    prev_ep = int(cur["epoch"])
                    rec, _, ls = auth.acquire_or_promote(scope, h, expect_epoch=prev_ep, is_restart=is_restart)
                    self.assertEqual(rec["epoch"], prev_ep + 1)
                    self.assertGreater(ls.monotonic_deadline, clocks[h])
                    held[h] = ls
                else:
                    # Either active unreleased lease, non-active phase, or released by another host -> MUST fail!
                    with self.assertRaises(BackendEpochConflictError):
                        auth.acquire_or_promote(scope, h, is_restart=is_restart)

            elif op == "renew":
                auth = make_auth(h)
                ls = held[h]
                if ls is None:
                    continue
                is_authoritative = (
                    cur is not None
                    and cur.get("released") is not True
                    and (cur.get("phase") or "active") == "active"
                    and cur.get("owner") == h
                    and int(cur.get("epoch", 0)) == ls.epoch
                    and cur.get("lease_id") == ls.lease_id
                )
                expired_local = clocks[h] >= ls.monotonic_deadline
                if is_authoritative and not expired_local:
                    new_ls = auth.renew_lease(
                        scope, h, ls.epoch, ls.promote_id, ls.lease_id,
                        prev_monotonic_deadline=ls.monotonic_deadline,
                    )
                    self.assertGreater(new_ls.monotonic_deadline, clocks[h])
                    held[h] = new_ls
                else:
                    with self.assertRaises(BackendEpochConflictError):
                        auth.renew_lease(
                            scope, h, ls.epoch, ls.promote_id, ls.lease_id,
                            prev_monotonic_deadline=ls.monotonic_deadline,
                        )

            elif op == "release":
                auth = make_auth(h)
                ls = held[h]
                if ls is None:
                    continue
                is_authoritative = (
                    cur is not None
                    and cur.get("released") is not True
                    and (cur.get("phase") or "active") == "active"
                    and cur.get("owner") == h
                    and int(cur.get("epoch", 0)) == ls.epoch
                    and cur.get("lease_id") == ls.lease_id
                )
                ok = auth._release_after_session_fence(scope, h, ls.epoch, ls.lease_id)
                if is_authoritative:
                    self.assertTrue(ok)
                    held[h] = None
                else:
                    self.assertFalse(ok)

            elif op == "takeover_hook":
                if cur is None or cur.get("released") is True or (cur.get("phase") or "active") != "active":
                    continue
                old_owner = cur["owner"]
                challenger = rng.choice([x for x in self.HOSTS if x != old_owner])
                prev_ep = int(cur["epoch"])
                hook = FakeFenceHook(should_succeed=True)
                auth = make_auth(challenger, fence_hook=hook)
                rec, _, ls = auth.unplanned_takeover(scope, challenger)
                self.assertEqual(rec["owner"], challenger)
                self.assertEqual(rec["epoch"], prev_ep + 1)
                self.assertEqual(rec["phase"], "active")
                self.assertGreater(ls.monotonic_deadline, clocks[challenger])
                self.assertEqual(hook.fenced_hosts, [(old_owner, scope, prev_ep)])
                held[challenger] = ls

            elif op == "takeover_manual_observe":
                if cur is None or cur.get("released") is True or (cur.get("phase") or "active") != "active":
                    continue
                old_owner = cur["owner"]
                challenger = rng.choice([x for x in self.HOSTS if x != old_owner])
                prev_ep = int(cur["epoch"])
                prev_lid = cur["lease_id"]
                auth = make_auth(challenger)
                t0 = clocks[challenger]
                rec, _, ls = auth.unplanned_takeover(
                    scope, challenger,
                    manual_override=True,
                    operator_confirmed_old_owner_down=True,
                    confirmed_owner=old_owner,
                    confirmed_epoch=prev_ep,
                    confirmed_lease_id=prev_lid,
                )
                self.assertGreaterEqual(clocks[challenger] - t0, policy.lease_ttl_secs + policy.takeover_margin_secs)
                self.assertEqual(rec["owner"], challenger)
                self.assertEqual(rec["epoch"], prev_ep + 1)
                self.assertGreater(ls.monotonic_deadline, clocks[challenger])
                held[challenger] = ls

            elif op == "takeover_crash_and_resume":
                # Simulate crash between PHASE_FENCING CAS and PHASE_ACTIVE CAS (hook fails first time)
                if cur is None or cur.get("released") is True or (cur.get("phase") or "active") != "active":
                    continue
                old_owner = cur["owner"]
                challenger = rng.choice([x for x in self.HOSTS if x != old_owner])
                other = rng.choice([x for x in self.HOSTS if x not in (old_owner, challenger)])
                prev_ep = int(cur["epoch"])

                failing_hook = FakeFenceHook(should_succeed=False)
                auth_fail = make_auth(challenger, fence_hook=failing_hook)
                with self.assertRaises(BackendOpError):
                    auth_fail.unplanned_takeover(scope, challenger)

                mid, _ = store.get(scope)
                self.assertEqual(mid["phase"], "fencing")
                self.assertEqual(mid["owner"], challenger)
                self.assertEqual(mid["epoch"], prev_ep + 1)

                # Old owner CANNOT renew while in fencing phase
                old_ls = held[old_owner]
                if old_ls is not None:
                    with self.assertRaises(BackendEpochConflictError):
                        make_auth(old_owner).renew_lease(scope, old_owner, old_ls.epoch, old_ls.promote_id, old_ls.lease_id)

                # Competing challenger CANNOT steal the fencing transition
                with self.assertRaises(BackendEpochConflictError):
                    make_auth(other, fence_hook=FakeFenceHook(should_succeed=True)).unplanned_takeover(scope, other)

                # Original challenger resumes and completes fencing -> active
                ok_hook = FakeFenceHook(should_succeed=True)
                rec, _, ls = make_auth(challenger, fence_hook=ok_hook).unplanned_takeover(scope, challenger)
                self.assertEqual(rec["phase"], "active")
                self.assertEqual(rec["owner"], challenger)
                self.assertEqual(rec["epoch"], prev_ep + 1)
                self.assertGreater(ls.monotonic_deadline, clocks[challenger])
                held[challenger] = ls

            elif op == "concurrent_race":
                if cur is None or cur.get("released") is not True and (cur.get("phase") or "active") == "active":
                    if cur is not None:
                        # Race 3 challengers on the SAME snapshot (barrier on first get -> true CAS contention!)
                        challengers = [x for x in self.HOSTS if x != cur["owner"]]
                        get_barrier = threading.Barrier(len(challengers))
                        first_get_done = set()
                        glock = threading.Lock()
                        winners: List[Tuple[str, int]] = []
                        conflicts = 0
                        rlock = threading.Lock()

                        def _sync_first_get(_sc: str) -> None:
                            tid = threading.get_ident()
                            with glock:
                                if tid in first_get_done:
                                    return
                                first_get_done.add(tid)
                            get_barrier.wait(timeout=5)

                        def _race_to(ch: str) -> None:
                            nonlocal conflicts
                            try:
                                r, _, l = make_auth(ch, fence_hook=FakeFenceHook(should_succeed=True)).unplanned_takeover(scope, ch)
                                with rlock:
                                    winners.append((ch, int(r["epoch"])))
                                    held[ch] = l
                            except BackendEpochConflictError:
                                with rlock:
                                    conflicts += 1

                        store.on_put_hook = _sync_first_get
                        try:
                            ts = [threading.Thread(target=_race_to, args=(c,)) for c in challengers]
                            for t in ts:
                                t.start()
                            for t in ts:
                                t.join(timeout=5)
                                self.assertFalse(t.is_alive())
                        finally:
                            store.on_put_hook = None
                        self.assertEqual(len(winners), 1, f"expected 1 CAS winner on same snapshot, got {winners}")
                        self.assertEqual(conflicts, len(challengers) - 1)

            elif op == "slow_cas_deadline":
                # Slow CAS PUT that exceeds (TTL - safety_margin) MUST refuse to return a live LeaseState
                if cur is not None and cur.get("released") is not True and (cur.get("phase") or "active") == "active":
                    old_owner = cur["owner"]
                    challenger = rng.choice([x for x in self.HOSTS if x != old_owner])
                    hook = FakeFenceHook(should_succeed=True)
                    auth = make_auth(challenger, fence_hook=hook)
                    # Stall the second PUT (fencing -> active) past TTL - safety_margin
                    puts = [0]

                    def _slow_put(_sc: str) -> None:
                        puts[0] += 1
                        if puts[0] == 2:
                            clocks[challenger] += (policy.lease_ttl_secs - policy.safety_margin_secs) + 0.5

                    store.on_put_hook = _slow_put
                    try:
                        with self.assertRaises(BackendEpochConflictError):
                            auth.unplanned_takeover(scope, challenger)
                    finally:
                        store.on_put_hook = None

            check_invariants(f"step={step} op={op}")

    def test_randomized_zfs_lease_model_10_seeds(self) -> None:
        for seed in (20801, 20802, 20803, 20804, 20805, 20806, 20807, 20808, 20809, 20810):
            with self.subTest(seed=seed):
                self._run_seed(seed, steps=75)

    def test_observation_rejects_foreign_takeover_and_release_at_final_read(self) -> None:
        """Regression test: if another host takes over AND releases right before final observation read,
        _observe_unchanged_for_ttl_plus_margin MUST reject it instead of treating it as the original release.
        """
        store = InMemoryCasStore()
        policy = LeasePolicy(lease_ttl_secs=4.0, renew_interval_secs=1.0, safety_margin_secs=1.0, takeover_margin_secs=1.0, observe_poll_secs=1.0)
        mono = [100.0]
        auth_a = LeaseEpochAuthority(store, policy, lease_group="grp-obs", mono_fn=lambda: mono[0], sleep_fn=lambda dt: mono.__setitem__(0, mono[0] + dt))
        rec1, etag1, _ = auth_a.acquire_or_promote("grp-obs", "host-a", expect_epoch=0)

        # Challenger B observes; right before the final get() after loop exits, host-c takes over & releases!
        gets = [0]
        injected = [False]

        def _swap_at_final_get(_scope: str) -> None:
            gets[0] += 1
            if not injected[0] and mono[0] >= 100.0 + 5.0:
                injected[0] = True
                # Mutate store directly to simulate host-c having taken over (epoch 2) and released
                cur_rec, cur_etag = store._records["grp-obs"]
                new_rec = dict(cur_rec)
                new_rec["owner"] = "host-c"
                new_rec["epoch"] = 2
                new_rec["lease_id"] = "foreign-lid-999"
                new_rec["released"] = True
                new_rec["released_by"] = "host-c"
                store._records["grp-obs"] = (new_rec, "foreign-etag-999")

        store.on_get_hook = _swap_at_final_get
        auth_b = LeaseEpochAuthority(store, policy, lease_group="grp-obs", mono_fn=lambda: mono[0], sleep_fn=lambda dt: mono.__setitem__(0, mono[0] + dt))
        with self.assertRaises(BackendEpochConflictError):
            auth_b._observe_unchanged_for_ttl_plus_margin("grp-obs", rec1, etag1)
        self.assertTrue(injected[0])

    def test_unplanned_takeover_slow_fence_hook_anchors_deadline_at_active_cas(self) -> None:
        """A fence hook that takes longer than TTL - safety_margin must NOT cause an already-expired
        monotonic_deadline on the newly activated lease (deadline anchors at PHASE_ACTIVE CAS).
        """
        store = InMemoryCasStore()
        policy = LeasePolicy(lease_ttl_secs=10.0, renew_interval_secs=3.0, safety_margin_secs=2.0, takeover_margin_secs=2.0)
        mono = [500.0]
        auth_a = LeaseEpochAuthority(store, policy, lease_group="grp-hook", mono_fn=lambda: mono[0])
        auth_a.acquire_or_promote("grp-hook", "host-a", expect_epoch=0)

        # Fence hook takes 15s (> TTL - safety_margin = 8s), but PHASE_ACTIVE CAS is fast
        slow_hook = FakeFenceHook(should_succeed=True, advance_clock=lambda dt: mono.__setitem__(0, mono[0] + dt), delay=15.0)
        auth_b = LeaseEpochAuthority(store, policy, lease_group="grp-hook", fence_hook=slow_hook, mono_fn=lambda: mono[0])
        rec2, _, ls2 = auth_b.unplanned_takeover("grp-hook", "host-b")
        self.assertEqual(rec2["owner"], "host-b")
        self.assertEqual(rec2["epoch"], 2)
        self.assertEqual(rec2["generation"], 2)
        self.assertGreater(ls2.monotonic_deadline, mono[0])
        self.assertAlmostEqual(ls2.monotonic_deadline - mono[0], 8.0, places=3)

    def test_file_cas_and_s3_cas_concurrent_promoters(self) -> None:
        """Both FileCasRecordStore and S3EpochCasRecordStore admit exactly 1 winner under concurrent CAS."""
        policy = LeasePolicy(lease_ttl_secs=10.0, renew_interval_secs=3.0, safety_margin_secs=2.0)
        with tempfile.TemporaryDirectory() as tmp:
            stores = [
                ("file", FileCasRecordStore(tmp)),
                ("s3", S3EpochCasRecordStore(s3_epoch.EpochStore(FaultInjectingS3CasClient(), base_prefix="cas"))),
            ]
            for label, cas_store in stores:
                with self.subTest(store=label):
                    barrier = threading.Barrier(5)
                    winners: List[str] = []
                    conflicts = 0
                    lock = threading.Lock()

                    def _try_acquire(i: int) -> None:
                        nonlocal conflicts
                        a = LeaseEpochAuthority(cas_store, policy, lease_group="race-grp")
                        barrier.wait()
                        try:
                            r, _, _ = a.acquire_or_promote("race-grp", f"h-{i}", expect_epoch=0)
                            with lock:
                                winners.append(r["owner"])
                        except BackendEpochConflictError:
                            with lock:
                                conflicts += 1

                    ts = [threading.Thread(target=_try_acquire, args=(i,)) for i in range(5)]
                    for t in ts:
                        t.start()
                    for t in ts:
                        t.join(timeout=5)
                        self.assertFalse(t.is_alive())
                    self.assertEqual(len(winners), 1)
                    self.assertEqual(conflicts, 4)

    def test_watchdog_self_fence_randomized_groups_and_failures(self) -> None:
        """Watchdog fences every dataset in a group on partition/expiry and fails closed on unmount/missing errors."""
        rng = random.Random(30801)
        policy = LeasePolicy(lease_ttl_secs=4.0, renew_interval_secs=1.0, safety_margin_secs=1.0)
        for trial in range(12):
            n_ds = rng.randint(1, 5)
            ds_names = [f"bot-{trial}-{i}" for i in range(n_ds)]
            ds_paths = [f"tank/{d}" for d in ds_names]
            fail_mode = rng.choice(["clean", "clean", "busy_unmount", "missing_ds"])
            fail_unmount = ds_paths[rng.randrange(n_ds)] if fail_mode == "busy_unmount" else None
            missing_ds = ds_paths[rng.randrange(n_ds)] if fail_mode == "missing_ds" else None

            runner = FakeZfsRunner(ds_paths, fail_unmount_for=fail_unmount, missing_ds=missing_ds)
            storage = FakeZfsStorage("tank", ds_names, runner)
            store = InMemoryCasStore()
            mono = [100.0]
            auth = LeaseEpochAuthority(store, policy, lease_group=f"wd-{trial}", mono_fn=lambda: mono[0])
            _, _, ls = auth.acquire_or_promote(f"wd-{trial}", "host-a", expect_epoch=0)

            fence_failures: List[str] = []
            wd = ZfsLeaseWatchdog(
                authority=auth, storage=storage, dataset=ds_names[0], datasets=ds_names,
                lease=ls, mono_fn=lambda: mono[0], on_fence_failure=fence_failures.append,
            )
            ok = wd._self_fence("simulated_partition")
            if fail_mode == "clean":
                self.assertTrue(ok)
                self.assertTrue(wd.fenced)
                self.assertFalse(wd.fence_failed)
                for p in ds_paths:
                    self.assertEqual(runner.state[p]["mounted"], "no")
                    self.assertEqual(runner.state[p]["readonly"], "on")
                    self.assertEqual(runner.state[p]["role"], "standby")
            else:
                self.assertFalse(ok)
                self.assertFalse(wd.fenced)
                self.assertTrue(wd.fence_failed)
                self.assertEqual(len(fence_failures), 1)


# ===========================================================================
# Suite 3: Randomized Property Tests for lib/backends/zfs_claim_helper.py
# ===========================================================================

class TestZfsClaimHelperProperty(unittest.TestCase):
    @staticmethod
    def _escape_mountinfo(s: str) -> str:
        return s.replace("\\", "\\134").replace(" ", "\\040").replace("\t", "\\011").replace("\n", "\\012")

    def test_randomized_claim_helper_security_invariants(self) -> None:
        """Over 400 randomized trials, os.fchown is called IFF every descriptor-bound security check passes."""
        rng = random.Random(40801)
        fchown_called_count = 0
        already_owned_count = 0
        refused_count = 0

        for trial in range(400):
            # Generate valid baseline, then randomly perturb 0..3 security dimensions
            target_uid = rng.choice([1000, 1001, 2000])
            target_gid = rng.choice([1000, 1001, 2000])
            ds_id = f"bot-{trial}"
            ds_path = f"tank/keelstate/{ds_id}"
            # Include spaces/backslashes occasionally to test mountinfo unescape
            mnt_suffix = rng.choice(["", " with space", "\\bs"])
            mnt = f"/var/lib/keelstate/mnt/{ds_id}{mnt_suffix}"

            euid = 0
            uid_arg: str = str(target_uid)
            gid_arg: str = str(target_gid)
            open_err: Optional[int] = None
            is_dir = True
            uid_first = 0
            uid_second = 0
            has_mnt_id = True
            mountinfo_present = True
            mi_root = "/"
            mi_mp = mnt
            mi_fstype = "zfs"
            mi_source = ds_path
            zfs_rc = 0
            zfs_exc: Optional[Exception] = None
            zfs_schema = "1"
            zfs_ds = ds_id

            # In ~30% of trials keep everything valid (to exercise claimed & already_owned paths heavily)
            n_faults = 0 if rng.random() < 0.30 else rng.randint(1, 3)
            if n_faults == 0 and rng.random() < 0.30:
                uid_first = target_uid
                uid_second = target_uid

            fault_choices = rng.sample(
                [
                    "not_root", "neg_uid", "neg_gid", "bad_int_uid", "open_eloop",
                    "open_enotdir", "not_dir_stat", "other_owner", "toctou_owner_swap",
                    "no_mnt_id", "missing_mountinfo", "wrong_fstype", "bind_mount",
                    "mp_mismatch", "source_mismatch", "zfs_rc_nonzero", "zfs_timeout",
                    "zfs_enoent", "missing_schema", "dash_schema", "wrong_ds_prop",
                ],
                k=n_faults,
            )
            for f in fault_choices:
                if f == "not_root":
                    euid = 1000
                elif f == "neg_uid":
                    uid_arg = "-1"
                elif f == "neg_gid":
                    gid_arg = "-1"
                elif f == "bad_int_uid":
                    uid_arg = "notanint"
                elif f == "open_eloop":
                    open_err = errno.ELOOP
                elif f == "open_enotdir":
                    open_err = errno.ENOTDIR
                elif f == "not_dir_stat":
                    is_dir = False
                elif f == "other_owner":
                    uid_first = 65534
                    uid_second = 65534
                elif f == "toctou_owner_swap":
                    uid_first = 0
                    uid_second = 65534
                elif f == "no_mnt_id":
                    has_mnt_id = False
                elif f == "missing_mountinfo":
                    mountinfo_present = False
                elif f == "wrong_fstype":
                    mi_fstype = rng.choice(["ext4", "tmpfs", "overlay"])
                elif f == "bind_mount":
                    mi_root = "/subdir"
                elif f == "mp_mismatch":
                    mi_mp = "/var/lib/keelstate/mnt/other"
                elif f == "source_mismatch":
                    mi_source = "tank/keelstate/other"
                elif f == "zfs_rc_nonzero":
                    zfs_rc = 1
                elif f == "zfs_timeout":
                    zfs_exc = subprocess.TimeoutExpired(["zfs"], 30)
                elif f == "zfs_enoent":
                    zfs_exc = FileNotFoundError("zfs")
                elif f == "missing_schema":
                    zfs_schema = ""
                elif f == "dash_schema":
                    zfs_schema = "-"
                elif f == "wrong_ds_prop":
                    zfs_ds = "other-dataset"

            # Compute exact expected security oracle
            valid_ids = (
                uid_arg.isdigit() and gid_arg.isdigit() and int(uid_arg) >= 0 and int(gid_arg) >= 0
            )
            mount_ok = (
                has_mnt_id
                and mountinfo_present
                and mi_fstype == "zfs"
                and mi_root == "/"
                and os.path.normpath(mi_mp) == os.path.normpath(mnt)
                and mi_source == ds_path
            )
            zfs_ok = (
                zfs_exc is None
                and zfs_rc == 0
                and zfs_schema not in ("", "-")
                and zfs_ds == ds_id
            )
            pre_owner_ok = valid_ids and euid == 0 and open_err is None and is_dir and mount_ok and zfs_ok
            expect_already_owned = pre_owner_ok and uid_first in (0, int(uid_arg)) and uid_second == int(uid_arg)
            expect_fchown = pre_owner_ok and uid_first in (0, int(uid_arg)) and uid_second == 0 and int(uid_arg) != 0

            # Wire local fakes
            fake_fd = 42
            opened_fds: List[int] = []
            closed_fds: List[int] = []
            fchown_calls: List[Tuple[int, int, int]] = []
            fstat_calls = [0]

            def fake_open(path: str, flags: int) -> int:
                self.assertEqual(flags, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
                if open_err is not None:
                    raise OSError(open_err, "injected open error")
                opened_fds.append(fake_fd)
                return fake_fd

            def fake_fstat(fd: int) -> Any:
                self.assertEqual(fd, fake_fd)
                fstat_calls[0] += 1
                mode = (stat.S_IFDIR | 0o755) if is_dir else (stat.S_IFREG | 0o644)
                st_uid = uid_first if fstat_calls[0] == 1 else uid_second
                return mock.Mock(st_mode=mode, st_uid=st_uid)

            def fake_close(fd: int) -> None:
                closed_fds.append(fd)

            def fake_fchown(fd: int, u: int, g: int) -> None:
                fchown_calls.append((fd, u, g))

            def fake_builtin_open(path: str, *args: Any, **kwargs: Any) -> io.StringIO:
                if path == f"/proc/self/fdinfo/{fake_fd}":
                    if has_mnt_id:
                        return io.StringIO("pos:\t0\nflags:\t02100000\nmnt_id:\t77\n")
                    return io.StringIO("pos:\t0\nflags:\t02100000\n")
                if path == "/proc/self/mountinfo":
                    if not mountinfo_present:
                        return io.StringIO("10 1 0:1 / / ro - ext4 /dev/sda1 rw\n")
                    line = (
                        f"77 1 0:99 {self._escape_mountinfo(mi_root)} "
                        f"{self._escape_mountinfo(mi_mp)} rw shared:1 - "
                        f"{mi_fstype} {self._escape_mountinfo(mi_source)} rw\n"
                    )
                    return io.StringIO(line)
                raise AssertionError(f"Unexpected file open: {path}")

            def fake_run(argv: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
                if zfs_exc is not None:
                    raise zfs_exc
                out = f"org.keelstate:schema\t{zfs_schema}\norg.keelstate:dataset\t{zfs_ds}\n"
                return subprocess.CompletedProcess(argv, zfs_rc, out if zfs_rc == 0 else "", "")

            argv = ["zfs_claim_helper.py", mnt, ds_path, ds_id, uid_arg, gid_arg]
            with (
                mock.patch.object(zfs_claim_helper.os, "geteuid", return_value=euid),
                mock.patch.object(zfs_claim_helper.os, "open", side_effect=fake_open),
                mock.patch.object(zfs_claim_helper.os, "fstat", side_effect=fake_fstat),
                mock.patch.object(zfs_claim_helper.os, "close", side_effect=fake_close),
                mock.patch.object(zfs_claim_helper.os, "fchown", side_effect=fake_fchown),
                mock.patch.object(zfs_claim_helper.subprocess, "run", side_effect=fake_run),
                mock.patch("builtins.open", side_effect=fake_builtin_open),
            ):
                ok, reason, _extra = zfs_claim_helper.claim_mountpoint(argv)

            # Every opened fd MUST be closed
            self.assertEqual(closed_fds, opened_fds, f"trial={trial}: fd leak")

            if expect_fchown:
                self.assertTrue(ok, f"trial={trial}: expected claimed, got {reason}")
                self.assertEqual(reason, "claimed")
                self.assertEqual(fchown_calls, [(fake_fd, int(uid_arg), int(gid_arg))])
                fchown_called_count += 1
            elif expect_already_owned:
                self.assertTrue(ok, f"trial={trial}: expected already_owned, got {reason}")
                self.assertEqual(reason, "already_owned")
                self.assertEqual(fchown_calls, [])
                already_owned_count += 1
            else:
                self.assertFalse(ok, f"trial={trial}: expected refusal, got ok=True ({reason}) faults={fault_choices}")
                self.assertEqual(fchown_calls, [], f"trial={trial}: fchown called despite failed checks! faults={fault_choices}")
                refused_count += 1

        self.assertGreater(fchown_called_count, 40)
        self.assertGreater(already_owned_count, 10)
        self.assertGreater(refused_count, 200)

    def test_cli_rejects_negative_and_non_int_uid_as_json(self) -> None:
        helper = str(ROOT / "lib" / "backends" / "zfs_claim_helper.py")
        for bad_args in (
            ["/tmp", "tank/a", "a", "-1", "1000"],
            ["/tmp", "tank/a", "a", "1000", "-1"],
            ["/tmp", "tank/a", "a", "abc", "1000"],
            ["/tmp"],
        ):
            r = subprocess.run([sys.executable, helper, *bad_args], capture_output=True, text=True, timeout=15)
            self.assertEqual(r.returncode, 1)
            payload = json.loads(r.stdout.strip().splitlines()[-1])
            self.assertFalse(payload["ok"])
            self.assertEqual(payload["reason"], "usage")


if __name__ == "__main__":
    unittest.main(verbosity=2)

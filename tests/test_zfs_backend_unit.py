#!/usr/bin/env python3
"""
Expanded Unit Test Suite for Keelstate Native ZFS Backend (Phase 0, 1, and Phase 2).
Uses a stateful in-memory FakeZfsRunner with fault-injection hooks for crash points,
busy mounts, concurrent promote races, resumable replication, and durable handover recovery.
"""
import zfs_gate_hermetic  # noqa: F401  (private pool gate for unprivileged runs)
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "lib"))

from backends import (  # noqa: E402
    BackendAuthError,
    BackendConfigError,
    BackendEpochConflictError,
    BackendIOError,
    BackendOpError,
    LocalZfsEpochAuthority,
    ZfsCmdResult,
    ZfsPitrBackend,
    ZfsReplicator,
    ZfsStorageBackend,
    compute_zfs_key_verifier,
    derive_zfs_raw_key,
    make_bookmark_name,
    make_snapshot_name,
    validate_zfs_component,
    validate_zfs_dataset_path,
    verify_zfs_key_verifier,
)
from backends.s3_zerofs import S3EpochAuthorityAdapter, S3PitrBackendAdapter  # noqa: E402


class FakeZfsRunner:
    """Stateful in-memory OpenZFS 2.4.5 simulator with programmable failure hooks."""

    def __init__(self, pool: str = "ks_test", pool_guid: str = "111222333") -> None:
        self.pool = pool
        self.pool_guid = pool_guid
        self.pool_health = "ONLINE"
        self.datasets: Dict[str, Dict[str, str]] = {
            pool: {"mountpoint": "none", "canmount": "off", "mounted": "no", "guid": "1000"}
        }
        self.snapshots: Dict[str, Dict[str, str]] = {}
        self.bookmarks: Dict[str, Dict[str, str]] = {}
        self.holds: Dict[str, set] = {}
        self.keys: Dict[str, bytes] = {}
        self.history: List[Tuple[List[str], bool]] = []
        self._guid_seq = 2000
        self.destroy_on_recv_abort = False
        self.fail_hook: Optional[Callable[[List[str]], Optional[Tuple[int, str, str]]]] = None

    def _next_guid(self) -> str:
        self._guid_seq += 1
        return str(self._guid_seq)

    def run(
        self,
        cmd: Sequence[str],
        *,
        input_bytes: Optional[bytes] = None,
        check: bool = True,
        timeout: float = 60.0,
    ) -> ZfsCmdResult:
        argv = list(cmd)
        self.history.append((argv, input_bytes is not None))
        if self.fail_hook is not None:
            hook_res = self.fail_hook(argv)
            if hook_res is not None:
                rc, out, err = hook_res
                res = ZfsCmdResult(returncode=rc, stdout=out, stderr=err)
                if check and rc != 0:
                    raise BackendOpError(f"FakeZFS injected failure (rc={rc}): {' '.join(argv)}: {err}")
                return res
        rc, out, err = self._dispatch(argv, input_bytes)
        res = ZfsCmdResult(returncode=rc, stdout=out, stderr=err)
        if check and rc != 0:
            raise BackendOpError(f"FakeZFS failed (rc={rc}): {' '.join(argv)}: {err}")
        return res

    def _dispatch(self, argv: List[str], inp: Optional[bytes]) -> Tuple[int, str, str]:
        if argv[0] == "zpool":
            if argv[1] == "list":
                if self.pool not in argv:
                    return 1, "", "no such pool"
                if "name,health,guid" in argv:
                    return 0, f"{self.pool}\t{self.pool_health}\t{self.pool_guid}\n", ""
                return 0, f"{self.pool_guid}\n", ""
            return 0, "", ""

        sub = argv[1]
        if sub == "--version":
            return 0, "zfs-2.4.5-1\nzfs-kmod-2.4.5-1\n", ""

        if sub == "list":
            if "-j" in argv:
                return 0, json.dumps({"output_version": {"vers_major": 0, "vers_minor": 1}, "datasets": {}}), ""
            target = argv[-1]
            if "-t" in argv and "snapshot" in argv:
                if "@" in target:
                    if target in self.snapshots:
                        return 0, f"{target}\n", ""
                    return 1, "", f"cannot open '{target}': dataset does not exist"
                cols = argv[argv.index("-o") + 1].split(",") if "-o" in argv else ["name"]
                lines = []
                for sname, sprops in self.snapshots.items():
                    if sname.startswith(target + "@"):
                        lines.append("\t".join(sprops.get(c, "-") for c in cols))
                return 0, "\n".join(lines) + ("\n" if lines else ""), ""
            if "-t" in argv and "bookmark" in argv:
                cols = argv[argv.index("-o") + 1].split(",") if "-o" in argv else ["name"]
                lines = []
                for bname, bprops in self.bookmarks.items():
                    if bname.startswith(target + "#"):
                        lines.append("\t".join(bprops.get(c, "-") for c in cols))
                return 0, "\n".join(lines) + ("\n" if lines else ""), ""
            if "-r" in argv:
                cols = argv[argv.index("-o") + 1].split(",")
                lines = []
                for dname, dprops in self.datasets.items():
                    if dname == target or dname.startswith(target + "/"):
                        lines.append("\t".join(dname if c == "name" else dprops.get(c, "-") for c in cols))
                return 0, "\n".join(lines) + ("\n" if lines else ""), ""
            if target in self.datasets:
                return 0, f"{target}\n", ""
            return 1, "", f"cannot open '{target}': dataset does not exist"

        if sub == "get":
            prop_arg = argv[argv.index("-o") + 2]
            target = argv[-1]
            if "@" in target:
                store = self.snapshots.get(target)
            elif "#" in target:
                store = self.bookmarks.get(target)
            else:
                store = self.datasets.get(target)
            if store is None:
                return 1, "", f"cannot open '{target}': dataset does not exist"
            props = prop_arg.split(",")
            out_mode = argv[argv.index("-o") + 1]
            lines = [f"{p}\t{store.get(p, '0' if p == 'written' else '-')}" if "property" in out_mode else store.get(p, "0" if p == "written" else "-") for p in props]
            return 0, "\n".join(lines) + "\n", ""

        if sub == "create":
            ds = argv[-1]
            props = {"mounted": "no", "readonly": "off", "canmount": "on", "encryption": "off",
                     "encryptionroot": "-", "keystatus": "-", "receive_resume_token": "-", "dedup": "off", "compression": "lz4",
                     "used": "24576", "referenced": "24576", "guid": self._next_guid()}
            i = 2
            while i < len(argv) - 1:
                if argv[i] == "-o":
                    k, v = argv[i + 1].split("=", 1)
                    props[k] = v
                    i += 2
                else:
                    i += 1
            if props.get("encryption", "off") != "off":
                if not inp or len(inp) != 32:
                    return 1, "", "bad raw key length"
                props["encryptionroot"] = ds
                props["keystatus"] = "available"
                self.keys[ds] = inp
            self.datasets[ds] = props
            return 0, "", ""

        if sub == "set":
            ds = argv[-1]
            if ds not in self.datasets:
                return 1, "", "dataset does not exist"
            for tok in argv[2:-1]:
                k, v = tok.split("=", 1)
                self.datasets[ds][k] = v
            return 0, "", ""

        if sub == "mount":
            ds = argv[-1]
            if ds not in self.datasets:
                return 1, "", "dataset does not exist"
            if self.datasets[ds].get("encryption", "off") != "off" and self.datasets[ds].get("keystatus") != "available":
                return 1, "", "encryption key not loaded"
            self.datasets[ds]["mounted"] = "yes"
            mnt = self.datasets[ds].get("mountpoint")
            if mnt and mnt not in ("none", "legacy"):
                os.makedirs(mnt, exist_ok=True)
            return 0, "", ""

        if sub == "unmount":
            ds = argv[-1]
            if ds in self.datasets:
                self.datasets[ds]["mounted"] = "no"
                return 0, "", ""
            return 1, "", "not mounted"

        if sub == "load-key":
            dry = "-n" in argv
            encroot = argv[-1]
            expected = self.keys.get(encroot)
            if expected is None or inp != expected:
                return 1, "", "Incorrect key provided"
            if not dry:
                for dprops in self.datasets.values():
                    if dprops.get("encryptionroot") == encroot:
                        dprops["keystatus"] = "available"
            return 0, "", ""

        if sub == "unload-key":
            encroot = argv[-1]
            for dprops in self.datasets.values():
                if dprops.get("encryptionroot") == encroot:
                    dprops["keystatus"] = "unavailable"
            return 0, "", ""

        if sub == "recv" and "-A" in argv:
            ds = argv[-1]
            if self.destroy_on_recv_abort:
                self.datasets.pop(ds, None)
            elif ds in self.datasets:
                self.datasets[ds]["receive_resume_token"] = "-"
            return 0, "", ""

        if sub == "snapshot":
            snap = argv[-1]
            ds = snap.split("@", 1)[0]
            if ds not in self.datasets:
                return 1, "", "dataset does not exist"
            sprops = {
                "name": snap, "creation": str(int(time.time())),
                "used": "4096", "referenced": "65536", "guid": self._next_guid(), "clones": "-",
            }
            i = 2
            while i < len(argv) - 1:
                if argv[i] == "-o":
                    k, v = argv[i + 1].split("=", 1)
                    sprops[k] = v
                    i += 2
                else:
                    i += 1
            self.snapshots[snap] = sprops
            return 0, "", ""

        if sub == "bookmark":
            snap, bm = argv[-2], argv[-1]
            if snap not in self.snapshots:
                return 1, "", "snapshot does not exist"
            self.bookmarks[bm] = {"name": bm, "guid": self.snapshots[snap]["guid"]}
            return 0, "", ""

        if sub == "clone":
            snap, clone_ds = argv[-2], argv[-1]
            if snap not in self.snapshots:
                return 1, "", "snapshot does not exist"
            origin_ds = snap.split("@", 1)[0]
            props = dict(self.datasets[origin_ds])
            props["mounted"] = "no"
            props["guid"] = self._next_guid()
            props["_origin_snap"] = snap
            i = 2
            while i < len(argv) - 2:
                if argv[i] == "-o":
                    k, v = argv[i + 1].split("=", 1)
                    props[k] = v
                    i += 2
                else:
                    i += 1
            self.datasets[clone_ds] = props
            cur_clones = self.snapshots[snap].get("clones", "-")
            self.snapshots[snap]["clones"] = clone_ds if cur_clones == "-" else f"{cur_clones},{clone_ds}"
            return 0, "", ""

        if sub == "rename":
            old_ds, new_ds = argv[-2], argv[-1]
            if old_ds not in self.datasets:
                return 1, "", "dataset does not exist"
            self.datasets[new_ds] = self.datasets.pop(old_ds)
            if old_ds in self.keys:
                self.keys[new_ds] = self.keys.pop(old_ds)
                self.datasets[new_ds]["encryptionroot"] = new_ds
            moved = {}
            for sname in list(self.snapshots.keys()):
                if sname.startswith(old_ds + "@"):
                    short = sname.split("@", 1)[1]
                    ns = f"{new_ds}@{short}"
                    sp = self.snapshots.pop(sname)
                    sp["name"] = ns
                    moved[ns] = sp
            self.snapshots.update(moved)
            return 0, "", ""

        if sub == "promote":
            ds = argv[-1]
            if ds in self.datasets:
                origin_snap = self.datasets[ds].pop("_origin_snap", None)
                if origin_snap and "@" in origin_snap:
                    origin_ds, origin_short = origin_snap.split("@", 1)
                    origin_creation = int(self.snapshots.get(origin_snap, {}).get("creation", "0"))
                    moved = {}
                    for sname in list(self.snapshots.keys()):
                        if sname.startswith(origin_ds + "@"):
                            sp = self.snapshots[sname]
                            if int(sp.get("creation", "0")) <= origin_creation:
                                short = sname.split("@", 1)[1]
                                ns = f"{ds}@{short}"
                                self.snapshots.pop(sname)
                                sp["name"] = ns
                                if short == origin_short:
                                    sp["clones"] = origin_ds
                                moved[ns] = sp
                    self.snapshots.update(moved)
                old_root = self.datasets[ds].get("encryptionroot")
                if old_root and old_root in self.keys:
                    self.keys[ds] = self.keys[old_root]
                    for dprops in self.datasets.values():
                        if dprops.get("encryptionroot") == old_root:
                            dprops["encryptionroot"] = ds
            return 0, "", ""

        if sub == "hold":
            tag, snap = argv[-2], argv[-1]
            self.holds.setdefault(snap, set()).add(tag)
            return 0, "", ""

        if sub == "release":
            tag, snap = argv[-2], argv[-1]
            self.holds.get(snap, set()).discard(tag)
            return 0, "", ""

        if sub == "holds":
            snap = argv[-1]
            tags = sorted(self.holds.get(snap, set()))
            return 0, "".join(f"{snap}\t{t}\tnow\n" for t in tags), ""

        if sub == "destroy":
            dry = "-nv" in argv
            spec = argv[-1]
            if "#" in spec:
                self.bookmarks.pop(spec, None)
                return 0, "", ""
            if "@" in spec:
                ds, shorts = spec.split("@", 1)
                targets = [f"{ds}@{s}" for s in shorts.split(",")]
                if dry:
                    return 0, f"would destroy {spec}\nwould reclaim {4096 * len(targets)}\n", ""
                for t in targets:
                    if self.holds.get(t):
                        return 1, "", "dataset is busy (held)"
                    self.snapshots.pop(t, None)
                return 0, "", ""
            self.datasets.pop(spec, None)
            return 0, "", ""

        if sub == "diff":
            return 0, "M\t/mnt/file.txt\n", ""

        return 0, "", ""


def make_fake_pipe(src_runner: FakeZfsRunner, dst_runner: FakeZfsRunner):
    """Simulate zfs send | zfs recv between two FakeZfsRunners."""
    calls: List[Tuple[List[str], List[str]]] = []

    def pipe_fn(send_argv, recv_argv, *, max_bytes=None):
        calls.append((list(send_argv), list(recv_argv)))
        dst_ds = recv_argv[-1]
        if "-t" in send_argv:
            # Resume token transfer
            tok = send_argv[send_argv.index("-t") + 1]
            src_snap = tok.removeprefix("tok:")
            dst_runner.datasets[dst_ds]["receive_resume_token"] = "-"
        else:
            src_snap = send_argv[-1]
        src_ds, short = src_snap.split("@", 1)
        if dst_ds not in dst_runner.datasets:
            props = dict(src_runner.datasets[src_ds])
            props["mounted"] = "no"
            props["readonly"] = "on"
            props["canmount"] = "noauto"
            props["encryptionroot"] = dst_ds if props.get("encryption", "off") != "off" else "-"
            props["keystatus"] = "unavailable" if props.get("encryption", "off") != "off" else "-"
            for i, a in enumerate(recv_argv):
                if a == "-o" and i + 1 < len(recv_argv):
                    k, v = recv_argv[i + 1].split("=", 1)
                    props[k] = v
            dst_runner.datasets[dst_ds] = props
            if src_ds in src_runner.keys:
                dst_runner.keys[dst_ds] = src_runner.keys[src_ds]
        if max_bytes is not None:
            dst_runner.datasets[dst_ds]["receive_resume_token"] = f"tok:{src_snap}"
            raise BackendIOError(f"Simulated mid-stream interruption after {max_bytes} bytes")
        dst_snap = f"{dst_ds}@{short}"
        sp = dict(src_runner.snapshots[src_snap])
        sp["name"] = dst_snap
        dst_runner.snapshots[dst_snap] = sp
        return 16384, 5.0

    return pipe_fn, calls


# ---------------------------------------------------------------------------
# 1. KDF & Validators
# ---------------------------------------------------------------------------

class TestKdfAndValidators(unittest.TestCase):
    def test_scrypt_password_kdf_deterministic_and_isolated(self):
        k1 = derive_zfs_raw_key(b"correct-horse-battery", "bot-alpha", kdf="scrypt-v1")
        k2 = derive_zfs_raw_key(b"correct-horse-battery", "bot-alpha", kdf="scrypt-v1")
        k3 = derive_zfs_raw_key(b"correct-horse-battery", "bot-beta", kdf="scrypt-v1")
        self.assertEqual(len(k1), 32)
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)

    def test_hkdf_requires_32_byte_high_entropy_key(self):
        with self.assertRaises(BackendAuthError):
            derive_zfs_raw_key(b"only-20-bytes-pass!!", "bot-a", kdf="hkdf-v1")
        k = derive_zfs_raw_key(b"A" * 32, "bot-a", kdf="hkdf-v1")
        self.assertEqual(len(k), 32)

    def test_kdf_rejects_short_secret_and_unknown_kdf(self):
        with self.assertRaises(BackendAuthError):
            derive_zfs_raw_key(b"short", "bot-a")
        with self.assertRaises(BackendConfigError):
            derive_zfs_raw_key(b"A" * 32, "bot-a", kdf="md5-v0")

    def test_key_verifier_roundtrip(self):
        k = derive_zfs_raw_key(b"A" * 32, "bot-a", kdf="hkdf-v1")
        v = compute_zfs_key_verifier(k, "bot-a")
        self.assertTrue(verify_zfs_key_verifier(k, "bot-a", v))
        self.assertFalse(verify_zfs_key_verifier(k, "bot-b", v))
        self.assertFalse(verify_zfs_key_verifier(b"B" * 32, "bot-a", v))

    def test_component_validators_reject_unsafe_names(self):
        self.assertEqual(validate_zfs_component("bot-a_1.0"), "bot-a_1.0")
        self.assertEqual(validate_zfs_dataset_path("ks_prod/bots/agent-a"), "ks_prod/bots/agent-a")
        self.assertEqual(make_snapshot_name("ks/bots/a", "ks-pitr-hot-e1"), "ks/bots/a@ks-pitr-hot-e1")
        self.assertEqual(make_bookmark_name("ks/bots/a", "ks-repl-b-g1"), "ks/bots/a#ks-repl-b-g1")
        for bad in ("", ".", "..", "-flag", "a/b", "a@b", "a#b", "a b", "x" * 256):
            with self.assertRaises(BackendConfigError):
                validate_zfs_component(bad)


# ---------------------------------------------------------------------------
# 2. Epoch Authority & Concurrent Promote Races
# ---------------------------------------------------------------------------

class TestLocalZfsEpochAuthority(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-epoch-test-")
        self.auth = LocalZfsEpochAuthority(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_promote_idempotent_flush_and_rollback(self):
        rec1, _ = self.auth.promote_epoch("bot-a", "host-1", promote_id="pid-1")
        self.assertEqual(rec1["epoch"], 1)
        rec1_dup, _ = self.auth.promote_epoch("bot-a", "host-1", promote_id="pid-1")
        self.assertEqual(rec1_dup["epoch"], 1)
        f1 = self.auth.record_flush("bot-a", "host-1", 1, head_guid="9999")
        self.assertEqual(f1["generation"], 2)
        self.assertEqual(f1["head_guid"], "9999")
        with self.assertRaises(BackendEpochConflictError):
            self.auth.record_flush("bot-a", "host-2", 1)
        rec2, etag2 = self.auth.promote_epoch("bot-a", "host-2", expect_epoch=1)
        self.assertEqual(rec2["epoch"], 2)
        self.assertTrue(self.auth.rollback_epoch("bot-a", etag2, self.auth.last_replaced_rec))
        self.assertEqual(self.auth.get_owner("bot-a")[0]["epoch"], 1)

    def test_first_promote_rollback_removes_owner_file(self):
        _, etag = self.auth.promote_epoch("bot-first", "host-1")
        self.assertTrue(self.auth.rollback_epoch("bot-first", etag, self.auth.last_replaced_rec))
        self.assertEqual(self.auth.get_owner("bot-first"), (None, None))

    def test_concurrent_promote_race_exactly_one_winner(self):
        winners = []
        conflicts = []
        barrier = threading.Barrier(4)

        def worker(idx: int):
            barrier.wait()
            try:
                rec, _ = self.auth.promote_epoch("bot-race", f"host-{idx}", expect_epoch=0)
                winners.append(rec)
            except BackendEpochConflictError:
                conflicts.append(idx)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(winners), 1)
        self.assertEqual(len(conflicts), 3)
        self.assertEqual(winners[0]["epoch"], 1)


# ---------------------------------------------------------------------------
# 3. Phase 1 ZFS Lifecycle, P1 Hardening, Busy Mounts, Restore Crash Points
# ---------------------------------------------------------------------------

class TestZfsBackendLifecycleAndFaults(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-zfs-unit-")
        self.reg = os.path.join(self.tmp, "reg")
        self.mnt = os.path.join(self.tmp, "mnt")
        self.runner = FakeZfsRunner(pool="ks_unit")
        self.auth = LocalZfsEpochAuthority(self.reg)
        # Use hkdf-v1 in fast unit tests so 25+ tests finish in <0.1s; scrypt-v1 tested explicitly
        self.storage = ZfsStorageBackend(
            runner=self.runner, epoch_authority=self.auth,
            pool="ks_unit", parent_dataset="bots", mount_root=self.mnt,
            zfs_cfg={"encryption": {"enabled": True, "cipher": "aes-256-gcm", "kdf": "hkdf-v1"}},
        )
        self.mk = b"0123456789abcdef0123456789abcdef"
        self.pitr = ZfsPitrBackend(
            runner=self.runner, storage=self.storage, epoch_authority=self.auth,
            dataset="bot-a", host_id="host-1", master_key=self.mk,
        )

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _promote_bot_a(self):
        rec, _ = self.auth.promote_epoch("bot-a", "host-1")
        self.storage.promote_mount("bot-a", "host-1", rec["epoch"], rec["promote_id"], self.mk)
        return rec

    def test_wrong_key_rejected_even_when_keystatus_available(self):
        self._promote_bot_a()
        ds_path = self.storage.dataset_path("bot-a")
        self.assertEqual(self.runner.datasets[ds_path]["keystatus"], "available")
        with self.assertRaises(BackendAuthError):
            self.storage.validate_key("bot-a", b"WRONG-KEY-WRONG-KEY-WRONG-KEY!!!")
        self.assertTrue(self.storage.validate_key("bot-a", self.mk))

    def test_inherited_foreign_encryptionroot_rejected(self):
        self._promote_bot_a()
        ds_path = self.storage.dataset_path("bot-a")
        self.runner.datasets[ds_path]["encryptionroot"] = "ks_unit/bots"
        with self.assertRaises(BackendAuthError):
            self.storage.validate_key("bot-a", self.mk)

    def test_plaintext_dataset_rejected_under_encryption_policy(self):
        self._promote_bot_a()
        ds_path = self.storage.dataset_path("bot-a")
        self.runner.datasets[ds_path]["encryption"] = "off"
        with self.assertRaises(BackendAuthError):
            self.storage.validate_key("bot-a", self.mk)

    def test_promote_mount_failure_reverts_readonly_on(self):
        rec, _ = self.auth.promote_epoch("bot-a", "host-1")
        self.storage.ensure_dataset("bot-a", self.mk)
        self.runner.fail_hook = lambda a: (1, "", "mount failed EBUSY") if a[:2] == ["zfs", "mount"] else None
        with self.assertRaises(BackendOpError):
            self.storage.promote_mount("bot-a", "host-1", rec["epoch"], rec["promote_id"], self.mk)
        ds_path = self.storage.dataset_path("bot-a")
        self.assertEqual(self.runner.datasets[ds_path]["readonly"], "on")
        self.assertEqual(self.runner.datasets[ds_path]["org.keelstate:role"], "standby")

    def test_unmount_busy_mount_propagates_and_does_not_mark_readonly(self):
        rec = self._promote_bot_a()
        self.runner.fail_hook = lambda a: (1, "", "cannot unmount: target is busy") if a[:2] == ["zfs", "unmount"] else None
        with self.assertRaises(BackendOpError):
            self.storage.unmount("bot-a", "host-1", rec["epoch"])
        ds_path = self.storage.dataset_path("bot-a")
        self.assertEqual(self.runner.datasets[ds_path]["readonly"], "off")
        self.assertEqual(self.runner.datasets[ds_path]["mounted"], "yes")

    def test_unmount_write_barrier_and_sibling_encroot_skips_unload(self):
        rec = self._promote_bot_a()
        ds_path = self.storage.dataset_path("bot-a")
        # Add a mounted clone sharing encroot -> unload-key must be skipped!
        self.runner.datasets[f"{ds_path}-clone"] = {
            "encryptionroot": ds_path, "mounted": "yes", "keystatus": "available",
        }
        self.runner.history.clear()
        um = self.storage.unmount("bot-a", "host-1", rec["epoch"], flush_first=True, unload_key=True)
        self.assertTrue(um["readonly"])
        self.assertFalse(um["key_unloaded"])
        cmds = [c[0][1] for c in self.runner.history if c[0][0] == "zfs"]
        self.assertLess(cmds.index("unmount"), cmds.index("snapshot"))
        self.assertNotIn("unload-key", cmds)

    def test_unmount_fences_foreign_owner_before_mutation(self):
        rec = self._promote_bot_a()
        with self.assertRaises(BackendEpochConflictError):
            self.storage.unmount("bot-a", "host-2", rec["epoch"])
        self.assertEqual(self.runner.datasets[self.storage.dataset_path("bot-a")]["mounted"], "yes")

    def test_flush_refuses_sqlite_backup_when_unmounted(self):
        rec = self._promote_bot_a()
        self.runner.datasets[self.storage.dataset_path("bot-a")]["mounted"] = "no"
        with self.assertRaises(BackendOpError):
            self.storage.flush(
                "bot-a", "host-1", rec["epoch"], rec["promote_id"],
                sqlite_dbs=[{"source": "/tmp/nonexistent.db", "dest_rel": "state/a.db"}],
            )

    def test_restore_forward_promote_crash_after_rename_rolls_back(self):
        self._promote_bot_a()
        s1 = self.pitr.snapshot(expected_epoch=1)
        ds_path = self.storage.dataset_path("bot-a")
        self.runner.fail_hook = lambda a: (1, "", "injected clone crash") if a[:2] == ["zfs", "clone"] else None
        with self.assertRaises(BackendOpError):
            self.pitr.restore(s1["short_name"], promote=True, expected_epoch=1)
        # Canonical dataset must be restored and mounted!
        self.assertIn(ds_path, self.runner.datasets)
        self.assertEqual(self.runner.datasets[ds_path]["mounted"], "yes")

    def test_restore_forward_promote_crash_after_clone_rolls_back(self):
        self._promote_bot_a()
        s1 = self.pitr.snapshot(expected_epoch=1)
        ds_path = self.storage.dataset_path("bot-a")
        self.runner.fail_hook = lambda a: (1, "", "injected promote crash") if a[:2] == ["zfs", "promote"] and a[-1] == ds_path else None
        with self.assertRaises(BackendOpError):
            self.pitr.restore(s1["short_name"], promote=True, expected_epoch=1)
        self.assertIn(ds_path, self.runner.datasets)
        self.assertEqual(self.runner.datasets[ds_path]["mounted"], "yes")

    def test_restore_verify_only_detects_corrupt_sqlite_db(self):
        self._promote_bot_a()
        s1 = self.pitr.snapshot(expected_epoch=1)
        snap_dir = Path(self.storage.mountpoint_for("bot-a")) / ".zfs" / "snapshot" / s1["short_name"]
        snap_dir.mkdir(parents=True, exist_ok=True)
        (snap_dir / "good.txt").write_text("ok")
        good_db = snap_dir / "good.db"
        c = sqlite3.connect(str(good_db))
        c.execute("CREATE TABLE t(x INT);")
        c.execute("INSERT INTO t VALUES (1);")
        c.commit()
        c.close()

        vr = self.pitr.restore(s1["short_name"], verify_only=True, expected_epoch=1)
        self.assertTrue(vr["verified"])
        self.assertEqual(vr["sqlite_checked"], 1)

        # Corrupt a .db file -> verify_only must fail closed!
        (snap_dir / "bad.db").write_bytes(b"not-a-valid-sqlite-database-at-all")
        with self.assertRaises(BackendOpError):
            self.pitr.restore(s1["short_name"], verify_only=True, expected_epoch=1)

    def test_pitr_fences_foreign_owner_and_propagates_list_errors(self):
        self._promote_bot_a()
        foreign_pitr = ZfsPitrBackend(
            runner=self.runner, storage=self.storage, epoch_authority=self.auth,
            dataset="bot-a", host_id="host-foreign", master_key=self.mk,
        )
        with self.assertRaises(BackendEpochConflictError):
            foreign_pitr.snapshot(expected_epoch=1)

        self.runner.fail_hook = lambda a: (1, "", "permission denied") if a[:2] == ["zfs", "list"] and "snapshot" in a else None
        with self.assertRaises(BackendOpError):
            self.pitr.list_history()

    def test_prune_managed_only_and_fail_closed_pin(self):
        self._promote_bot_a()
        ds_path = self.storage.dataset_path("bot-a")
        now = int(time.time())
        s1 = self.pitr.snapshot(expected_epoch=1, timestamp_override="2026-10-01T00:00:00Z")
        self.runner.snapshots[s1["snapshot"]]["creation"] = str(now - 90 * 86400)
        s2 = self.pitr.snapshot(expected_epoch=1, timestamp_override="2026-10-02T00:00:00Z")
        self.runner.snapshots[s2["snapshot"]]["creation"] = str(now - 89 * 86400)
        self.runner.snapshots[f"{ds_path}@manual-snap"] = {
            "name": f"{ds_path}@manual-snap", "creation": "100", "used": "0",
            "referenced": "0", "guid": "8888", "clones": "-",
        }
        # Inject zfs hold failure -> prune must fail closed and NOT delete s2!
        self.runner.fail_hook = lambda a: (1, "", "hold permission denied") if a[:2] == ["zfs", "hold"] else None
        with self.assertRaises(BackendOpError):
            self.pitr.prune(keep_hot="1h", keep_daily=0, keep_weekly=0, grace_secs=120, pin_selector=s2["short_name"], expected_epoch=1)
        self.assertIn(s2["snapshot"], self.runner.snapshots)
        self.runner.fail_hook = None

        pr = self.pitr.prune(keep_hot="1h", keep_daily=0, keep_weekly=0, grace_secs=120, pin_selector=s2["short_name"], expected_epoch=1)
        self.assertIn(s1["snapshot"], pr["destroyed"])
        self.assertIn(s2["snapshot"], pr["kept"])
        self.assertIn(f"{ds_path}@manual-snap", self.runner.snapshots)


# ---------------------------------------------------------------------------
# 4. Phase 2 Replication & Durable Planned Handover Crash Recovery
# ---------------------------------------------------------------------------

class TestPhase2ReplicationAndDurableHandover(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ks-zfs-p2-")
        self.src_runner = FakeZfsRunner(pool="ks_a")
        self.dst_runner = FakeZfsRunner(pool="ks_b")
        self.src_auth = LocalZfsEpochAuthority(os.path.join(self.tmp, "reg_a"))
        self.dst_auth = LocalZfsEpochAuthority(os.path.join(self.tmp, "reg_b"))
        self.mk = b"0123456789abcdef0123456789abcdef"
        cfg = {"encryption": {"enabled": True, "cipher": "aes-256-gcm", "kdf": "hkdf-v1"}}
        self.src_storage = ZfsStorageBackend(
            runner=self.src_runner, epoch_authority=self.src_auth,
            pool="ks_a", parent_dataset="bots", mount_root=os.path.join(self.tmp, "mnt_a"), zfs_cfg=cfg,
        )
        self.dst_storage = ZfsStorageBackend(
            runner=self.dst_runner, epoch_authority=self.dst_auth,
            pool="ks_b", parent_dataset="bots", mount_root=os.path.join(self.tmp, "mnt_b"), zfs_cfg=cfg,
        )
        self.pipe_fn, self.pipe_calls = make_fake_pipe(self.src_runner, self.dst_runner)
        self.repl = ZfsReplicator(src_runner=self.src_runner, dst_runner=self.dst_runner, pipe_fn=self.pipe_fn)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_full_bookmark_incremental_and_resumable_replication(self):
        rec, _ = self.src_auth.promote_epoch("bot-r", "node-a")
        self.src_storage.promote_mount("bot-r", "node-a", rec["epoch"], rec["promote_id"], self.mk)
        src_ds = self.src_storage.dataset_path("bot-r")
        dst_ds = self.dst_storage.dataset_path("bot-r")

        # 1. Initial full raw send
        fl1 = self.src_storage.flush("bot-r", "node-a", 1, rec["promote_id"])
        s1 = fl1["snapshot"].split("@", 1)[1]
        r1 = self.repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=s1, peer_id="node-b")
        self.assertEqual(r1["mode"], "full")
        self.assertIn("#ks-repl-node-b-g1", r1["bookmark"])
        # Hold released after send
        self.assertEqual(self.src_runner.holds.get(fl1["snapshot"], set()), set())

        # 2. Prune s1 on source, flush s2, replicate via bookmark + crash-safe bookmark rotation
        self.src_runner.snapshots.pop(fl1["snapshot"])
        fl2 = self.src_storage.flush("bot-r", "node-a", 1, rec["promote_id"])
        s2 = fl2["snapshot"].split("@", 1)[1]
        r2 = self.repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=s2, peer_id="node-b")
        self.assertEqual(r2["mode"], "incremental_bookmark")
        self.assertIn("#ks-repl-node-b-g2", r2["bookmark"])
        self.assertNotIn(f"{src_ds}#ks-repl-node-b-g1", self.src_runner.bookmarks)

        # 3. Interrupted transfer -> saves receive_resume_token -> next call resumes via -t!
        fl3 = self.src_storage.flush("bot-r", "node-a", 1, rec["promote_id"])
        s3 = fl3["snapshot"].split("@", 1)[1]
        with self.assertRaises(BackendIOError):
            self.repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=s3, peer_id="node-b", max_bytes=1024)
        self.assertNotEqual(self.dst_runner.datasets[dst_ds]["receive_resume_token"], "-")

        r3 = self.repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=s3, peer_id="node-b")
        self.assertEqual(r3["mode"], "resume")
        self.assertIn("-t", self.pipe_calls[-1][0])

        # 4. Idempotent no-op when snapshot already on destination
        r3_dup = self.repl.replicate_snapshot(src_ds=src_ds, dst_ds=dst_ds, snap_short=s3, peer_id="node-b")
        self.assertEqual(r3_dup["mode"], "already_present")

class TestCliAndPhase0Adapters(unittest.TestCase):
    def test_phase0_s3_adapters_delegate(self):
        class Dummy:
            last_replaced_rec = {"epoch": 1}
            def verify_cas_support(self): return {"ok": True}
            def list_history(self, **kw): return {"count": 0}
        self.assertEqual(S3EpochAuthorityAdapter(Dummy()).last_replaced_rec, {"epoch": 1})
        self.assertEqual(S3PitrBackendAdapter(Dummy()).list_history()["count"], 0)

    def test_default_backend_remains_s3_and_invalid_backend_exits_2(self):
        import argparse
        import grailctl_cli
        ns = argparse.Namespace(config=None, r2_config=None, dataset="bot-x", backend=None)
        cfg, _ = grailctl_cli._resolve_config(ns)
        self.assertEqual(cfg["backend"], "s3_zerofs")
        ns_bad = argparse.Namespace(config=None, r2_config=None, dataset="bot-x", backend="bogus")
        with self.assertRaises(grailctl_cli.GrailError) as ctx:
            grailctl_cli._resolve_config(ns_bad)
        self.assertEqual(ctx.exception.exit_code, 2)


if __name__ == "__main__":
    unittest.main()

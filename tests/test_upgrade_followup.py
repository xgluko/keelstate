#!/usr/bin/env python3
"""Regression tests for the v0.1.2 follow-up audit: legacy handover baseline, restore
durability, directory fsync errors, private registry levels, child environment."""
import errno
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_pitr_controller_port as base  # noqa: E402

ctl = base.ctl
ctl._pitr_available()
pl = ctl.pitr_lib
ws = ctl.lib


class ListingObjects(base.Objects):
    def request(self, method, key, body=b"", extra_headers=None, query=None):
        if query and query.get("list-type") == "2":
            items = "".join(
                f"<Contents><Key>{k}</Key><Size>{len(v[2])}</Size>"
                f"<LastModified>2020-01-01T00:00:00Z</LastModified></Contents>"
                for k, v in sorted(self.data.items()) if k.startswith(query["prefix"]))
            return 200, None, f"<ListBucketResult>{items}<IsTruncated>false</IsTruncated></ListBucketResult>".encode()
        return super().request(method, key, body, extra_headers)


class PitrFixture(unittest.TestCase):
    def setUp(self):
        self.objects = ListingObjects()
        self.store = ctl.s3_epoch.EpochStore(self.objects, "base")
        self.store.promote_epoch("vol", "a")
        self.enterContext(mock.patch.object(pl, "MIN_PRUNE_GRACE_SECS", 0.0))
        self.src = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ps = pl.PitrStore(s3=pl.MeteredS3(self.objects), base_prefix="base", dataset="vol",
                               master_key="k", host_id="a", epoch_store=self.store)

    def snap(self, text):
        (self.src / f"f{text}.txt").write_text(text * 50)
        (self.src / "sub").mkdir(exist_ok=True)
        (self.src / "sub" / f"g{text}").write_text(text)
        return self.ps.snapshot(str(self.src), full=True)["uberblock"]

    def put_baseline(self, entries, open_=True, corrupt=False):
        b = {"schema_version": 1, "dataset": "vol", "entries": entries, "head_txg": entries[-1]["txg"],
             "open": open_, "handover_id": "h1", "from_epoch": 1}
        b["sha256"] = pl.compute_canonical_sha256(b)
        if corrupt:
            b["head_txg"] = 999
        self.objects.data[self.ps.handover_baseline_key()] = (200, '"b1"', pl.canonical_json_bytes(b, omit_sha256=False))

    def drop_from_ring(self, keep):
        key = self.ps.ring_key()
        ring = json.loads(self.objects.data[key][2])
        ring["entries"] = [e for e in ring["entries"] if e["txg"] in keep]
        ring["sha256"] = pl.compute_canonical_sha256(ring)
        self.objects.data[key] = (200, '"r9"', pl.canonical_json_bytes(ring, omit_sha256=False))


class LegacyBaselinePrune(PitrFixture):
    def test_open_v011_baseline_protects_its_packs(self):
        ubs = [self.snap(t) for t in "123"]
        self.put_baseline(ubs)
        self.drop_from_ring({3})
        res = self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        for ub in ubs:
            self.assertIn(ub["cas_root"]["pack_key"], self.objects.data)
        self.assertEqual(res["deleted_packs"], [])

    def test_closed_baseline_does_not_pin_packs(self):
        ubs = [self.snap(t) for t in "123"]
        self.put_baseline(ubs, open_=False)
        self.drop_from_ring({3})
        res = self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        self.assertEqual(sorted(res["deleted_packs"]), sorted(u["cas_root"]["pack_key"] for u in ubs[:2]))

    def test_corrupt_baseline_aborts_sweep(self):
        ubs = [self.snap(t) for t in "12"]
        self.put_baseline(ubs, corrupt=True)
        self.drop_from_ring({2})
        with self.assertRaises(pl.GCAbortError):
            self.ps.prune(keep_hot="30d", keep_daily=30, keep_weekly=4, grace_secs=0)
        self.assertIn(ubs[0]["cas_root"]["pack_key"], self.objects.data)


class RestoreDurability(PitrFixture):
    def _spy(self):
        synced = set()
        real = os.fsync
        def spy(fd):
            synced.add(os.path.realpath(f"/proc/self/fd/{fd}"))
            return real(fd)
        return synced, spy

    def test_extract_fsyncs_every_file_and_dir_before_publish(self):
        self.snap("1")
        out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "r"
        synced, spy = self._spy()
        seen_at_rename = {}
        real_rename = os.rename
        def rename(a, b):
            seen_at_rename[b] = set(synced)
            return real_rename(a, b)
        with mock.patch.object(pl.os, "fsync", spy), mock.patch.object(pl.os, "rename", rename):
            self.ps.restore("latest", to_dir=str(out))
        before = seen_at_rename[str(out)]
        staged_names = {os.path.basename(p) for p in before}
        self.assertTrue({"f1.txt", "g1", "sub"} <= staged_names, staged_names)
        self.assertIn(os.path.realpath(str(out.parent)), synced)   # rename itself persisted


class DirectoryFsync(unittest.TestCase):
    def test_eio_on_directory_fsync_is_raised(self):
        d = self.enterContext(tempfile.TemporaryDirectory())
        real = os.fsync
        def failing(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "I/O error")
            return real(fd)
        with mock.patch.object(ws.os, "fsync", failing):
            with self.assertRaises(OSError):
                ws.write_json_atomic(os.path.join(d, "x.json"), {"a": 1})

    def test_unsupported_directory_fsync_is_tolerated(self):
        d = self.enterContext(tempfile.TemporaryDirectory())
        real = os.fsync
        def unsupported(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EINVAL, "not supported")
            return real(fd)
        with mock.patch.object(ws.os, "fsync", unsupported):
            ws.write_json_atomic(os.path.join(d, "x.json"), {"a": 1})
        self.assertEqual(json.loads(Path(d, "x.json").read_text()), {"a": 1})


class RegistryPermissions(unittest.TestCase):
    def test_new_registry_levels_are_private_under_umask_022(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        os.chmod(root, 0o755)
        leaf = os.path.join(root, "grail-state-1", "host")
        old = os.umask(0o022)
        try:
            ws.ensure_registry_dir(leaf)
        finally:
            os.umask(old)
        self.assertEqual(stat.S_IMODE(os.stat(leaf).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.dirname(leaf)).st_mode), 0o700)

    def test_existing_world_readable_registry_is_tightened(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        leaf = os.path.join(root, "reg")
        os.mkdir(leaf, 0o755)
        os.chmod(leaf, 0o755)
        ws.ensure_registry_dir(leaf)
        self.assertEqual(stat.S_IMODE(os.stat(leaf).st_mode), 0o700)

    def test_registry_owned_by_another_user_is_refused(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        leaf = os.path.join(root, "reg")
        os.mkdir(leaf, 0o700)
        with mock.patch.object(ws.os, "getuid", return_value=os.getuid() + 1):
            with self.assertRaises(PermissionError):
                ws.ensure_registry_dir(leaf)


class ChildEnvironment(unittest.TestCase):
    SECRETS = {"GRAIL_BUNDLE": "x", "GRAIL_MASTER_KEY": "x", "ZEROFS_PASSWORD": "x", "BOT_WS_PASSWORD": "x",
               "BOT_WS_PASSWORD_VOL": "x", "ZEROFS_PASSWORD_OTHER": "x", "BOT_WS_ACCESS_KEY": "x",
               "BOT_WS_SECRET_KEY": "x", "AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x"}

    def test_sanitized_env_drops_keys_and_passwords_keeps_the_rest(self):
        with mock.patch.dict(os.environ, dict(self.SECRETS, PATH="/bin", HOME="/h", AWS_REGION="auto")):
            env = ws.sanitized_child_env()
        self.assertFalse(set(self.SECRETS) & set(env))
        self.assertEqual((env["PATH"], env["HOME"], env["AWS_REGION"]), ("/bin", "/h", "auto"))

    def test_bot_ws_watchdog_spawn_uses_sanitized_env(self):
        bot = base.bot
        log = os.path.join(self.enterContext(tempfile.TemporaryDirectory()), "wd.log")
        with mock.patch.dict(os.environ, self.SECRETS), \
                mock.patch.object(bot.subprocess, "Popen") as popen:
            popen.return_value.pid = 1
            bot.spawn_watchdog("/nonexistent/state.json", log)
        env = popen.call_args.kwargs["env"]
        self.assertFalse(set(self.SECRETS) & set(env))


if __name__ == "__main__":
    unittest.main(verbosity=2)

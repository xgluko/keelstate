#!/usr/bin/env python3
"""Tests for opt-in retention of replication daemon snapshots; in-memory fakes only."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import zfs_gate_hermetic  # noqa: F401
import test_zfs_repl_data_audit as audit
from backends import BackendConfigError, BackendIOError, ZfsCmdResult
from backends.zfs_daemon import ZfsReplicationDaemon


class TestDaemonRetention(unittest.TestCase):
    def setUp(self):
        self.f = audit.Base()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.f.src = self.f.storage.runner
        self.wrap(self.f.src)
        self.wrap(self.f.dst)

    def wrap(self, runner):
        original = runner.run

        def run(cmd, **kw):
            argv = list(cmd)
            if argv[:2] == ["zfs", "list"] and "name,guid,userrefs,clones" in argv:
                runner.history.append((argv, False))
                if runner.fail_hook:
                    h = runner.fail_hook(argv)
                    if h is not None:
                        return ZfsCmdResult(returncode=h[0], stdout=h[1], stderr=h[2])
                lines = []
                for n, p in runner.snapshots.items():
                    if n.startswith(argv[-1] + "@"):
                        lines.append(f"{n}\t{p['guid']}\t{len(runner.holds.get(n, set()))}\t{p.get('clones', '-')}")
                return ZfsCmdResult(returncode=0, stdout="\n".join(lines) + ("\n" if lines else ""), stderr="")
            if argv[:2] == ["zfs", "get"] and "guid,userrefs,clones" in argv:
                runner.history.append((argv, False))
                n = argv[-1]
                p = runner.snapshots.get(n)
                if p is None:
                    return ZfsCmdResult(returncode=1, stdout="", stderr="dataset does not exist")
                return ZfsCmdResult(returncode=0,
                                    stdout=f"{p['guid']}\n{len(runner.holds.get(n, set()))}\n{p.get('clones', '-')}\n",
                                    stderr="")
            if argv[:2] == ["zfs", "destroy"] and "@" in argv[-1]:
                p = runner.snapshots.get(argv[-1])
                if p and p.get("clones", "-") != "-":
                    return ZfsCmdResult(returncode=1, stdout="", stderr="snapshot has dependent clones")
            return original(cmd, **kw)

        runner.run = run

    def daemon(self, **kw):
        return ZfsReplicationDaemon(dataset="bot", src_storage=self.f.storage, dst_ds=self.f.dd,
                                    peer_id="peer", replicator=self.f.repl, **kw)

    def cycle(self, d):
        r = d.run_once()
        return r["snapshot"].split("@", 1)[-1]

    def setup_history(self, n=6):
        d = self.daemon()
        return d, [self.cycle(d) for _ in range(n)]

    def exists(self, short):
        return (f"{self.f.ds}@{short}" in self.f.src.snapshots,
                f"{self.f.dd}@{short}" in self.f.dst.snapshots)

    def destroys(self):
        return [c for r in (self.f.src, self.f.dst) for c, _ in r.history if c[:2] == ["zfs", "destroy"] and "@" in c[-1]]

    def test_default_off(self):
        d, snaps = self.setup_history(4)
        r = d.run_once()
        self.assertNotIn("retention", r)
        self.assertEqual(self.destroys(), [])
        for s in snaps:
            self.assertEqual(self.exists(s), (True, True))

    def test_removes_old_cycle_snapshots_and_keeps_newest(self):
        d, snaps = self.setup_history(4)
        manual = [
            "manual",
            "ks-pitr-hot-e1-g1-20260101T000000Z",
            "ks-handover-t1-1234567890",
            "ks-pre-restore-e1-20260101T000000Z",
            "ks-repl-20260101T000000Z",
        ]
        for i, m in enumerate(manual):
            g = str(9000 + i)
            for runner, ds in ((self.f.src, self.f.ds), (self.f.dst, self.f.dd)):
                runner.snapshots = self.insert_first(runner.snapshots, f"{ds}@{m}", g)
        d.retention_keep = 3
        current = self.cycle(d)
        self.assertTrue(d.last_result["retention"]["ok"], d.last_result)
        for s in snaps[:2]:
            self.assertEqual(self.exists(s), (False, False))
        for s in snaps[2:] + [current] + manual:
            self.assertEqual(self.exists(s), (True, True), s)

    @staticmethod
    def insert_first(store, name, guid):
        out = {name: {"name": name, "creation": "1", "guid": guid, "clones": "-"}}
        out.update(store)
        return out

    def test_preserves_bookmarks_of_all_peers_holds_and_clones(self):
        d, snaps = self.setup_history(8)
        src, dst = self.f.src, self.f.dst
        s0 = f"{self.f.ds}@{snaps[0]}"
        bm = f"{self.f.ds}#ks-repl-other-g1"
        src.bookmarks[bm] = {"name": bm, "guid": src.snapshots[s0]["guid"]}
        d1 = f"{self.f.dd}@{snaps[1]}"
        dbm = f"{self.f.dd}#downstream"
        dst.bookmarks[dbm] = {"name": dbm, "guid": dst.snapshots[d1]["guid"]}
        src.holds.setdefault(f"{self.f.ds}@{snaps[2]}", set()).add("user:pin")
        dst.holds.setdefault(f"{self.f.dd}@{snaps[3]}", set()).add("ks:pin")
        dst.snapshots[f"{self.f.dd}@{snaps[4]}"]["clones"] = "ks_b/clone"
        d.retention_keep = 1
        current = self.cycle(d)
        self.assertTrue(d.last_result["retention"]["ok"], d.last_result)
        for s in snaps[:5] + [current]:
            self.assertEqual(self.exists(s), (True, True), s)
        for s in snaps[5:]:
            self.assertEqual(self.exists(s), (False, False), s)
        # The remaining replication base still supports the next incremental cycle.
        self.assertTrue(d.run_once()["ok"])
        self.assertIn("-i", self.f.calls[-1][0])

    def test_preserves_common_base_without_bookmarks(self):
        # Direct planner call: the common base is protected even if no bookmark exists.
        from backends.zfs_repl_retention import plan_retention
        d, snaps = self.setup_history(3)
        self.f.src.bookmarks.clear()
        extra = "ks-repl-20990101T000000Z-9-abcdef"
        name = f"{self.f.ds}@{extra}"
        self.f.src.snapshots[name] = {"name": name, "guid": "99999", "clones": "-"}
        # Simulate a current snapshot older than the latest common snapshot.
        guid0 = self.f.src.snapshots[f"{self.f.ds}@{snaps[0]}"]["guid"]
        p = plan_retention(src_runner=self.f.src, dst_runner=self.f.dst, src_ds=self.f.ds,
                           dst_ds=self.f.dd, keep=1, current_guid=guid0)
        self.assertEqual(p["candidates"], [])
        self.assertEqual(p["skipped"][f"{self.f.ds}@{snaps[-1]}"], "protected")
        self.assertIn(name, p["skipped"])

    def test_dry_run_reports_and_changes_nothing(self):
        d, snaps = self.setup_history(4)
        d.retention_keep = 2
        d.retention_dry_run = True
        current = self.cycle(d)
        r = d.last_result["retention"]
        self.assertTrue(r["ok"], r)
        self.assertTrue(r["dry_run"])
        self.assertEqual(r["destroyed"], [])
        self.assertEqual(set(r["would_destroy"]),
                         {n for s in snaps[:3] for n in (f"{self.f.ds}@{s}", f"{self.f.dd}@{s}")})
        self.assertEqual(self.destroys(), [])
        for s in snaps + [current]:
            self.assertEqual(self.exists(s), (True, True))

    def test_unreadable_metadata_prevents_all_deletions(self):
        d, snaps = self.setup_history(4)
        d.retention_keep = 1
        self.f.dst.fail_hook = lambda c: (1, "", "permission denied") if c[:2] == ["zfs", "holds"] else None
        d.run_once()
        self.assertFalse(d.last_result["retention"]["ok"])
        self.assertEqual(self.destroys(), [])
        self.f.dst.fail_hook = lambda c: (1, "", "permission denied") if c[:2] == ["zfs", "list"] and "bookmark" in c else None
        from backends.zfs_repl_retention import apply_retention
        current = self.f.dst.snapshots[f"{self.f.dd}@{snaps[-1]}"]["guid"]
        with self.assertRaises(BackendIOError):
            apply_retention(src_runner=self.f.src, dst_runner=self.f.dst, src_ds=self.f.ds, dst_ds=self.f.dd,
                            keep=1, current_guid=current)
        self.assertEqual(self.destroys(), [])

    def test_partial_receive_and_writable_destination_prevent_deletion(self):
        from backends.zfs_repl_retention import apply_retention
        d, snaps = self.setup_history(3)
        current = self.f.dst.snapshots[f"{self.f.dd}@{snaps[-1]}"]["guid"]
        kw = dict(src_runner=self.f.src, dst_runner=self.f.dst, src_ds=self.f.ds, dst_ds=self.f.dd,
                  keep=1, current_guid=current)
        self.f.dst.datasets[self.f.dd]["receive_resume_token"] = "tok:pending"
        with self.assertRaises(BackendIOError):
            apply_retention(**kw)
        self.f.dst.datasets[self.f.dd].update(receive_resume_token="-", mounted="yes", readonly="off")
        with self.assertRaises(BackendIOError):
            apply_retention(**kw)
        self.assertEqual(self.destroys(), [])

    def test_hold_added_after_planning_is_respected(self):
        d, snaps = self.setup_history(3)
        d.retention_keep = 1
        target = f"{self.f.ds}@{snaps[0]}"
        dst_target = f"{self.f.dd}@{snaps[0]}"

        seen = [0]

        def hook(c):
            if c == ["zfs", "holds", "-H", target]:
                seen[0] += 1
                if seen[0] == 2:
                    self.f.src.holds.setdefault(target, set()).add("late:hold")
            return None

        self.f.src.fail_hook = hook
        d.run_once()
        self.assertIn(target, self.f.src.snapshots)
        self.assertIn(dst_target, self.f.dst.snapshots)

    def test_unreplicated_snapshot_and_failed_cycle_are_kept(self):
        d, snaps = self.setup_history(1)
        orphan = "ks-repl-20200101T000000Z-1-abcdef"
        name = f"{self.f.ds}@{orphan}"
        self.f.src.snapshots = self.insert_first(self.f.src.snapshots, name, "88888")
        d.retention_keep = 1
        original = self.f.repl.pipe_fn

        def fail(*a, **kw):
            raise BackendIOError("offline")

        self.f.repl.pipe_fn = fail
        with self.assertRaises(BackendIOError):
            d.run_once()
        self.assertEqual(self.destroys(), [])
        self.f.repl.pipe_fn = original
        d.run_once()
        self.assertIn(name, self.f.src.snapshots)

    def test_destination_delete_failure_keeps_source_copy(self):
        d, snaps = self.setup_history(3)
        d.retention_keep = 1
        self.f.dst.fail_hook = lambda c: (1, "", "busy") if c[:2] == ["zfs", "destroy"] else None
        d.run_once()
        self.assertFalse(d.last_result["retention"]["ok"])
        for s in snaps:
            self.assertEqual(self.exists(s), (True, True))

    def test_changed_witness_prevents_deletion(self):
        d, snaps = self.setup_history(3)
        d.retention_keep = 1
        from backends.zfs_repl_retention import apply_retention
        from backends import BackendEpochConflictError

        def fence():
            raise BackendEpochConflictError("changed")

        current = self.f.dst.snapshots[f"{self.f.dd}@{snaps[-1]}"]["guid"]
        r = apply_retention(src_runner=self.f.src, dst_runner=self.f.dst, src_ds=self.f.ds, dst_ds=self.f.dd,
                            keep=1, current_guid=current, fence_check=fence)
        self.assertFalse(r["ok"])
        self.assertEqual(self.destroys(), [])

    def test_invalid_configuration(self):
        for kw in ({"retention_keep": 0}, {"retention_keep": -1}, {"retention_keep": True},
                   {"retention_keep": "2"}, {"retention_dry_run": True}):
            with self.subTest(kw=kw), self.assertRaises(BackendConfigError):
                self.daemon(**kw)

    def test_cli_options(self):
        import grailctl_cli
        parser = grailctl_cli.build_parser()
        base = ["repl-daemon", "--dataset", "bot", "--dst-dataset", "ks_b/bot", "--peer-id", "peer"]
        a = parser.parse_args(base)
        self.assertIsNone(a.retention_keep)
        self.assertFalse(a.retention_dry_run)
        a = parser.parse_args(base + ["--retention-keep", "4", "--retention-dry-run"])
        self.assertEqual(a.retention_keep, 4)
        self.assertTrue(a.retention_dry_run)


if __name__ == "__main__":
    unittest.main()

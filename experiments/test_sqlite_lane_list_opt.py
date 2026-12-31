
#!/usr/bin/env python3
"""The SQLite lane skips redundant WAL reconciliation only while its own state is unchanged."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_sqlite_lane_review as review

SimulatedCrash = review.SimulatedCrash


class ListOptimizationTests(review.ReviewTests):
    # Reuse the fixture without rerunning inherited tests (filtered in load_tests below).
    def setUp(self):
        super().setUp()
        self.lists = 0
        original = self.store.client.request

        def request(method, key="", body=b"", query=None, extra_headers=None):
            if method == "GET" and not key:
                self.lists += 1
            return original(method, key, body, query, extra_headers)

        self.store.client.request = request
        self.next_id = 2

    def change(self, reset=False):
        self.add(self.next_id, reset=reset)
        self.next_id += 1

    def sync(self, sh):
        self.change()
        before = self.lists
        result = sh.sync_once()
        return result, self.lists - before

    def assert_restored(self):
        self.restore()
        self.assertEqual(self.rows(), self.source_rows())

    def test_continuous_watch_appends_without_repeated_lists(self):
        sh = self.shipper()
        sh.sync_once()
        for _ in range(5):
            r, lists = self.sync(sh)
            self.assertEqual((r["action"], r["puts"], lists), ("wal_delta", 1, 0))
        before = self.lists
        self.assertEqual(sh.sync_once()["action"], "noop")
        self.assertEqual(self.lists, before)
        self.assertEqual(self.sync(sh)[1], 0)
        self.assert_restored()

    def test_new_process_lists_once_before_appending(self):
        first = self.shipper()
        first.sync_once()
        self.sync(first)
        restarted = self.shipper()
        self.assertEqual(self.sync(restarted)[1], 1)
        self.assertEqual(self.sync(restarted)[1], 0)
        self.assert_restored()

    def test_rewound_disk_state_is_detected_by_running_shipper(self):
        sh = self.shipper()
        sh.sync_once()
        old = Path(self.state).read_text()
        self.sync(sh)
        self.assertEqual(self.sync(sh)[1], 0)
        Path(self.state).write_text(old)
        # Another writer restored the old state and created a newer generation.
        other = self.shipper()
        self.change(reset=True)
        self.assertEqual(other.sync_once()["generation"], 2)
        r, lists = self.sync(sh)
        self.assertGreaterEqual(lists, 1)
        self.assertEqual(r["generation"], 3)
        self.assert_restored()

    def test_same_generation_rewind_after_restart(self):
        sh = self.shipper()
        sh.sync_once()
        self.sync(sh)
        old = Path(self.state).read_text()
        self.sync(sh)
        previous = dict(self.store.client.objects)
        Path(self.state).write_text(old)
        r, lists = self.sync(self.shipper())
        self.assertEqual(r["generation"], 2)
        self.assertGreaterEqual(lists, 1)
        for k, v in previous.items():
            self.assertEqual(self.store.client.objects[k], v)
        self.assert_restored()

    def test_missing_or_changed_local_state_forces_list(self):
        for mutation in ("disk", "missing", "memory"):
            with self.subTest(mutation=mutation):
                sh = self.shipper()
                sh.sync_once()
                self.sync(sh)
                if mutation == "disk":
                    # Rewriting the file, even with identical JSON, invalidates the marker.
                    data = Path(self.state).read_bytes()
                    tmp = self.state + ".external"
                    Path(tmp).write_bytes(data)
                    os.replace(tmp, self.state)
                elif mutation == "missing":
                    os.unlink(self.state)
                else:
                    sh.state["total_puts"] = int(sh.state.get("total_puts", 0)) + 1
                # An idle cycle must not make the changed state trusted again.
                sh_lists = self.lists
                self.assertEqual(sh.sync_once()["action"], "noop")
                self.assertEqual(self.lists, sh_lists)
                remote_base = f"{sh._gen_prefix(int(sh.state['generation']))}/base.db.z"
                self.store.client.objects.pop(remote_base)
                r, lists = self.sync(sh)
                self.assertGreaterEqual(lists, 1)
                self.assertIn(r["action"], ("base_snapshot", "base_and_wal"))

    def test_ambiguous_put_failure_forces_reconciliation(self):
        for error in (RuntimeError("connection lost"), SimulatedCrash()):
            with self.subTest(error=type(error).__name__):
                sh = self.shipper()
                sh.sync_once()
                r, _ = self.sync(sh)
                gen = r["generation"]
                original = sh._put_object

                def ambiguous(key, data, **kw):
                    original(key, data, **kw)
                    raise error

                self.change()
                with mock.patch.object(sh, "_put_object", side_effect=ambiguous):
                    with self.assertRaises(type(error)):
                        sh.sync_once()
                previous = dict(self.store.client.objects)
                r, lists = self.sync(sh)
                self.assertGreaterEqual(lists, 1)
                self.assertEqual(r["generation"], gen + 1)
                for k, v in previous.items():
                    self.assertEqual(self.store.client.objects[k], v)
                self.assertEqual(self.sync(sh)[1], 0)
                self.assert_restored()

    def test_failed_state_save_forces_reconciliation(self):
        sh = self.shipper()
        sh.sync_once()
        self.change()
        with mock.patch.object(sh, "_save_state", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                sh.sync_once()
        r, lists = self.sync(sh)
        self.assertGreaterEqual(lists, 1)
        self.assertEqual(self.sync(sh)[1], 0)
        self.assert_restored()

    def test_failed_list_is_not_cached(self):
        self.shipper().sync_once()
        sh = self.shipper()
        self.store.client.fail = lambda method, key: (503, None, b"") if method == "GET" and not key else None
        self.change()
        with self.assertRaises(Exception):
            sh.sync_once()
        self.store.client.fail = None
        r, lists = self.sync(sh)
        self.assertEqual((r["action"], lists), ("wal_delta", 1))
        self.assert_restored()

    def test_owner_change_still_fences_cached_shipper(self):
        sh = self.shipper()
        sh.sync_once()
        self.sync(sh)
        previous = dict(self.store.client.objects)
        self.store.owner = {"owner": "host-b", "epoch": 2}
        self.change()
        with self.assertRaises(Exception) as cm:
            sh.sync_once()
        self.assertEqual(getattr(cm.exception, "reason", None), "fenced")
        self.assertEqual(self.store.client.objects, previous)

    def test_forked_process_rechecks_remote_lane(self):
        sh = self.shipper()
        sh.sync_once()
        self.sync(sh)
        with mock.patch("sqlite_lane.os.getpid", return_value=os.getpid() + 100000):
            self.assertEqual(self.sync(sh)[1], 1)


def load_tests(loader, tests, pattern):
    names = sorted(n for n in ListOptimizationTests.__dict__ if n.startswith("test_"))
    return unittest.TestSuite(ListOptimizationTests(n) for n in names)


if __name__ == "__main__":
    with _proc.session():
        suite = load_tests(unittest.TestLoader(), None, None)
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        sys.exit(0 if result.wasSuccessful() else 1)

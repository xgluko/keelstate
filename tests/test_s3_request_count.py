#!/usr/bin/env python3
"""record_flush can reuse the pre-flush owner read without weakening fencing.

Run: python3 tests/test_s3_request_count.py
"""
import json
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import s3_epoch  # noqa: E402


class FakeClient:
    """In-memory owner.json with ETag and If-Match semantics; counts requests."""

    def __init__(self, rec):
        self.body = json.dumps(rec).encode()
        self.etag = "e1"
        self.n = 0
        self.calls = []
        self.before_put = None

    def request(self, method, key, body=b"", extra_headers=None, **kw):
        self.calls.append(method)
        if method == "GET":
            return 200, self.etag, self.body
        if method == "PUT":
            if self.before_put:
                hook, self.before_put = self.before_put, None
                hook(self)
            want = (extra_headers or {}).get("If-Match", "").strip('"')
            if want != self.etag:
                return 412, None, b""
            self.body = body
            self.n += 1
            self.etag = f"e{self.n + 1}"
            return 200, self.etag, b""
        raise AssertionError(method)

    def set(self, rec):
        self.body = json.dumps(rec).encode()
        self.n += 1
        self.etag = f"x{self.n}"


REC = {"dataset": "ds", "owner": "host-a", "epoch": 3, "generation": 7}


class RecordFlushReuse(unittest.TestCase):
    def store(self, rec=REC):
        c = FakeClient(dict(rec))
        return c, s3_epoch.EpochStore(c, base_prefix="p")

    def test_reuse_saves_one_get(self):
        c, st = self.store()
        cur = st.get_owner("ds")
        c.calls.clear()
        out = st.record_flush("ds", "host-a", 3, initial_owner=cur)
        self.assertEqual(c.calls, ["PUT"])
        self.assertEqual(out["generation"], 8)

    def test_legacy_call_unchanged(self):
        c, st = self.store()
        st.record_flush("ds", "host-a", 3)
        self.assertEqual(c.calls, ["GET", "PUT"])

    def test_takeover_during_flush_is_fenced(self):
        c, st = self.store()
        cur = st.get_owner("ds")
        c.set(dict(REC, owner="host-b", epoch=4))
        with self.assertRaises(s3_epoch.EpochConflictError):
            st.record_flush("ds", "host-a", 3, initial_owner=cur)
        self.assertEqual(json.loads(c.body)["owner"], "host-b")

    def test_benign_etag_change_falls_back_to_fresh_read(self):
        c, st = self.store()
        cur = st.get_owner("ds")
        c.set(dict(REC, password_verifier="v2"))
        out = st.record_flush("ds", "host-a", 3, initial_owner=cur)
        self.assertEqual(out["password_verifier"], "v2")
        self.assertEqual(json.loads(c.body)["generation"], 8)

    def test_takeover_racing_fallback_put_is_fenced(self):
        c, st = self.store()
        cur = st.get_owner("ds")
        c.set(dict(REC, note="benign"))
        c.calls.clear()
        # First PUT loses (stale ETag), re-read is benign, then a takeover lands before the retry PUT.
        original = c.request
        state = {"puts": 0}

        def request(method, key, body=b"", extra_headers=None, **kw):
            if method == "PUT":
                state["puts"] += 1
                if state["puts"] == 2:
                    c.set(dict(REC, owner="host-b", epoch=4))
            return original(method, key, body=body, extra_headers=extra_headers, **kw)

        c.request = request
        with self.assertRaises(s3_epoch.EpochConflictError):
            st.record_flush("ds", "host-a", 3, initial_owner=cur)
        self.assertEqual(json.loads(c.body)["owner"], "host-b")

    def test_malformed_epoch_after_conflict_is_fenced(self):
        c, st = self.store()
        cur = st.get_owner("ds")
        c.set(dict(REC, epoch="not-a-number"))
        with self.assertRaises(s3_epoch.EpochConflictError):
            st.record_flush("ds", "host-a", 3, initial_owner=cur)

    def test_mismatched_initial_owner_is_ignored(self):
        c, st = self.store()
        stale = (dict(REC, epoch=2), "e1")
        st.record_flush("ds", "host-a", 3, initial_owner=stale)
        self.assertEqual(c.calls, ["GET", "PUT"])


class CostEstimate(unittest.TestCase):
    def test_estimate_cli(self):
        out = subprocess.run([sys.executable, str(ROOT / "bench" / "s3_request_count.py"),
                              "--estimate", "1000000", "10000000", "100"],
                             capture_output=True, text=True, timeout=30, check=True).stdout
        est = json.loads(out)
        self.assertAlmostEqual(est["storage_usd"], 1.85)
        self.assertAlmostEqual(est["class_a_usd"], 4.5)
        self.assertAlmostEqual(est["class_b_usd"], 3.6)


if __name__ == "__main__":
    unittest.main()

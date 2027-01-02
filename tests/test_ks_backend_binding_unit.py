"""Round 12: ks_backend binding (migrate patch 0002) must fail closed on an unreadable owner record."""
import os, sys, unittest
from unittest import mock
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lib"))
import grailctl_cli as g

CFG = {"s3_endpoint": "http://127.0.0.1:1", "s3_url": "s3://b/p", "backend": "zfs", "ks_backend_guard": True}


class BindingTest(unittest.TestCase):
    def run_with(self, result=None, exc=None, cfg=CFG):
        store = mock.Mock()
        if exc:
            store.get_owner.side_effect = exc
        else:
            store.get_owner.return_value = result
        with mock.patch.object(g, "_make_epoch_store", return_value=store):
            g._enforce_ks_backend_binding(cfg, "d1", "promote")

    def test_unreadable_record_refused(self):
        with self.assertRaises(g.GrailError) as cm:
            self.run_with(exc=OSError("s3 down"))
        self.assertEqual(cm.exception.reason, "backend_binding_unreadable")

    def test_other_backend_refused(self):
        with self.assertRaises(g.GrailError) as cm:
            self.run_with(result=({"owner": "h", "ks_backend": "s3_zerofs"}, "e"))
        self.assertEqual(cm.exception.reason, "backend_mismatch")

    def test_migration_freeze_refused(self):
        with self.assertRaises(g.GrailError) as cm:
            self.run_with(result=({"owner": "ks-migration:x"}, "e"))
        self.assertEqual(cm.exception.reason, "migration_in_progress")

    def test_same_backend_and_legacy_allowed(self):
        self.run_with(result=({"owner": "h", "ks_backend": "zfs"}, "e"))
        self.run_with(result=({"owner": "h"}, "e"))
        self.run_with(result=(None, None))

    def test_no_s3_configured_skips(self):
        self.run_with(exc=OSError("must not be called"), cfg={"backend": "zfs"})

    def test_guard_off_by_default_matches_main(self):
        off = {k: v for k, v in CFG.items() if k != "ks_backend_guard"}
        self.run_with(exc=OSError("must not be called"), cfg=off)
        self.run_with(result=({"owner": "ks-migration:x", "ks_backend": "s3_zerofs"}, "e"), cfg=off)
        self.assertFalse(g._ks_guard_enabled(None))
        self.assertTrue(g._ks_guard_enabled("1"))


if __name__ == "__main__":
    unittest.main()

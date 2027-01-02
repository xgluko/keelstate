import io
import os
import sys
import tarfile
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_ks_migrate_round2 import mv  # noqa: E402


def _tar(entries):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, kind, val in entries:
            ti = tarfile.TarInfo(name)
            if kind == "sym":
                ti.type = tarfile.SYMTYPE
                ti.linkname = val
                tf.addfile(ti)
            elif kind == "dir":
                ti.type = tarfile.DIRTYPE
                tf.addfile(ti)
            else:
                data = val.encode()
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


class SidecarExtractTest(unittest.TestCase):
    def _extract(self, data, dest):
        with tarfile.open(fileobj=io.BytesIO(data), mode="r") as tf:
            mv._extract_sidecar_entries(tf, dest)

    def test_absolute_and_outward_symlinks_are_preserved_verbatim(self):
        data = _tar([
            (".venv/bin", "dir", None),
            (".venv/bin/python", "sym", "/usr/bin/python3"),
            ("node_modules/.bin/tool", "sym", "../../../shared/tool.js"),
            ("note.tmp", "file", "x"),
        ])
        with tempfile.TemporaryDirectory() as d:
            self._extract(data, d)
            self.assertTrue(os.path.islink(os.path.join(d, ".venv/bin/python")))
            self.assertEqual(os.readlink(os.path.join(d, ".venv/bin/python")), "/usr/bin/python3")
            self.assertEqual(os.readlink(os.path.join(d, "node_modules/.bin/tool")), "../../../shared/tool.js")
            with open(os.path.join(d, "note.tmp")) as f:
                self.assertEqual(f.read(), "x")

    def test_traversal_member_names_are_rejected(self):
        for bad in ("../escape", "/abs", "a/../../escape"):
            with tempfile.TemporaryDirectory() as d:
                with self.assertRaises(mv.VerificationError, msg=bad):
                    self._extract(_tar([(bad, "file", "x")]), os.path.join(d, "chk") if os.mkdir(os.path.join(d, "chk")) is None else d)

    def test_member_under_symlink_parent_is_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            outside = os.path.join(d, "outside")
            os.mkdir(outside)
            chk = os.path.join(d, "chk")
            os.mkdir(chk)
            os.symlink(outside, os.path.join(chk, "lnk"))
            with self.assertRaises(mv.VerificationError):
                self._extract(_tar([("lnk/evil", "file", "x")]), chk)
            self.assertFalse(os.path.exists(os.path.join(outside, "evil")))


if __name__ == "__main__":
    unittest.main()

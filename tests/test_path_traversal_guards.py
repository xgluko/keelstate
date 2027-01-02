#!/usr/bin/env python3
"""Branch restore and fleet commands must keep untrusted names inside their roots."""
import contextlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import bot_ws_lib  # noqa: E402

FAKE = r'''#!/usr/bin/env python3
import os, sys
name = os.path.basename(sys.argv[0])
with open(os.environ["FAKE_LOG"], "a") as f:
    f.write(name + " " + " ".join(sys.argv[1:]) + "\n")
sys.exit(1)
'''


class PathTraversalGuards(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="ks-path-guard-")
        self.addCleanup(self._td.cleanup)
        self.tmp = Path(self._td.name).resolve()
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        for name in ("sudo", "mknod", "setfattr", "mount", "umount", "ssh", "tailscale", "keelstate"):
            self.fake(name, FAKE)
        self.fake("pgrep", "#!/bin/sh\nexit 1\n")
        self.log = self.tmp / "calls.log"
        self.state = self.tmp / "state"
        self.cfg = self.tmp / "cfg"
        self.imports = self.tmp / "imports"
        self.outside = self.tmp / "outside"
        for p in (self.state, self.cfg, self.imports, self.outside):
            p.mkdir()
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith(("KEELSTATE_", "GRAIL_", "BOT_WS_"))}
        self.env.update({
            "PATH": str(self.bin) + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.tmp),
            "TMPDIR": str(self.tmp),
            "FAKE_LOG": str(self.log),
            "KEELSTATE_CONFIG_DIR": str(self.cfg),
            "KEELSTATE_STATE_DIR": str(self.state),
            "KEELSTATE_CONFIG": str(self.cfg / "config.json"),
            "KEELSTATE_MANIFEST": str(self.cfg / "manifest.json"),
            "KEELSTATE_IMPORT_DIR": str(self.imports),
            "KEELSTATE_TARGET_ROOT": str(self.tmp / "target"),
            "KEELSTATE_CTL": str(self.bin / "keelstate"),
        })

    def fake(self, name, body):
        p = self.bin / name
        p.write_text(body)
        p.chmod(0o755)

    def calls(self):
        return self.log.read_text() if self.log.exists() else ""

    def run_script(self, name, *args):
        return subprocess.run(["bash", str(ROOT / "fleet" / name), *args], env=self.env,
                              cwd=self.tmp, capture_output=True, text=True, timeout=30)

    @contextlib.contextmanager
    def overlay(self, manifest, links=None):
        with tempfile.TemporaryDirectory(dir=self.tmp) as d:
            base = Path(d)
            src = base / "delta"
            upper = base / "u" / "upper"
            (src / "files").mkdir(parents=True)
            upper.mkdir(parents=True)
            (src / "files" / "regular.txt").write_text("content")
            for name, target in (links or {}).items():
                (src / "files" / name).symlink_to(target)
            (src / "delta_manifest.json").write_text(json.dumps(manifest))
            privileged = []

            def run(argv, **kw):
                privileged.append(list(argv))
                return subprocess.CompletedProcess(argv, 0)

            with contextlib.ExitStack() as st:
                st.enter_context(mock.patch.object(bot_ws_lib.subprocess, "run", side_effect=run))
                st.enter_context(mock.patch.object(
                    bot_ws_lib.os, "mknod", side_effect=lambda p, *a, **k: privileged.append(["mknod", str(p)])))
                # Refuse filesystem mutations outside this test's temporary tree,
                # including through symlinks, even if the code under test regresses.
                def guard(fn, second=False):
                    def wrapped(*a, **k):
                        path = a[1] if second else a[0]
                        resolved = os.path.realpath(os.fspath(path))
                        parent = os.path.realpath(os.path.dirname(os.path.abspath(os.fspath(path))))
                        for candidate in (resolved, parent):
                            if os.path.commonpath([str(self.tmp), candidate]) != str(self.tmp):
                                raise AssertionError("test path escaped its temporary directory: " + candidate)
                        return fn(*a, **k)
                    return wrapped
                for name in ("mkdir", "unlink", "remove", "makedirs", "chmod"):
                    st.enter_context(mock.patch.object(bot_ws_lib.os, name, side_effect=guard(getattr(os, name))))
                st.enter_context(mock.patch.object(bot_ws_lib.os, "symlink", side_effect=guard(os.symlink, second=True)))
                yield src, upper, base, privileged

    def test_overlay_rejects_unsafe_manifest_paths_before_writing(self):
        for sudo in (True, False):
            for field in ("whiteouts", "opaque_dirs"):
                with tempfile.TemporaryDirectory(dir=self.tmp) as d:
                    absolute = str(Path(d) / "absolute")
                    bad_values = ["../../escaped", "../sibling", absolute, ".", "", "a/../b",
                                  "nul" + chr(0), None, 7, ["x"]]
                    for bad in bad_values:
                        with self.subTest(sudo=sudo, field=field, bad=bad):
                            with self.overlay({field: ["safe/entry", bad]}) as (src, upper, base, priv):
                                with self.assertRaises(ValueError):
                                    bot_ws_lib.restore_overlay_upper(str(src), str(upper), use_sudo=sudo)
                                self.assertEqual(priv, [])
                                self.assertEqual(list(upper.iterdir()), [])
                                self.assertEqual(sorted(p.name for p in base.iterdir()), ["delta", "u"])
                                self.assertEqual([p.name for p in upper.parent.iterdir()], ["upper"])
                    self.assertFalse(Path(absolute).exists())

    def test_overlay_rejects_malformed_lists(self):
        for field in ("whiteouts", "opaque_dirs"):
            for bad in ("abc", {"a": 1}, None):
                with self.subTest(field=field, bad=bad):
                    with self.overlay({field: bad}) as (src, upper, base, priv):
                        with self.assertRaises(ValueError):
                            bot_ws_lib.restore_overlay_upper(str(src), str(upper), use_sudo=True)
                        self.assertEqual(priv, [])
                        self.assertEqual(list(upper.iterdir()), [])

    def test_overlay_does_not_follow_restored_symlink_parents(self):
        cases = [
            {"whiteouts": ["link/child"]},
            {"whiteouts": ["link/nested/child"]},
            {"opaque_dirs": ["link/child"]},
            {"opaque_dirs": ["link"]},
        ]
        for sudo in (True, False):
            for manifest in cases:
                with self.subTest(sudo=sudo, manifest=manifest):
                    victim = self.outside / "child"
                    victim.write_text("keep")
                    with self.overlay(manifest, links={"link": str(self.outside)}) as (src, upper, base, priv):
                        with self.assertRaises(ValueError):
                            bot_ws_lib.restore_overlay_upper(str(src), str(upper), use_sudo=sudo)
                        self.assertEqual(priv, [])
                    self.assertEqual(victim.read_text(), "keep")
                    self.assertEqual([p.name for p in self.outside.iterdir()], ["child"])

    def test_overlay_restores_legitimate_entries(self):
        manifest = {"whiteouts": ["gone", "sub/old", "..notes", "back\\slash"],
                    "opaque_dirs": ["opq", "sub/opq2"]}
        for sudo in (True, False):
            with self.subTest(sudo=sudo):
                with self.overlay(manifest, links={"link": "regular.txt"}) as (src, upper, base, priv):
                    out = bot_ws_lib.restore_overlay_upper(str(src), str(upper), use_sudo=sudo)
                    self.assertEqual(out, manifest)
                    self.assertEqual((upper / "regular.txt").read_text(), "content")
                    self.assertEqual(os.readlink(upper / "link"), "regular.txt")
                    self.assertTrue((upper / "opq").is_dir())
                    self.assertTrue((upper / "sub" / "opq2").is_dir())
                    expected_whiteouts = [str(upper / n) for n in manifest["whiteouts"]]
                    if sudo:
                        got = [c[3] for c in priv if c[2] == "mknod"]
                    else:
                        got = [c[1] for c in priv if c[0] == "mknod"]
                    self.assertEqual(got, expected_whiteouts)

    def bad_datasets(self):
        return [".", "..", "../outside", "../../outside", "a/../../outside", "nested/name",
                str(self.outside), "a\\..\\outside", "line\nbreak", "tab\tname"]

    def test_failover_rejects_invalid_dataset_before_cli(self):
        for action in ("promote", "failback", "pull-back", "status"):
            for ds in self.bad_datasets():
                with self.subTest(action=action, ds=ds):
                    r = self.run_script("keelstate-failover.sh", action, "--config",
                                        str(self.cfg / "config.json"), "--dataset", ds)
                    self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
                    self.assertIn("invalid dataset name", r.stderr)
                    self.assertEqual(self.calls(), "")
                    self.assertEqual(list(self.imports.iterdir()), [])
                    self.assertEqual(list(self.outside.iterdir()), [])

    def test_failover_accepts_valid_dataset_names(self):
        for ds in ("agent-a", "ws_1.2", "..notes", "zfs:dataset", "проект", "my dataset"):
            with self.subTest(ds=ds):
                r = self.run_script("keelstate-failover.sh", "pull-back", "--config",
                                    str(self.cfg / "config.json"), "--dataset", ds, "--dry-run")
                self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
                self.assertEqual(json.loads(r.stdout)["dataset"], ds)
                self.assertEqual(self.calls(), "")

    def reset_resume_state(self):
        (self.state / "watch-sync.json").write_text(json.dumps(
            {"datasets": {"agent-a": {"paused_reason": "paused"}}}))

    def test_resume_rejects_invalid_dataset_before_ack_or_state_change(self):
        for ds in self.bad_datasets():
            for confirm in ([], ["--confirm-merged"]):
                with self.subTest(ds=ds, confirm=confirm):
                    self.reset_resume_state()
                    before = (self.state / "watch-sync.json").read_bytes()
                    for parent in (self.outside, self.tmp / "imports"):
                        (parent / "pending").mkdir(exist_ok=True)
                    r = self.run_script("keelstate-sync-daemon.sh", "resume", ds, *confirm)
                    self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
                    self.assertIn("invalid dataset name", r.stderr)
                    self.assertEqual((self.state / "watch-sync.json").read_bytes(), before)
                    self.assertFalse((self.state / "resume-requests.json").exists())
                    self.assertEqual(list(self.tmp.rglob(".merged-ack")), [])
                    self.assertEqual(self.calls(), "")

    def test_resume_accepts_valid_dataset_names(self):
        for ds in ("agent-a", "..notes", "zfs:dataset", "проект"):
            with self.subTest(ds=ds):
                self.reset_resume_state()
                pending = self.imports / ds / "pending"
                pending.mkdir(parents=True, exist_ok=True)
                r = self.run_script("keelstate-sync-daemon.sh", "resume", ds)
                self.assertEqual(r.returncode, 8, r.stdout + r.stderr)
                self.assertFalse((pending / ".merged-ack").exists())
                r = self.run_script("keelstate-sync-daemon.sh", "resume", ds, "--confirm-merged")
                self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
                self.assertTrue((pending / ".merged-ack").exists())
                state = json.loads((self.state / "watch-sync.json").read_text())
                self.assertTrue(state["datasets"][ds]["resume_accept_epoch"])


if __name__ == "__main__":
    unittest.main()

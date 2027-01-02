#!/usr/bin/env python3
import contextlib
import copy
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("check_release_docs", ROOT / "scripts/check_release_docs.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

REMOTE = "https://raw.githubusercontent.com/xgluko/keelstate/main/"
PNG = b"\x89PNG\r\n\x1a\nfixture"


class ReleaseDocsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.remote = {}
        self.write("README.md", """# Keelstate
<!-- keelstate-dashboard:start -->
<img alt="Dashboard" src="docs/dashboard.svg">
| Implementation | Startup |
|---|---|
| Python | 10 ms |
| Rust | 2 ms |
<!-- keelstate-dashboard:end -->
## Measured results
Figures are for **Python and Rust v0.1.3**.
<img alt="Keelstate v0.1.3: 5 ms" src="docs/measured-results.svg">
5 ms
""")
        self.write("docs/shared-readme/template.md", "Shared template\n")
        self.write("docs/known-issues.md", "Known issues\n")
        self.write("docs/guide.md", "Guide\n")
        self.write("CHANGELOG.md", "# Changelog\n\n## [0.1.4] - 2027-01-03\n\nChanges\n")
        self.write("docs/dashboard.svg", "<svg><text>Python</text><text>10 ms</text><text>Rust</text><text>2 ms</text></svg>")
        self.write("docs/measured-results.svg", "<svg><text>Keelstate v0.1.3</text><text>5 ms</text></svg>")
        self.write("docs/rust-vs-python.png", PNG)
        self.write("docs/rust-vs-python.svg", "<svg><text>Rust vs Python</text></svg>")

    def write(self, name, data):
        p = self.root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, bytes):
            p.write_bytes(data)
        else:
            p.write_text(data, encoding="utf-8")

    def read(self, name):
        return (self.root / name).read_text(encoding="utf-8")

    def replace(self, name, old, new):
        s = self.read(name)
        self.assertIn(old, s)
        self.write(name, s.replace(old, new))

    def fetch(self, url):
        if url not in self.remote:
            raise m.CheckError(f"cannot fetch {url}")
        return self.remote[url]

    def run_cmd(self, command, version=None):
        args = ["--root", str(self.root), command] + ([version] if version else [])
        out = io.StringIO()
        original = m.Repo._fetch
        m.Repo._fetch = staticmethod(self.fetch)
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                rc = m.main(args)
        finally:
            m.Repo._fetch = original
        return rc, out.getvalue()

    def record(self, version="v0.1.4"):
        return self.root / "docs/release-review" / f"{version}.json"

    def sign(self, version="v0.1.4"):
        rc, out = self.run_cmd("init", version)
        self.assertEqual(rc, 0, out)
        data = json.loads(self.record(version).read_text())
        data["reviewed_on"] = "2027-01-03"
        for key, item in data["items"].items():
            item["status"] = "rechecked-unchanged"
            if key in m.MEASURED:
                item["measured_version"] = "v0.1.3"
                item["note"] = "Previous measurements remain valid and are labeled with their version."
        data["items"]["release_notes"]["status"] = "updated"
        self.save(data, version)
        return data

    def save(self, data, version="v0.1.4"):
        self.record(version).write_text(json.dumps(data), encoding="utf-8")

    def assert_fail(self, command, version=None, message=None):
        rc, out = self.run_cmd(command, version)
        self.assertNotEqual(rc, 0, out)
        if message:
            self.assertIn(message, out)

    def assert_ok(self, command, version=None):
        rc, out = self.run_cmd(command, version)
        self.assertEqual(rc, 0, out)

    def test_ordinary_ci_needs_no_release_record(self):
        self.assert_ok("ci")
        self.assert_fail("release", "v0.1.4", "missing release review record")

    def test_legacy_releases_are_exempt(self):
        for version in m.LEGACY:
            self.assert_ok("release", version)

    def test_complete_record_passes_and_is_version_specific(self):
        self.sign()
        self.assert_ok("release", "v0.1.4")
        self.assert_fail("release", "v0.1.5", "missing")
        self.assert_fail("release", "v0.1.4-rc.1", "missing")
        data = json.loads(self.record().read_text())
        data["version"] = "v0.1.3"
        self.save(data)
        self.assert_fail("release", "v0.1.4", "not the exact release version")

    def test_draft_and_incomplete_records_fail_release(self):
        self.assert_ok("init", "v0.1.4")
        self.assert_ok("ci")
        self.assert_fail("release", "v0.1.4", "status must be")
        self.assert_fail("init", "v0.1.4", "already exists")
        self.record().unlink()
        good = self.sign()
        for key in m.ITEMS:
            data = copy.deepcopy(good)
            del data["items"][key]
            self.save(data)
            self.assert_fail("release", "v0.1.4", f"missing required item {key}")
        for key in m.MEASURED:
            data = copy.deepcopy(good)
            data["items"][key]["measured_version"] = ""
            self.save(data)
            self.assert_fail("release", "v0.1.4", "measured_version is required")
        data = copy.deepcopy(good)
        data["items"]["dashboard"]["note"] = ""
        self.save(data)
        self.assert_fail("release", "v0.1.4", "measurements are from another version")

    def test_changes_after_signoff_invalidate_release_only(self):
        self.sign()
        self.write("docs/rust-vs-python.png", PNG + b"changed")
        self.assert_fail("release", "v0.1.4", "changed after review")
        self.assert_ok("ci")
        self.assert_ok("refresh", "v0.1.4")
        data = json.loads(self.record().read_text())
        self.assertEqual(data["items"]["rust_vs_python"]["status"], "pending")
        self.assertEqual(data["items"]["docs"]["status"], "rechecked-unchanged")
        self.assert_fail("release", "v0.1.4")

    def test_new_infographic_requires_review(self):
        data = self.sign()
        self.write("docs/blood-vs-rust.svg", "<svg><text>Blood vs Rust</text></svg>")
        self.assert_fail("release", "v0.1.4", "blood_vs_rust: file not reviewed")
        del data["items"]["dashboard"]["files"]["docs/dashboard.svg"]
        self.save(data)
        self.assert_fail("release", "v0.1.4")

    def test_stale_versions_in_svg_and_alt_text(self):
        self.replace("README.md", 'alt="Keelstate v0.1.3: 5 ms"', 'alt="Keelstate v0.1.2: 5 ms"')
        self.assert_fail("ci", message="alt text")
        self.replace("README.md", 'alt="Keelstate v0.1.2: 5 ms"', 'alt="Keelstate v0.1.3: 5 ms"')
        self.replace("docs/measured-results.svg", "v0.1.3", "v0.1.2")
        self.assert_fail("ci", message="docs/measured-results.svg: version v0.1.2")

    def test_numbers_must_match_dashboard(self):
        self.replace("README.md", "| Python | 10 ms |", "| Python | 2 ms |")
        self.replace("README.md", "| Rust | 2 ms |\n<!--", "| Rust | 10 ms |\n<!--")
        self.assert_fail("ci", message="Python / Startup")
        self.replace("README.md", "| Python | 2 ms |", "| Python | 11 ms |")
        self.assert_fail("ci", message="11 ms")

    def test_release_notes_and_malformed_records(self):
        self.sign()
        self.write("CHANGELOG.md", "# Changelog\n\n## [0.1.40]\n")
        self.assert_fail("release", "v0.1.4", "release notes have no heading")
        self.record().write_text('{"version": "v0.1.4", "version": "v0.1.4"}')
        self.assert_fail("release", "v0.1.4", "duplicate JSON key")
        self.assert_fail("release", "../../v0.1.4", "invalid version")

    def test_remote_dashboard_is_hashed_and_checked(self):
        for ext in ("svg",):
            p = self.root / f"docs/dashboard.{ext}"
            self.remote[REMOTE + "docs/dashboard/keelstate-dashboard." + ext] = p.read_bytes()
            p.unlink()
        self.remote[REMOTE + "docs/dashboard/keelstate-dashboard.png"] = PNG
        self.remote[REMOTE + "docs/shared-readme/template.md"] = b"template"
        self.remote[REMOTE + "docs/shared-readme/impl/rust.md"] = b"rust"
        (self.root / "docs/shared-readme/template.md").unlink()
        (self.root / "docs/shared-readme").rmdir()
        self.write("Cargo.toml", "")
        self.replace("README.md", 'src="docs/dashboard.svg"', 'src="' + REMOTE + 'docs/dashboard/keelstate-dashboard.png"')
        self.assert_ok("ci")
        self.sign()
        self.assert_ok("release", "v0.1.4")
        self.remote[REMOTE + "docs/dashboard/keelstate-dashboard.png"] = PNG + b"changed"
        self.assert_fail("release", "v0.1.4", "changed after review")
        del self.remote[REMOTE + "docs/dashboard/keelstate-dashboard.png"]
        self.assert_fail("ci", message="cannot fetch")


if __name__ == "__main__":
    unittest.main()

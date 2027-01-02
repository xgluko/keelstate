#!/usr/bin/env python3
"""Reproducible upgrade and rollback test between Keelstate v0.1.2 and this checkout.

Uses a private loopback rclone S3 server and the ZeroFS binary at bin/zerofs.
Fetch the pinned baseline first in a shallow clone:
  git fetch --no-tags --depth=1 origin 1ed285d6bc3b289056a6d6ee603afea566d22612
"""
import argparse
import base64
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]
BASELINE = "1ed285d6bc3b289056a6d6ee603afea566d22612"
ZEROFS = ROOT / "bin" / "zerofs"
MARKER = "KEELSTATE_UPGRADE_TEST"
DATASET = "ds"
OPTIONS = argparse.Namespace(baseline_dir=None, zerofs=str(ZEROFS))

IO_CODE = r"""
import json, os, shutil, sys
p, mode = sys.argv[1:3]
try:
    if mode == "read":
        with open(p, "rb") as f:
            sys.stdout.buffer.write(f.read())
    elif mode == "write":
        data = sys.stdin.buffer.read()
        with open(p, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
    elif mode == "delete":
        os.unlink(p)
    elif mode == "tree":
        result = {}
        import hashlib
        for base, dirs, files in os.walk(p, onerror=lambda e: (_ for _ in ()).throw(e)):
            for name in files:
                full = os.path.join(base, name)
                with open(full, "rb") as f:
                    result[os.path.relpath(full, p)] = hashlib.sha256(f.read()).hexdigest()
            for name in dirs:
                result[os.path.relpath(os.path.join(base, name), p) + "/"] = "directory"
        print(json.dumps(result, sort_keys=True))
    else:
        raise ValueError(mode)
except OSError as e:
    print(f"{type(e).__name__}: errno={e.errno}: {e}", file=sys.stderr)
    sys.exit(10)
"""


def within(path, root):
    path, root = str(path), str(root)
    return path == root or path.startswith(root.rstrip("/") + "/")


def unescape(value):
    import re
    return re.sub(re.escape(chr(92)) + r"([0-7]{3})", lambda m: chr(int(m.group(1), 8)), value)


def mounted(root):
    result = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, sep, right = line.partition(" - ")
        if sep:
            path = unescape(left.split()[4])
            fields = right.split()
            source = unescape(fields[1]) if len(fields) > 1 else ""
            if within(path, root) or (source.startswith("unix:") and within(source[5:], root)):
                result.append(path)
    return sorted(set(result), key=len, reverse=True)


def tree(path):
    path = Path(path)
    result = {}
    if not path.exists():
        return result
    for p in sorted(path.rglob("*")):
        rel = str(p.relative_to(path))
        if p.is_dir():
            result[rel + "/"] = "directory"
        elif p.is_file():
            result[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return result


def extract_baseline(destination):
    present = subprocess.run(
        ["git", "-C", str(ROOT), "cat-file", "-e", BASELINE + "^{commit}"],
        capture_output=True, timeout=30,
    )
    if present.returncode:
        raise RuntimeError(
            f"Pinned Keelstate v0.1.2 commit {BASELINE} is missing. Run:\n"
            f"  git fetch --no-tags --depth=1 origin {BASELINE}\n"
            "or pass --baseline-dir with an extracted v0.1.2 source tree."
        )
    data = subprocess.run(
        ["git", "-C", str(ROOT), "archive", "--format=tar", BASELINE, "bin", "lib", "scripts"],
        check=True, capture_output=True, timeout=60,
    ).stdout
    destination = Path(destination).resolve()
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        for member in archive.getmembers():
            if not member.isfile():
                continue
            target = (destination / member.name).resolve()
            if not within(target, destination) or target == destination:
                raise RuntimeError(f"Unsafe baseline archive member: {member.name}")
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.extractfile(member) as source:
                target.write_bytes(source.read())
            target.chmod(member.mode & 0o777)
    return destination


BASE = None


class UpgradeRollback(unittest.TestCase):
    def setUp(self):
        rclone = shutil.which("rclone")
        self.assertIsNotNone(rclone, "rclone serve s3 is required")
        self.assertTrue(os.access(OPTIONS.zerofs, os.X_OK), f"ZeroFS is required: {OPTIONS.zerofs}")
        # Keep paths short: ZeroFS uses Unix domain sockets below this directory.
        self.root = Path(tempfile.mkdtemp(prefix="ks-up-", dir="/tmp")).resolve()
        self.token = uuid.uuid4().hex
        self.addCleanup(self.cleanup_stand)
        (self.root / "s3" / "bucket").mkdir(parents=True)
        (self.root / "tmp").mkdir()
        self.versions = {"old": BASE, "current": ROOT}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        self.env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "HOME": str(self.root),
            "TMPDIR": str(self.root / "tmp"),
            "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            MARKER: self.token,
            "AWS_ACCESS_KEY_ID": "local-test-access",
            "AWS_SECRET_ACCESS_KEY": "local-test-secret",
            "ZEROFS_PASSWORD": "local-test-password",
            "GRAIL_MASTER_KEY": base64.urlsafe_b64encode(bytes(range(32))).decode(),
            "GRAIL_R2_CONFIG": "none",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        }
        self.s3_log = open(self.root / "rclone.log", "w+")
        self.rclone = subprocess.Popen(
            [rclone, "serve", "s3", str(self.root / "s3"), "--addr", f"127.0.0.1:{port}",
             "--auth-key", "local-test-access,local-test-secret", "--quiet"],
            env=self.env, stdin=subprocess.DEVNULL, stdout=self.s3_log, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.rclone.poll() is not None:
                self.fail(f"rclone exited with {self.rclone.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("rclone did not become ready")

        self.configs = {}
        for host in ("a", "b"):
            self.configs[host] = {
                "schema_version": 1,
                "host_id": "host-" + host,
                "registry_dir": str(self.root / ("s" + host)),
                "runtime_dir": str(self.root / ("r" + host)),
                "mount_root": str(self.root / ("m" + host)),
                "zerofs_bin": str(Path(OPTIONS.zerofs).resolve()),
                "mem_gb": 0.1,
                "admission": {"max_mounts": 10, "mem_floor_mib": 512, "safety_reserve_mib": 256},
                "r2": {"endpoint": f"http://127.0.0.1:{port}", "bucket": "bucket",
                       "prefix": "upgrade", "region": "us-east-1", "allow_http": True},
                "datasets": [],
            }
        self.expected = {}
        self.snapshots = []
        self.counter = 0
        self.loc = None
        self.pitr = False
        self.configure(False)

    def owned(self):
        result = []
        marker = f"{MARKER}={self.token}".encode()
        for p in Path("/proc").iterdir():
            if not p.name.isdigit() or int(p.name) == os.getpid():
                continue
            try:
                if marker in (p / "environ").read_bytes().split(bytes([0])):
                    result.append(int(p.name))
            except OSError:
                continue
        return result

    def cleanup_stand(self):
        # Stop daemons before unmounting; stop rclone and the test's S3 server last.
        rclone = getattr(self, "rclone", None)
        for sig in (signal.SIGTERM, signal.SIGKILL):
            pids = [p for p in self.owned() if rclone is None or p != rclone.pid]
            for pid in pids:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, sig)
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                remaining = [p for p in self.owned() if rclone is None or p != rclone.pid]
                if not remaining:
                    break
                time.sleep(0.05)
        for path in mounted(self.root):
            subprocess.run(["fusermount3", "-u", "-z", path], capture_output=True, timeout=10)
        if rclone is not None and rclone.poll() is None:
            rclone.terminate()
            try:
                rclone.wait(timeout=5)
            except subprocess.TimeoutExpired:
                rclone.kill()
                rclone.wait(timeout=5)
        for pid in self.owned():
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        if hasattr(self, "s3_log"):
            self.s3_log.close()
        remaining_mounts = mounted(self.root)
        self.assertEqual(remaining_mounts, [], "Upgrade test left mounts behind")
        shutil.rmtree(self.root, ignore_errors=True)
        self.assertFalse(self.root.exists(), "Upgrade test temporary directory remains")
        self.assertEqual(self.owned(), [], "Upgrade test left processes behind")

    def configure(self, pitr):
        self.pitr = pitr
        for host, config in self.configs.items():
            dataset = {"id": DATASET}
            if pitr:
                dataset["pitr_enabled"] = True
            config["datasets"] = [dataset]
            (self.root / f"cfg-{host}.json").write_text(json.dumps(config))

    def run_cmd(self, cmd, check=True, timeout=60, data=None):
        result = subprocess.run([str(x) for x in cmd], env=self.env, cwd=self.root,
                                input=data, capture_output=True, timeout=timeout)
        if check and result.returncode:
            raise AssertionError(
                f"Command failed ({result.returncode}): {cmd}\n"
                f"stdout: {result.stdout.decode(errors='replace')[-3000:]}\n"
                f"stderr: {result.stderr.decode(errors='replace')[-3000:]}"
            )
        return result

    def cli(self, version, host, action, *extra, history=False, check=True):
        executable = self.versions[version] / "bin" / "keelstate"
        args = [sys.executable, executable]
        args += ["history", action] if history else [action]
        args += ["--json", "--config", self.root / f"cfg-{host}.json", "--r2-config", "none",
                 "--dataset", DATASET]
        if action == "promote" and not history:
            args += ["--guard-mode", "rootless"]
        result = self.run_cmd(args + list(extra), check=check)
        try:
            data = json.loads(result.stdout)
        except (ValueError, UnicodeDecodeError):
            raise AssertionError(f"Non-JSON output from {args + list(extra)}: "
                                 f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}")
        return result.returncode, data

    def call(self, version, host, action, *extra, **kw):
        return self.cli(version, host, action, *extra, **kw)[1]

    def current(self, action, *extra, **kw):
        return self.call(self.loc["v"], self.loc["h"], action, *extra, **kw)

    def owner_path(self):
        return self.root / "s3" / "bucket" / "upgrade" / "_grail_meta" / DATASET / "owner.json"

    def owner(self):
        return json.loads(self.owner_path().read_text())

    def state(self, host):
        p = self.root / ("s" + host) / "workspaces" / DATASET / "state.json"
        return json.loads(p.read_text()) if p.exists() else {}

    def mount(self, version, host):
        epoch = self.owner()["epoch"] if self.owner_path().exists() else 0
        out = self.call(version, host, "promote", "--expect-epoch", str(epoch))
        self.assertEqual(out["epoch"], epoch + 1, out)
        self.loc = {"v": version, "h": host, "p": Path(out["data_path"]), "epoch": out["epoch"]}
        return self.loc

    def unmount(self, version=None):
        version = version or self.loc["v"]
        self.call(version, self.loc["h"], "flush")
        self.call(version, self.loc["h"], "unmount", "--epoch", str(self.loc["epoch"]))

    def file_io(self, path, mode, data=None, check=True):
        return self.run_cmd([sys.executable, "-c", IO_CODE, path, mode], check=check, timeout=20, data=data)

    def payload(self, label):
        self.counter += 1
        seed = f"{label}-{self.counter}".encode()
        return b"\x00\xff" + b"".join(hashlib.sha256(seed + bytes([i])).digest() for i in range(256))

    def write(self, name, data=None):
        if data is None:
            data = self.payload(name)
        self.file_io(self.loc["p"] / name, "write", data)
        self.expected[name] = data

    def delete(self, name):
        self.file_io(self.loc["p"] / name, "delete")
        del self.expected[name]

    @staticmethod
    def expected_tree(files):
        result = {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}
        for name in files:
            parts = Path(name).parts
            for i in range(1, len(parts)):
                result["/".join(parts[:i]) + "/"] = "directory"
        return result

    def verify(self):
        actual = json.loads(self.file_io(self.loc["p"], "tree").stdout)
        self.assertEqual(actual, self.expected_tree(self.expected), f"Live data differs at {self.loc}")
        owner = self.owner()
        self.assertEqual((owner["owner"], owner["epoch"]), ("host-" + self.loc["h"], self.loc["epoch"]))

    def history(self, version, action, *extra, host=None, check=True):
        return self.cli(version, host or self.loc["h"], action, *extra, history=True, check=check)

    def rings(self):
        return [p for p in (self.root / "s3").rglob("ring.json")
                if json.loads(p.read_text()).get("dataset") == DATASET]

    def snapshot(self):
        _, out = self.history(self.loc["v"], "snapshot", "--source", self.loc["p"])
        txg = out.get("uberblock", {}).get("txg")
        self.assertIsNotNone(txg, f"Expected a new snapshot: {out}")
        if self.snapshots:
            self.assertGreater(txg, self.snapshots[-1][0])
        self.snapshots.append((txg, dict(self.expected)))
        return txg

    def restore(self, version, txg, destination):
        self.history(version, "restore", "--at", f"txg:{txg}", "--to", destination)
        expected = next(files for t, files in self.snapshots if t == txg)
        self.assertEqual(tree(destination), self.expected_tree(expected),
                         f"{version} restored different data for snapshot {txg}")
        # Byte-for-byte comparison in addition to the complete tree comparison.
        for name, data in expected.items():
            self.assertEqual((Path(destination) / name).read_bytes(), data)

    def restore_all(self, versions=("old", "current")):
        rings = self.rings()
        self.assertEqual(len(rings), 1)
        ring = json.loads(rings[0].read_text())
        self.assertEqual([e["txg"] for e in ring["entries"]], [t for t, _ in self.snapshots])
        for version in versions:
            self.history(version, "list", "--verify")
            for txg, _ in self.snapshots:
                self.counter += 1
                dest = self.root / f"restore-{self.counter}"
                self.restore(version, txg, dest)
                shutil.rmtree(dest)

    def stop_instance(self, host):
        state = self.state(host)
        owned = set(self.owned())
        for role in ("watchdog", "mnt", "srv"):
            pid = state.get(role + "_pid")
            if pid and int(pid) in owned:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(int(pid), signal.SIGKILL)
        # Also stop descendants associated with this host's runtime directory.
        runtime = self.root / ("r" + host)
        for pid in self.owned():
            try:
                args = Path(f"/proc/{pid}/cmdline").read_bytes().split(bytes([0]))
            except OSError:
                continue
            if any(os.fsencode(str(runtime) + "/") in arg for arg in args):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        time.sleep(0.15)
        for base in (runtime, self.root / ("m" + host)):
            for path in mounted(base):
                self.run_cmd(["fusermount3", "-u", "-z", path], timeout=10)
        # Some mounts may be elsewhere under the test root but served by this runtime.
        for path in mounted(self.root):
            for line in Path("/proc/self/mountinfo").read_text().splitlines():
                left, _, right = line.partition(" - ")
                fields = right.split()
                if len(fields) > 1 and unescape(left.split()[4]) == path:
                    if fields[1].startswith("unix:") and within(unescape(fields[1])[5:], runtime):
                        self.run_cmd(["fusermount3", "-u", "-z", path], timeout=10)

    def reconcile(self, version):
        host = self.loc["h"]
        before = self.owner()
        executable = self.versions[version] / "bin" / "keelstate"
        result = self.run_cmd([
            sys.executable, executable, "reconcile", "--json", "--config", self.root / f"cfg-{host}.json",
            "--r2-config", "none", "--autostart", "--guard-mode", "rootless",
        ])
        out = json.loads(result.stdout)
        self.assertEqual([(a["dataset"], a["action"]) for a in out["actions"]],
                         [(DATASET, "restarted")], out)
        self.assertEqual(self.owner(), before, "Reconcile changed dataset ownership")
        state = self.state(host)
        public = self.root / ("m" + host) / DATASET
        path = public / "data" if (public / "data").is_dir() else public
        self.loc = {"v": version, "h": host, "p": path, "epoch": state["epoch"]}
        self.verify()

    def emergency_takeover(self, target):
        old = dict(self.loc)
        self.current("flush")
        host = "b" if old["h"] == "a" else "a"
        self.mount(target, host)
        self.verify()
        self.write("after-failover.bin")
        self.current("flush")
        stale = self.file_io(old["p"] / "stale.bin", "write", self.payload("stale"), check=False)
        self.assertEqual(stale.returncode, 10,
                         f"Previous owner write was not rejected by the filesystem: "
                         f"rc={stale.returncode} stderr={stale.stderr!r}")
        rc, out = self.cli(old["v"], old["h"], "flush", check=False)
        self.assertNotEqual(rc, 0, f"Previous owner flushed after takeover: {out}")
        if self.pitr:
            rc, out = self.history(old["v"], "snapshot", "--source", old["p"], host=old["h"], check=False)
            self.assertNotEqual(rc, 0, f"Previous owner created a snapshot after takeover: {out}")
        self.verify()
        self.stop_instance(old["h"])
        self.verify()
        if self.pitr:
            self.snapshot()

    def inventory(self):
        base = self.root / "s3" / "bucket"
        return {str(p.relative_to(base)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(base.rglob("*")) if p.is_file()}

    def sweep_checks(self):
        before = self.inventory()
        disabled = self.call("current", self.loc["h"], "sweep-orphans")
        self.assertIs(disabled.get("enabled"), False, disabled)
        self.assertEqual(self.inventory(), before)
        dry = self.call("current", self.loc["h"], "sweep-orphans", "--enable-orphan-sweep")
        self.assertEqual(self.inventory(), before)
        if self.snapshots or self.pitr:
            self.assertEqual(dry.get("pitr_snapshots"), len(self.snapshots), dry)
        applied = self.call("current", self.loc["h"], "sweep-orphans", "--enable-orphan-sweep", "--apply")
        after = self.inventory()
        deleted = set(before) - set(after)
        self.assertEqual(deleted, {x["key"].removeprefix("upgrade/") for x in applied.get("deleted", [])})
        self.assertEqual(deleted, {x["key"].removeprefix("upgrade/") for x in dry.get("would_delete", [])})
        self.assertTrue(all("/segments/" in key for key in deleted), deleted)
        self.assertEqual({k: v for k, v in before.items() if k not in deleted}, after)

    def scenario(self, initial, pitr):
        self.configure(pitr)
        other = "current" if initial == "old" else "old"
        self.mount(initial, "a")
        self.write("base.bin")
        self.write("deleted.bin")
        if pitr:
            self.snapshot()
        self.delete("deleted.bin")
        self.write("current.bin")
        if pitr:
            self.snapshot()
        self.verify()

        route = [other, initial, other, initial]
        for i, target in enumerate(route, 1):
            old = dict(self.loc)
            host = ("b" if old["h"] == "a" else "a") if i % 2 else old["h"]
            # The first transition also checks that the incoming version can unmount
            # a dataset started by the outgoing version.
            self.unmount(version=target if i == 1 else old["v"])
            self.mount(target, host)
            self.verify()
            self.write("current.bin")
            self.write(f"step-{i}.bin")
            if pitr:
                self.snapshot()
                self.restore_all()
                self.current("pitr-check", "--confirm", "1", "--interval", "0")
            else:
                self.assertEqual(self.rings(), [], "PITR-disabled dataset unexpectedly has history")

        # The route ends on the initial version. Test emergency takeover in both directions.
        self.emergency_takeover(other)
        self.emergency_takeover(initial)

        self.current("flush")
        for version in ("current", "old"):
            self.stop_instance(self.loc["h"])
            self.reconcile(version)

        if pitr:
            dest = self.root / "manual-restore"
            first = self.snapshots[0][0]
            self.restore("current", first, dest)
            self.write("current.bin", (dest / "base.bin").read_bytes())
            self.snapshot()
            shutil.rmtree(dest)

        self.unmount()
        self.sweep_checks()
        self.mount("old", "b" if self.loc["h"] == "a" else "a")
        self.verify()
        if pitr:
            self.restore_all()
            self.write("post-sweep.bin")
            self.snapshot()
        self.unmount()

        if pitr:
            before = [t for t, _ in self.snapshots]
            # Prune with the old release, keeping the first snapshot and the newest head.
            self.history("old", "prune", "--keep-hot", "0s", "--at", f"txg:{before[0]}",
                         "--keep-daily", "0", "--keep-weekly", "0")
            retained = {e["txg"] for e in json.loads(self.rings()[0].read_text())["entries"]}
            self.assertTrue(retained.issubset(set(before)))
            self.assertLess(len(retained), len(before))
            self.assertIn(before[0], retained)
            self.assertIn(before[-1], retained)
            self.snapshots = [s for s in self.snapshots if s[0] in retained]
            self.sweep_checks()
            self.restore_all()

        self.mount("current", self.loc["h"])
        self.verify()
        if pitr:
            self.write("final.bin")
            self.snapshot()
        self.unmount()

        if not pitr:
            # Enable PITR on an existing dataset with the current version, then roll back.
            self.configure(True)
            self.mount("current", self.loc["h"])
            self.verify()
            self.snapshot()
            self.unmount("old")
            self.mount("old", self.loc["h"])
            self.verify()
            self.write("enabled-pitr.bin")
            self.snapshot()
            self.restore_all()
            self.unmount()

        # Disabling PITR must preserve existing history and live data across rollback.
        self.configure(False)
        self.mount("current", self.loc["h"])
        self.verify()
        self.unmount()
        self.mount("old", self.loc["h"])
        self.verify()
        self.restore_all()
        self.unmount()
        self.assertEqual(mounted(self.root), [], "Graceful unmount left mounts behind")

    def test_upgrade_from_v012_without_pitr(self):
        self.scenario("old", False)

    def test_upgrade_from_v012_with_pitr(self):
        self.scenario("old", True)

    def test_rollback_from_current_without_pitr(self):
        self.scenario("current", False)

    def test_rollback_from_current_with_pitr(self):
        self.scenario("current", True)

    def test_install_upgrade_and_rollback(self):
        prefix = self.root / "install"
        bindir = self.root / "install-bin"
        for version in ("old", "current", "old"):
            with self.subTest(version=version):
                self.run_cmd([
                    "bash", self.versions[version] / "scripts" / "install-keelstate.sh",
                    "--prefix", prefix, "--bin-dir", bindir,
                    "--local-zerofs", Path(OPTIONS.zerofs).resolve(),
                ], timeout=60)
                for command in ("keelstate", "grailctl", "bot-ws"):
                    self.assertTrue((bindir / command).is_symlink())
                    self.run_cmd([bindir / command, "--help"])
                installed = prefix / "bin" / "grailctl"
                source = self.versions[version] / "bin" / "grailctl"
                self.assertEqual(installed.read_bytes(), source.read_bytes())


def main():
    global BASE, OPTIONS
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline-dir", type=Path, help="use an existing v0.1.2 source directory")
    parser.add_argument("--zerofs", default=str(ZEROFS), help="ZeroFS binary (default: bin/zerofs)")
    parser.add_argument("tests", nargs="*", help="optional test names, e.g. test_upgrade_from_v012_with_pitr")
    OPTIONS = parser.parse_args()

    def stop(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGALRM, lambda *_: (_ for _ in ()).throw(TimeoutError("upgrade test exceeded 15 minutes")))
    signal.alarm(900)
    try:
        with tempfile.TemporaryDirectory(prefix="ks-base-", dir="/tmp") as tmp:
            if OPTIONS.baseline_dir:
                BASE = OPTIONS.baseline_dir.resolve()
                for name in ("keelstate", "grailctl", "bot-ws"):
                    if not (BASE / "bin" / name).is_file():
                        parser.error(f"baseline directory is missing bin/{name}")
            else:
                BASE = extract_baseline(tmp)
            suite = unittest.TestSuite()
            if OPTIONS.tests:
                available = set(unittest.defaultTestLoader.getTestCaseNames(UpgradeRollback))
                for name in OPTIONS.tests:
                    if name not in available:
                        parser.error(f"unknown test: {name}")
                    suite.addTest(UpgradeRollback(name))
            else:
                suite = unittest.defaultTestLoader.loadTestsFromTestCase(UpgradeRollback)
            result = unittest.TextTestRunner(verbosity=2).run(suite)
            return 0 if result.wasSuccessful() else 1
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Regression: test suites leave no ZeroFS processes, mounts or temp directories."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc
_proc.install()

import signal
import subprocess
import tempfile
import time
import unittest
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
WT = os.path.dirname(HERE)


def is_zerofs(p):
    args = p["args"]
    return bool(args) and (
        os.path.basename(args[0]).startswith("zerofs")
        or (len(args) > 1 and args[1] in ("run", "mount", "otrace") and "zerofs" in args[0])
    )


CHILD = r"""
import os, signal, sys, time, unittest
sys.path.insert(0, sys.argv[1])
import _proc
_proc.install()
ready, mode = sys.argv[2], sys.argv[3]

code = (
    "import os,signal,time,sys\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "if os.fork() == 0:\n"
    "    os.setsid()\n"
    "    open(sys.argv[1] + '.detached','w').close()\n"
    "while True: time.sleep(1)\n"
)

def body():
    d = _proc.mkdtemp(prefix="harness-case-")
    p = _proc.spawn([sys.executable, "-c", code, ready], cwd=d)
    assert os.getsid(p.pid) == p.pid
    deadline = time.time() + 10
    while not os.path.exists(ready + ".detached"):
        if time.time() > deadline:
            raise RuntimeError("child did not start")
        time.sleep(.05)
    with open(ready, "w") as f:
        f.write(d)
    if mode in ("sigint", "atexit-term"):
        if mode == "sigint":
            time.sleep(60)
    if mode == "exception":
        raise RuntimeError("intentional failure")

if mode == "unittest":
    class T(unittest.TestCase):
        def test_failure(self):
            body()
            self.fail("intentional failure")
    r = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(T))
    # The unittest hook must clean up before the interpreter exits.
    left = [p for p in _proc.snapshot().values()
            if _proc._token in p["owners"] and p["pid"] != os.getpid() and p["state"] != "Z"]
    if r.wasSuccessful() or left or _proc._dirs:
        sys.exit(3)
    sys.exit(1)

if mode == "normal-atexit":
    body()
    sys.exit(0)

with _proc.session():
    body()
"""


class HarnessNoOrphans(unittest.TestCase):
    def setUp(self):
        # Use short paths: ZeroFS communicates over Unix sockets (107-byte limit).
        previous = os.environ.pop(_proc.TMP_ROOT_ENV, None)
        try:
            self.root = _proc.mkdtemp(prefix="kh-", dir="/tmp")
        finally:
            if previous is not None:
                os.environ[_proc.TMP_ROOT_ENV] = previous
        self.tmp = os.path.join(self.root, "t")
        os.mkdir(self.tmp)
        self.marker = uuid.uuid4().hex
        self.logpath = os.path.join(self.root, "suite.log")
        self.proc = None
        self.seen = set()
        # Stand-in for another process not owned by the suite under test.
        self.sentinel = _proc._OrigPopen(
            [sys.executable, "-c", "import time; time.sleep(300)"],
            cwd="/", start_new_session=True,
        )

    def tearDown(self):
        try:
            if self.proc is not None and self.proc.poll() is None:
                self.proc.send_signal(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
        finally:
            try:
                for sig in (signal.SIGTERM, signal.SIGKILL):
                    remaining = self.owned()
                    for p in remaining:
                        now = _proc._stat(p["pid"])
                        if now and now["start"] == p["start"]:
                            try:
                                os.kill(p["pid"], sig)
                            except ProcessLookupError:
                                pass
                    if remaining:
                        time.sleep(.2)
                for m in _proc.mounts():
                    if _proc._within(m["mnt"], self.root):
                        _proc.unmount(m["mnt"], m["type"])
            finally:
                self.sentinel.terminate()
                self.sentinel.wait(timeout=5)

    def owned(self):
        result = []
        for pid, p in _proc.snapshot().items():
            if pid == os.getpid() or p["state"] == "Z":
                continue
            if self.marker in p["owners"] or _proc.matches_dirs(p, [self.tmp]):
                result.append(p)
        return result

    def start(self, args):
        env = os.environ.copy()
        env["TMPDIR"] = self.tmp
        env[_proc.TMP_ROOT_ENV] = self.tmp
        env[_proc.OWNER_ENV] = _proc._merge(env.get(_proc.OWNER_ENV), self.marker)
        with open(self.logpath, "w") as log:
            self.proc = _proc.spawn(args, cwd=WT, env=env, stdout=log, stderr=subprocess.STDOUT)

    def log(self):
        with open(self.logpath, errors="replace") as f:
            return f.read()[-6000:]

    def observe(self):
        mounted = False
        for p in self.owned():
            if is_zerofs(p):
                self.seen.add(p["pid"])
                if len(p["args"]) > 1 and p["args"][1] == "mount":
                    mounted = True
        return mounted and any(_proc._within(m["mnt"], self.tmp) for m in _proc.mounts())

    def wait(self, timeout=300):
        deadline = time.monotonic() + timeout
        while self.proc.poll() is None:
            self.observe()
            if time.monotonic() > deadline:
                self.fail(f"suite timed out after {timeout}s\n{self.log()}")
            time.sleep(.2)
        return self.proc.returncode

    def assert_clean(self):
        left = self.owned()
        self.assertEqual(
            [(p["pid"], " ".join(p["args"])) for p in left if p["pid"] != self.proc.pid],
            [],
            self.log(),
        )
        self.assertEqual([m for m in _proc.mounts() if _proc._within(m["mnt"], self.tmp)], [])
        self.assertEqual(os.listdir(self.tmp), [], self.log())
        self.assertIsNone(self.sentinel.poll(), "an unrelated process was terminated")

    def run_suite(self, name, *args):
        self.start([sys.executable, os.path.join(HERE, name), *args])
        rc = self.wait()
        self.assertEqual(rc, 0, self.log())
        self.assertTrue(self.seen, "the suite did not start any observed ZeroFS process")
        self.assert_clean()
        print(f"[PASS] {name}: observed {len(self.seen)} ZeroFS processes, 0 remaining", flush=True)

    def _default_zerofs_suite(self):
        patched = os.path.join(WT, "bin", "zerofs-patched")
        if os.path.exists(patched) or os.path.islink(patched):
            return "test_m8_v010_default.py"
        return "test_m2_gates.py"

    def test_1_v010_default(self):
        self.run_suite(self._default_zerofs_suite())

    def test_2_wan_local(self):
        wan_proxy = os.path.join(WT, "bin", "wan-s3-proxy")
        if not (os.path.exists(wan_proxy) or os.path.islink(wan_proxy)):
            self.skipTest("requires bin/wan-s3-proxy (build from tools/wan-s3-proxy)")
        self.run_suite("test_wan_profiles.py", "--local-only")

    def test_3_sigterm_mid_run(self):
        self.start([sys.executable, os.path.join(HERE, self._default_zerofs_suite())])
        deadline = time.monotonic() + 90
        while not self.observe():
            if self.proc.poll() is not None or time.monotonic() > deadline:
                self.fail("suite never mounted ZeroFS\n" + self.log())
            time.sleep(.1)
        self.proc.send_signal(signal.SIGTERM)
        rc = self.wait(timeout=30)
        self.assertEqual(rc, 128 + signal.SIGTERM, self.log())
        self.assert_clean()
        print(f"[PASS] SIGTERM mid-run: observed {len(self.seen)} ZeroFS processes, 0 remaining", flush=True)

    def check_child(self, mode, expected):
        ready = os.path.join(self.root, "ready")
        self.start([sys.executable, "-c", CHILD, HERE, ready, mode])
        deadline = time.monotonic() + 20
        while not os.path.exists(ready):
            if self.proc.poll() is not None:
                break
            if time.monotonic() > deadline:
                self.fail("child did not become ready\n" + self.log())
            time.sleep(.05)
        if mode == "sigint":
            self.assertTrue(os.path.exists(ready), self.log())
            self.proc.send_signal(signal.SIGINT)
        rc = self.wait(timeout=30)
        if mode == "sigint":
            self.assertNotEqual(rc, 0, self.log())
        else:
            self.assertEqual(rc, expected, self.log())
        self.assertTrue(os.path.exists(ready), self.log())
        self.assert_clean()

    def test_4_exception(self):
        self.check_child("exception", 1)

    def test_5_sigint(self):
        self.check_child("sigint", None)

    def test_6_unittest_failure(self):
        self.check_child("unittest", 1)

    def test_7_atexit(self):
        self.check_child("normal-atexit", 0)


if __name__ == "__main__":
    with _proc.session():
        unittest.main(verbosity=2)

"""Point unit tests at a private, per-process pool gate directory.

Unit tests must run as an unprivileged user without sudo and without pre-created lock files in the
system gate directory /run/lock/keelstate-zfs. The override lives only here, in test code: this module
replaces backends.zfs_gate._open_lock with a version that opens <private dir>/<pool>.lock, creating it
directly. Production code has no setting or environment variable that changes the lock directory.
"""
import atexit
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "lib"))
from backends import zfs_gate  # noqa: E402

GATE_DIR = tempfile.mkdtemp(prefix="ks-zfs-gate-test-")
os.chmod(GATE_DIR, 0o700)
atexit.register(shutil.rmtree, GATE_DIR, True)


def _test_open_lock(path: str) -> int:
    local = os.path.join(GATE_DIR, os.path.basename(path))
    return os.open(local, os.O_RDWR | os.O_CREAT, 0o600)


zfs_gate._open_lock = _test_open_lock

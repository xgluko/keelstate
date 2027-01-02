#!/usr/bin/env python3
"""Pool write gate (Round 7): the single serialization point for operations that can make a
ZFS dataset writable or receive into it, on the host that owns the pool.

The lock path is fixed per pool: /run/lock/keelstate-zfs/<pool>.lock (directory created 1777 by
the administrator). It is not configurable, so every Keelstate process on a host uses the same lock.
When the pool is reached over SSH, the same lock is held on the remote host by a remote flock helper.
The gate is re-entrant within one thread.
"""
from __future__ import annotations

import contextlib
import base64
import fcntl
import json
import os
import shlex
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from backends.base import BackendConfigError, BackendIOError
from backends.zfs import sanitized_zfs_env, validate_zfs_component

GATE_DIR = "/run/lock/keelstate-zfs"
_local = threading.local()


def _reset_after_fork() -> None:
    # Round 11: a forked child inherits the thread-local "held" marks and lock fds but is a different
    # process; without this reset it would skip flock and run outside the gate.
    global _local
    for fd in list((getattr(_local, "fds", None) or {}).values()):
        try:
            os.close(fd)
        except OSError:
            pass
    _local = threading.local()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)


def gate_path(pool: str) -> str:
    return os.path.join(GATE_DIR, f"{validate_zfs_component(pool, 'pool')}.lock")


def _held() -> Dict[str, int]:
    d = getattr(_local, "held", None)
    if d is None:
        d = {}
        _local.held = d
    return d


def _fds() -> Dict[str, int]:
    d = getattr(_local, "fds", None)
    if d is None:
        d = {}
        _local.fds = d
    return d


def held_gate_fd(pool: str) -> Optional[int]:
    """Descriptor of the local pool lock held by this thread's gate, if any."""
    return _fds().get(pool)


def gate_held(pool: str) -> bool:
    return _held().get(pool, 0) > 0


def _open_lock(path: str) -> int:
    # Directory must be root-owned and NOT sticky/world-writable: with fs.protected_regular,
    # root (sudo) cannot open lock files created by another user in a sticky directory.
    if not os.path.isdir(GATE_DIR):
        raise BackendConfigError(f"Pool gate directory {GATE_DIR} is missing; create it as root:root mode 0755")
    st = os.stat(GATE_DIR)
    if st.st_uid != 0 or (st.st_mode & 0o022):
        raise BackendConfigError(f"Pool gate directory {GATE_DIR} must be owned by root and not group/world writable")
    try:
        fd = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        # The directory is root-owned and not world-writable, so create the lock file via sudo.
        subprocess.run(["sudo", "-n", "sh", "-c", f"touch {shlex.quote(path)} && chmod 666 {shlex.quote(path)}"],
                       capture_output=True, timeout=30, env=sanitized_zfs_env())
        fd = os.open(path, os.O_RDWR)
    try:
        os.fchmod(fd, 0o666)
    except PermissionError:
        pass
    return fd


@contextlib.contextmanager
def pool_gate(pool: str, runner: Any = None) -> Iterator[None]:
    """Hold the pool gate on the host that owns the pool (local, or remote via runner.ssh_target)."""
    held = _held()
    if held.get(pool, 0) > 0:
        held[pool] += 1
        try:
            yield
        finally:
            held[pool] -= 1
        return
    ssh_target = getattr(runner, "ssh_target", None)
    if ssh_target:
        cm = _remote_gate(ssh_target, pool, use_sudo=bool(getattr(runner, "use_sudo", False)))
    else:
        cm = _local_gate(pool)
    with cm:
        held[pool] = 1
        try:
            yield
        finally:
            held[pool] = 0


@contextlib.contextmanager
def _local_gate(pool: str) -> Iterator[None]:
    fd = _open_lock(gate_path(pool))
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        fds = _fds()
        fds[pool] = fd
        try:
            yield
        finally:
            fds.pop(pool, None)
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextlib.contextmanager
def _remote_gate(ssh_target: str, pool: str, *, use_sudo: bool, timeout_secs: float = 300.0) -> Iterator[None]:
    if ssh_target.startswith("-") or any(c.isspace() for c in ssh_target):
        raise BackendConfigError(f"Invalid ssh_target: {ssh_target!r}")
    path = gate_path(pool)
    prep = ["sh", "-c", "true"]
    remote = ["flock", "-x", path, "sh", "-c", "echo KS_GATE; cat"]
    if use_sudo:
        prep = ["sudo", "-n", *prep]
        remote = ["sudo", "-n", *remote]
    base = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "--", ssh_target]
    env = sanitized_zfs_env()
    subprocess.run([*base, shlex.join(prep)], capture_output=True, check=False, timeout=30, env=env)
    proc = subprocess.Popen([*base, shlex.join(remote)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=env)
    try:
        deadline = time.monotonic() + timeout_secs
        line = b""
        while not line.endswith(b"\n"):
            if time.monotonic() > deadline:
                raise BackendIOError(f"Timed out waiting for remote pool gate on {ssh_target}")
            ch = proc.stdout.read(1)
            if not ch:
                raise BackendIOError(
                    f"Remote pool gate helper on {ssh_target} exited: {proc.stderr.read().decode(errors='replace')}"
                )
            line += ch
        if line.strip() != b"KS_GATE":
            raise BackendIOError(f"Unexpected remote gate response: {line!r}")
        yield
    finally:
        try:
            proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=10)
        except Exception:
            proc.kill()


HELPER = str(Path(__file__).resolve().with_name("zfs_gate_helper.py"))


@contextlib.contextmanager
def _fd_offer(fd: Optional[int]) -> Iterator[Optional[str]]:
    """Offer a held lock descriptor to a helper (which may run under sudo, which closes fds >= 3
    and strips the environment) by passing it over a private Unix socket with SCM_RIGHTS."""
    if fd is None:
        yield None
        return
    import array
    import socket
    import tempfile
    import threading as _t
    d = tempfile.mkdtemp(prefix="ks-gate-fd-")
    path = os.path.join(d, "s")
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(path)
    os.chmod(path, 0o666)
    srv.listen(4)
    srv.settimeout(0.5)
    stop = _t.Event()

    def serve() -> None:
        while not stop.is_set():
            try:
                c, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                c.sendmsg([b"FD"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd]))])
            finally:
                c.close()

    th = _t.Thread(target=serve, daemon=True)
    th.start()
    try:
        yield path
    finally:
        stop.set()
        th.join(timeout=3)
        srv.close()
        try:
            os.unlink(path)
            os.rmdir(d)
        except OSError:
            pass


def helper_invocation(runner: Any, request: Dict[str, Any]) -> Tuple[List[str], Optional[int]]:
    """argv for the host-local gated helper and the local held lock fd to offer it (if any)."""
    import base64
    import sys
    payload = base64.b64encode(json.dumps(request).encode()).decode()
    use_sudo = bool(getattr(runner, "use_sudo", False))
    ssh_target = getattr(runner, "ssh_target", None)
    if ssh_target:
        if ssh_target.startswith("-") or any(c.isspace() for c in ssh_target):
            raise BackendConfigError(f"Invalid ssh_target: {ssh_target!r}")
        with open(HELPER, "rb") as f:
            data = f.read()
        # Create a private 0700 temp dir (owned by root when use_sudo) to prevent /tmp symlink/TOCTOU hijacking.
        stage_sh = 'd=$(mktemp -d /tmp/ks-zfs-gate.XXXXXX) && chmod 700 "$d" && umask 077 && cat > "$d/helper.py" && chmod 700 "$d/helper.py" && printf "%s\n" "$d/helper.py"'
        stage_cmd = ["sudo", "-n", "sh", "-c", stage_sh] if use_sudo else ["sh", "-c", stage_sh]
        st_res = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "--", ssh_target, shlex.join(stage_cmd)],
            input=data, capture_output=True, timeout=30, check=True, env=sanitized_zfs_env(),
        )
        remote_helper = st_res.stdout.decode(errors="replace").strip().splitlines()[-1].strip()
        if not remote_helper.startswith("/tmp/ks-zfs-gate.") or not remote_helper.endswith("/helper.py"):
            raise BackendIOError(f"Unexpected remote helper path: {remote_helper!r}")
        remote_dir = os.path.dirname(remote_helper)
        run_sh = f'trap "rm -rf -- {shlex.quote(remote_dir)}" EXIT; python3 {shlex.quote(remote_helper)} {shlex.quote(payload)}'
        cmd = ["sudo", "-n", "sh", "-c", run_sh] if use_sudo else ["sh", "-c", run_sh]
        return ["ssh", "-o", "BatchMode=yes", "--", ssh_target, shlex.join(cmd)], None
    cmd = [sys.executable, HELPER, payload]
    if use_sudo and os.geteuid() != 0:
        cmd = ["sudo", "-n", *cmd]
    return cmd, held_gate_fd(str(request.get("pool")))


def run_gated_helper(runner: Any, request: Dict[str, Any], *, stream_fd: Optional[int] = None, timeout: float = 3600.0) -> Dict[str, Any]:
    """Run the host-local gated helper on the host that owns the pool (locally or over SSH)."""
    argv, fd = helper_invocation(runner, request)
    with _fd_offer(fd) as sock:
        if sock:
            argv = [*argv, sock]
        p = subprocess.run(argv, stdin=stream_fd if stream_fd is not None else subprocess.DEVNULL,
                           capture_output=True, timeout=timeout, env=sanitized_zfs_env())
    line = p.stdout.decode(errors="replace").strip().splitlines()
    if not line:
        raise BackendIOError(f"Gated helper produced no result: {p.stderr.decode(errors='replace')}")
    return json.loads(line[-1])


def run_gated_helper_relay(runner: Any, request: Dict[str, Any], read_record: Any, *, timeout: float = 600.0) -> Dict[str, Any]:
    """Promote via the host-local helper when the witness is not a host-readable file (e.g. S3).
    The helper locks, asks for the witness record, and the controller reads it and replies, so the
    witness check happens while the pool lock is held on the pool host."""
    import selectors
    req = dict(request, witness_mode="relay")
    argv, fd = helper_invocation(runner, req)
    with _fd_offer(fd) as sock:
        if sock:
            argv = [*argv, sock]
        p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=sanitized_zfs_env())
        deadline = time.monotonic() + timeout
        result = None
        try:
            while True:
                if time.monotonic() > deadline:
                    raise BackendIOError("Gated helper relay timed out")
                line = p.stdout.readline()
                if not line:
                    break
                tag = line.decode(errors="replace").strip()
                if tag in ("KS_LOCKED", "KS_POST"):
                    try:
                        rec = read_record()
                        reply = {"ok": True, "record": rec}
                    except Exception as e:
                        reply = {"ok": False, "error": str(e)}
                    p.stdin.write((json.dumps(reply) + "\n").encode())
                    p.stdin.flush()
                elif tag:
                    result = json.loads(tag)
            p.wait(timeout=30)
        finally:
            try:
                p.stdin.close()
            except Exception:
                pass
            if p.poll() is None:
                p.kill()
    if result is None:
        raise BackendIOError(f"Gated helper produced no result: {p.stderr.read().decode(errors='replace')}")
    return result

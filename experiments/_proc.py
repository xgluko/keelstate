"""Process, mount and temporary-directory lifecycle for local Keelstate tests.

Only processes started by this harness are managed. Detached daemons started by
bin/bot-ws and bin/grailctl inherit a unique marker in their environment.
"""
from __future__ import annotations

import atexit
import contextlib
import os
import re
import shutil
import stat
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

OWNER_ENV = "KEELSTATE_TEST_OWNER"
SCOPE_ENV = "KEELSTATE_TEST_SCOPE"
TMP_ROOT_ENV = "KEELSTATE_TEST_TMP_ROOT"
GRACE_SECONDS = 2.0

_OrigPopen = subprocess.Popen
_orig_mkdtemp = tempfile.mkdtemp
_orig_rmtree = shutil.rmtree

_lock = threading.RLock()
_groups = {}          # pgid -> dict(popen, start, scope)
_dirs = {}            # directory -> scope
_mounts = {}          # explicit mountpoint -> scope
_runtime = set()      # per-instance runtime config files outside test temp dirs
_installed = False
_owner_pid = os.getpid()
_token = uuid.uuid4().hex
_scopes = []
_cleaning = False
_terminating = False
_spawned_any = False
_defer_signals = 0
_pending_signals = []
_previous = {}


def _chain(value):
    return [x for x in (value or "").split(",") if x]


def _merge(*values):
    out = []
    for v in values:
        for x in _chain(v):
            if x not in out:
                out.append(x)
    return ",".join(out)


def _scope():
    return _scopes[-1] if _scopes else None


def _read(path):
    with open(path, "rb") as f:
        return f.read()


def _stat(pid):
    try:
        s = _read(f"/proc/{pid}/stat").decode("utf-8", "replace")
        f = s[s.rfind(")") + 2:].split()
        return {
            "pid": int(pid),
            "state": f[0],
            "ppid": int(f[1]),
            "pgid": int(f[2]),
            "sid": int(f[3]),
            "start": f[19],
        }
    except (OSError, ValueError, IndexError):
        return None


def snapshot(environ=True):
    """Read Linux process metadata without exposing unrelated environment data."""
    procs = {}
    uid = os.getuid()
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        p = _stat(int(name))
        if p is None:
            continue
        p["args"] = []
        p["cwd"] = ""
        p["owners"] = []
        p["scopes"] = []
        if p["state"] != "Z":
            try:
                p["args"] = [os.fsdecode(a) for a in _read(f"/proc/{name}/cmdline").split(b"\0") if a]
            except OSError:
                pass
            try:
                p["cwd"] = os.readlink(f"/proc/{name}/cwd")
            except OSError:
                pass
            if environ:
                try:
                    for item in _read(f"/proc/{name}/environ").split(b"\0"):
                        if item.startswith(OWNER_ENV.encode() + b"="):
                            p["owners"] = _chain(os.fsdecode(item).split("=", 1)[1])
                        elif item.startswith(SCOPE_ENV.encode() + b"="):
                            p["scopes"] = _chain(os.fsdecode(item).split("=", 1)[1])
                except OSError:
                    pass
        procs[p["pid"]] = p
    return procs


def _within(path, root):
    if path.endswith(" (deleted)") and not os.path.lexists(path):
        path = path[:-10]
    return path == root or path.startswith(root.rstrip("/") + "/")


def matches_dirs(p, dirs):
    for d in dirs:
        if p.get("cwd") and _within(p["cwd"], d):
            return True
        pat = re.compile(re.escape(d) + r"(?=$|[/\s,:;\"'])")
        for a in p.get("args", []):
            if d in a and pat.search(a):
                return True
    return False


def _protected(procs):
    protected = {0, 1, os.getpid()}
    cur = os.getpid()
    while cur in procs:
        cur = procs[cur]["ppid"]
        if not cur or cur in protected:
            break
        protected.add(cur)
    return protected


def _child_env(env):
    e = dict(os.environ if env is None else env)
    if e and not isinstance(next(iter(e)), str):
        return env
    e[OWNER_ENV] = _merge(e.get(OWNER_ENV), os.environ.get(OWNER_ENV), _token)
    scopes = _merge(os.environ.get(SCOPE_ENV))
    if scopes:
        e[SCOPE_ENV] = scopes
    return e


def _register(p):
    global _spawned_any
    st = _stat(p.pid)
    with _lock:
        _spawned_any = True
        _groups[p.pid] = {
            "popen": p,
            "start": st["start"] if st else None,
            "scope": list(_scopes),
        }


class ManagedPopen(_OrigPopen):
    """Popen that starts the child in its own session and registers its group."""

    def __init__(self, args, *pargs, **kwargs):
        install()
        names = [
            "bufsize", "executable", "stdin", "stdout", "stderr", "preexec_fn",
            "close_fds", "shell", "cwd", "env", "universal_newlines", "startupinfo",
            "creationflags", "restore_signals", "start_new_session", "pass_fds",
        ]
        if len(pargs) > len(names):
            raise TypeError("too many positional arguments")
        for name, value in zip(names, pargs):
            if name in kwargs:
                raise TypeError(f"multiple values for argument '{name}'")
            kwargs[name] = value

        if kwargs.get("process_group") not in (None, -1):
            kwargs.pop("process_group", None)
        kwargs["start_new_session"] = True

        env = kwargs.get("env")
        if env is not None and env and isinstance(next(iter(env)), bytes):
            e = dict(env)
            e[os.fsencode(OWNER_ENV)] = os.fsencode(
                _merge(os.fsdecode(e.get(os.fsencode(OWNER_ENV), b"")), os.environ.get(OWNER_ENV), _token)
            )
            if os.environ.get(SCOPE_ENV):
                e[os.fsencode(SCOPE_ENV)] = os.fsencode(os.environ[SCOPE_ENV])
            kwargs["env"] = e
        else:
            kwargs["env"] = _child_env(env)

        global _defer_signals
        main = threading.current_thread() is threading.main_thread()
        if main:
            _defer_signals += 1
        try:
            super().__init__(args, **kwargs)
            _register(self)
        finally:
            if main:
                _defer_signals -= 1
                if not _defer_signals and _pending_signals:
                    sig, frame = _pending_signals.pop(0)
                    _pending_signals.clear()
                    _on_signal(sig, frame)


def spawn(args, *pargs, **kwargs):
    """Start a background test process in a new, registered session."""
    return ManagedPopen(args, *pargs, **kwargs)


def register_dir(path):
    path = os.path.abspath(os.fsdecode(path))
    if path in ("/", "/tmp", "/var/tmp", "/dev/shm", os.path.expanduser("~"), tempfile.gettempdir()):
        raise ValueError(f"refusing to manage shared directory: {path}")
    with _lock:
        _dirs[path] = list(_scopes)
    manifest = os.environ.get("KEELSTATE_TEST_DIR_LOG")
    if manifest:
        with open(manifest, "a", encoding="utf-8") as f:
            f.write(path + "\n")
    return path


def mkdtemp(suffix=None, prefix=None, dir=None):
    install()
    root = os.environ.get(TMP_ROOT_ENV)
    if root:
        # Keep explicitly isolated regression runs inside their own root.
        if dir is None or os.path.abspath(os.fsdecode(dir)) in ("/tmp", tempfile.gettempdir()):
            dir = root
    global _defer_signals
    main = threading.current_thread() is threading.main_thread()
    if main:
        _defer_signals += 1
    try:
        path = _orig_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)
        return register_dir(path)
    finally:
        if main:
            _defer_signals -= 1
            if not _defer_signals and _pending_signals:
                sig, frame = _pending_signals.pop(0)
                _pending_signals.clear()
                _on_signal(sig, frame)


def register_mount(path):
    with _lock:
        _mounts[os.path.abspath(os.fsdecode(path))] = list(_scopes)


def _unescape(s):
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), s)


def mounts():
    result = []
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="surrogateescape") as f:
            for line in f:
                left, sep, right = line.partition(" - ")
                if not sep:
                    continue
                a, b = left.split(), right.split()
                if len(a) >= 5 and len(b) >= 2:
                    result.append({"mnt": _unescape(a[4]), "type": b[0], "source": _unescape(b[1])})
    except OSError:
        pass
    return result


def unmount(path, fstype="fuse"):
    cmds = []
    if "fuse" in fstype:
        for tool in ("fusermount", "fusermount3"):
            exe = shutil.which(tool)
            if exe:
                cmds.append([exe, "-uz", path])
    else:
        cmds.append(["umount", "-l", path])
        cmds.append(["sudo", "-n", "umount", "-l", path])
    for cmd in cmds:
        try:
            p = _OrigPopen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                rc = p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                rc = -1
            if rc == 0:
                return True
        except OSError:
            pass
    return not any(m["mnt"] == path for m in mounts())


def _mounts_for(dirs, procs, explicit=()):
    targets = set(explicit)
    sockets = set()
    for p in procs:
        args = p.get("args", [])
        for i, a in enumerate(args):
            if a == "mount" and i + 2 < len(args) and args[i + 1].startswith("unix:"):
                targets.add(os.path.abspath(args[i + 2]))
                sockets.add(args[i + 1])
    found = []
    for m in mounts():
        if any(_within(m["mnt"], d) for d in dirs):
            found.append(m)
        elif m["mnt"] in targets:
            found.append(m)
        elif m["source"] in sockets:
            found.append(m)
        elif m["source"].startswith("unix:") and any(_within(m["source"][5:], d) for d in dirs):
            found.append(m)
    # Unmount stacked/deeper mounts first.
    return sorted(found, key=lambda m: len(m["mnt"]), reverse=True)


def _collect(scope=None, only_dirs=None):
    procs = snapshot()
    protected = _protected(procs)
    own_pgid = os.getpgrp()

    if only_dirs is not None:
        dirs = list(only_dirs)
    elif scope is not None:
        dirs = [d for d, s in _dirs.items() if scope in s]
    else:
        dirs = list(_dirs)

    owned = set()
    groups = set()

    if only_dirs is None:
        for pgid, entry in list(_groups.items()):
            if scope is not None and scope not in entry["scope"]:
                continue
            leader = procs.get(pgid)
            if leader is not None and entry["start"] is not None and leader["start"] != entry["start"]:
                # PID has been reused by an unrelated process.
                continue
            members = [p for p in procs.values() if p["pgid"] == pgid]
            if members:
                groups.add(pgid)
                owned.update(p["pid"] for p in members)

    for pid, p in procs.items():
        if pid in protected or p["state"] == "Z":
            continue
        if only_dirs is not None:
            if matches_dirs(p, dirs):
                owned.add(pid)
            continue
        if scope is not None:
            if scope in p["scopes"] or matches_dirs(p, dirs):
                owned.add(pid)
        else:
            if _token in p["owners"] or matches_dirs(p, dirs):
                owned.add(pid)

    owned.difference_update(protected)

    # Include descendants of owned processes, even if they changed their environment.
    changed = True
    while changed:
        changed = False
        for pid, p in procs.items():
            if pid not in owned and pid not in protected and p["ppid"] in owned:
                owned.add(pid)
                changed = True

    protected_groups = {own_pgid}
    protected_groups.update(procs[p]["pgid"] for p in protected if p in procs)

    by_group = {}
    for p in procs.values():
        by_group.setdefault(p["pgid"], []).append(p)

    for pid in list(owned):
        pgid = procs[pid]["pgid"]
        if pgid <= 1 or pgid in protected_groups:
            continue
        members = by_group.get(pgid, [])
        if all(m["pid"] in owned or m["state"] == "Z" for m in members):
            groups.add(pgid)

    groups.difference_update(protected_groups)
    groups.discard(0)
    groups.discard(1)
    return procs, owned, groups, dirs


def _send(procs, owned, groups, sig):
    sent_ok = True
    for pgid in groups:
        # Recheck that a live member is still the same process before signalling.
        valid = False
        for pid in owned:
            p = procs[pid]
            if p["pgid"] != pgid or p["state"] == "Z":
                continue
            now = _stat(pid)
            if now and now["start"] == p["start"] and now["pgid"] == pgid:
                valid = True
                break
        if valid:
            try:
                os.killpg(pgid, sig)
            except ProcessLookupError:
                pass
            except PermissionError:
                sent_ok = False

    for pid in owned:
        p = procs[pid]
        if p["pgid"] in groups or p["state"] == "Z":
            continue
        now = _stat(pid)
        if now and now["start"] == p["start"] and now["state"] != "Z":
            try:
                os.kill(pid, sig)
            except ProcessLookupError:
                pass
            except PermissionError:
                sent_ok = False
    return sent_ok


def _alive(procs, owned):
    alive = []
    for pid in owned:
        p = procs[pid]
        now = _stat(pid)
        if now and now["start"] == p["start"] and now["state"] != "Z":
            alive.append(pid)
    return alive


def _reap():
    for entry in list(_groups.values()):
        try:
            entry["popen"].poll()
        except Exception:
            pass


def _remember_runtime(p):
    """Remember only this process's uniquely named bot-ws runtime files."""
    for a in p.get("args", []):
        a = a[5:] if a.startswith("unix:") else a
        base = os.path.dirname(a)
        # Default bot-ws runtime layout: /dev/shm/bot-ws-runtime-<uid>/workspaces/<ws>/<file>
        parts = a.split("/")
        if len(parts) >= 5 and any(x.startswith("bot-ws-runtime-") for x in parts):
            i = next(i for i, x in enumerate(parts) if x.startswith("bot-ws-runtime-"))
            if len(parts) == i + 4 and parts[i + 1] == "workspaces":
                _runtime.add(a)


class _MountedDirectory(OSError):
    pass


def _mount_id(fd):
    with open(f"/proc/self/fdinfo/{fd}") as f:
        for line in f:
            if line.startswith("mnt_id:"):
                return int(line.split()[1])
    raise OSError("cannot determine mount identity for test cleanup")


def _restore_permissions(path, changed):
    # Restore deepest directories first, opening each component without links.
    for parts, identity, mode in reversed(changed):
        parent, name = os.path.split(os.path.abspath(path))
        fd = -1
        try:
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
            components = [name, *parts]
            for i, component in enumerate(components):
                nxt = os.open(component, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=fd)
                os.close(fd)
                fd = nxt
                if not stat.S_ISDIR(os.fstat(fd).st_mode):
                    raise OSError("test directory was replaced")
            st = os.fstat(fd)
            if (st.st_dev, st.st_ino) != identity:
                raise OSError("test directory was replaced")
            os.chmod(f"/proc/self/fd/{fd}", mode)
        except FileNotFoundError:
            pass
        except OSError as error:
            print(f"[_proc] could not restore directory permissions under {path}: {error}", file=sys.stderr)
        finally:
            if fd >= 0:
                os.close(fd)


def _restore_directory_access(path, changed):
    # shutil.rmtree error callbacks can receive bare names relative to directory
    # descriptors. Walk the actual test tree instead, without following links.
    # Only directories need owner access to remove their contents; do not chmod
    # files, which may also be hard-linked outside this tree.
    root = os.path.abspath(path)
    parent, name = os.path.split(root)
    parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        mount_id = _mount_id(parent_fd)

        def repair(directory_fd, entry, parts, directory_entry=True):
            fd = os.open(entry, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=directory_fd)
            try:
                st = os.fstat(fd)
                is_dir = stat.S_ISDIR(st.st_mode)
                # Mount IDs also distinguish bind mounts of the same filesystem.
                if (is_dir or not directory_entry) and _mount_id(fd) != mount_id:
                    raise _MountedDirectory(f"mount still present under {path}")
                if not is_dir:
                    return False
                mode = stat.S_IMODE(st.st_mode)
                if mode & 0o700 != 0o700:
                    os.chmod(f"/proc/self/fd/{fd}", mode | 0o700)
                    changed.append((parts, (st.st_dev, st.st_ino), mode))
                return True
            finally:
                os.close(fd)

        if not repair(parent_fd, name, ()):
            return

        def onerror(error):
            if not isinstance(error, FileNotFoundError):
                raise error

        for current, dirs, files, dir_fd in os.fwalk(root, topdown=True, onerror=onerror, follow_symlinks=False):
            if _mount_id(dir_fd) != mount_id:
                raise _MountedDirectory(f"mount still present under {path}")
            relative = os.path.relpath(current, root)
            parts = () if relative == "." else tuple(relative.split(os.sep))
            keep = []
            for entry in dirs:
                try:
                    if repair(dir_fd, entry, (*parts, entry)):
                        keep.append(entry)
                except FileNotFoundError:
                    continue
            for entry in files:
                try:
                    repair(dir_fd, entry, (*parts, entry), directory_entry=False)
                except FileNotFoundError:
                    continue
            dirs[:] = keep
    finally:
        os.close(parent_fd)


def _remove_dir(path):
    if not os.path.lexists(path):
        return
    absolute = os.path.abspath(path)
    canonical = os.path.join(os.path.realpath(os.path.dirname(absolute)), os.path.basename(absolute))
    changed = []
    removed = False
    mounted = False

    def check_mounts():
        if any(_within(m["mnt"], candidate) for m in mounts() for candidate in (path, canonical)):
            raise _MountedDirectory(f"mount still present under {path}")

    # Never recurse through a mount that could not be detached.
    try:
        check_mounts()
        # Verify mount identities throughout the tree before deleting anything.
        # Restore access to restricted directories so hidden mounts are visible.
        _restore_directory_access(path, changed)
        check_mounts()
        _orig_rmtree(path)
        removed = True
    except _MountedDirectory:
        mounted = True
        print(f"[_proc] keeping {path}: mount still present", file=sys.stderr)
    except OSError:
        pass
    finally:
        if not removed and changed and os.path.lexists(path):
            _restore_permissions(path, changed)
    if not removed and not mounted and os.path.lexists(path):
        print(f"[_proc] could not remove {path}", file=sys.stderr)


def _cleanup(scope=None, only_dirs=None, timeout=GRACE_SECONDS):
    global _cleaning
    if os.getpid() != _owner_pid:
        return
    with _lock:
        if _cleaning:
            return
        _cleaning = True
        try:
            if scope is not None:
                explicit = [m for m, s in _mounts.items() if scope in s]
            elif only_dirs is not None:
                explicit = [m for m in _mounts if any(_within(m, d) for d in only_dirs)]
            else:
                explicit = list(_mounts)

            dirs = list(only_dirs) if only_dirs is not None else [
                d for d, s in _dirs.items() if scope is None or scope in s
            ]

            if _spawned_any or mounts_under(dirs):
                # A watchdog may restart a daemon; rescan to collect such races.
                for attempt in range(3):
                    procs, owned, groups, dirs = _collect(scope, only_dirs)
                    live = {pid for pid in owned if procs[pid]["state"] != "Z"}
                    for pid in live:
                        _remember_runtime(procs[pid])

                    for m in _mounts_for(dirs, [procs[pid] for pid in live], explicit):
                        unmount(m["mnt"], m["type"])

                    if not live:
                        break

                    _send(procs, live, groups, signal.SIGTERM)
                    deadline = time.monotonic() + timeout
                    while _alive(procs, live) and time.monotonic() < deadline:
                        _reap()
                        time.sleep(0.05)

                    # Include any children spawned during graceful termination.
                    p2, o2, g2, _ = _collect(scope, only_dirs)
                    for pid in o2:
                        _remember_runtime(procs[pid] if pid in procs and procs[pid]["start"] == p2[pid]["start"] else p2[pid])
                    for m in _mounts_for(dirs, [p2[pid] for pid in o2 if p2[pid]["state"] != "Z"], explicit):
                        unmount(m["mnt"], m["type"])
                    _send(p2, o2, g2, signal.SIGKILL)

                    deadline = time.monotonic() + 2.0
                    while _alive(p2, o2) and time.monotonic() < deadline:
                        _reap()
                        time.sleep(0.02)
                    _reap()

            for m in _mounts_for(dirs, [], explicit):
                unmount(m["mnt"], m["type"])

            for d in sorted(dirs, key=len, reverse=True):
                _remove_dir(d)
                _dirs.pop(d, None)

            for m in explicit:
                _mounts.pop(m, None)

            _reap()
            for pgid, entry in list(_groups.items()):
                if only_dirs is None and (scope is None or scope in entry["scope"]):
                    p = entry["popen"]
                    if p.returncode is not None:
                        _groups.pop(pgid, None)

            if scope is None and only_dirs is None:
                _cleanup_runtime()
        finally:
            _cleaning = False


def mounts_under(dirs):
    return bool(dirs) and any(any(_within(m["mnt"], d) for d in dirs) for m in mounts())


def _cleanup_runtime():
    if not _runtime:
        return
    procs = snapshot(environ=False)
    for path in list(_runtime):
        # Do not remove a runtime file referenced by a remaining process.
        in_use = any(
            a == path or a == "unix:" + path
            for p in procs.values() if p["state"] != "Z" and p["pid"] != os.getpid()
            for a in p["args"]
        )
        if not in_use:
            try:
                st = os.lstat(path)
                import stat as _s
                if st.st_uid == os.getuid() and not _s.S_ISDIR(st.st_mode):
                    os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
        _runtime.discard(path)


def cleanup(timeout=GRACE_SECONDS):
    """Unmount test filesystems, stop all owned process groups, remove temp dirs."""
    _cleanup(timeout=timeout)


def stop(p, timeout=GRACE_SECONDS):
    """Stop one registered process and the rest of its group."""
    if p is None:
        return
    entry = _groups.get(p.pid)
    if entry is None or entry["popen"] is not p:
        return
    procs = snapshot(environ=False)
    leader = procs.get(p.pid)
    if leader and entry["start"] is not None and leader["start"] != entry["start"]:
        return
    owned = {pid for pid, x in procs.items() if x["pgid"] == p.pid and pid not in _protected(procs)}
    groups = {p.pid} if p.pid != os.getpgrp() and p.pid > 1 else set()
    for m in _mounts_for([], [procs[pid] for pid in owned]):
        unmount(m["mnt"], m["type"])
    _send(procs, owned, groups, signal.SIGTERM)
    deadline = time.monotonic() + timeout
    while _alive(procs, owned) and time.monotonic() < deadline:
        p.poll()
        time.sleep(0.05)
    _send(procs, owned, groups, signal.SIGKILL)
    try:
        p.wait(timeout=2)
    except subprocess.TimeoutExpired:
        pass
    _groups.pop(p.pid, None)


def _rmtree(path, *args, **kwargs):
    # Existing test finally blocks remove their workdir; stop its resources first.
    try:
        p = os.path.abspath(os.fsdecode(path)) if not isinstance(path, int) else None
    except TypeError:
        p = None
    if p in _dirs and not _cleaning and os.getpid() == _owner_pid:
        _cleanup(only_dirs=[p])
        return None
    return _orig_rmtree(path, *args, **kwargs)


class Terminated(SystemExit):
    pass


def _on_signal(signum, frame):
    global _terminating
    if _cleaning or _terminating:
        return
    if _defer_signals:
        _pending_signals.append((signum, frame))
        return
    _terminating = True
    if signum == signal.SIGINT:
        raise KeyboardInterrupt
    raise Terminated(128 + signum)


@contextlib.contextmanager
def scope():
    """Clean up resources created within this block, preserving outer fixtures."""
    install()
    token = uuid.uuid4().hex
    previous = os.environ.get(SCOPE_ENV)
    with _lock:
        _scopes.append(token)
        os.environ[SCOPE_ENV] = _merge(previous, token)
    before = _spawned_any
    try:
        yield
    finally:
        try:
            has_dirs = any(token in s for s in _dirs.values())
            has_groups = any(token in e["scope"] for e in _groups.values())
            if has_dirs or has_groups or (_spawned_any and not before):
                _cleanup(scope=token)
        finally:
            with _lock:
                if token in _scopes:
                    _scopes.remove(token)
                if previous is None:
                    os.environ.pop(SCOPE_ENV, None)
                else:
                    os.environ[SCOPE_ENV] = previous


@contextlib.contextmanager
def session():
    """Wrap a test's main block; always clean up, including on exceptions."""
    global _terminating
    install()
    try:
        yield
    finally:
        cleanup()
        # Keep termination sticky until exit so exit handlers remain uninterrupted.


def _after_fork_child():
    global _lock, _defer_signals
    _lock = threading.RLock()
    _defer_signals = 0


def install():
    global _installed
    with _lock:
        if _installed:
            return
        _installed = True
        os.environ[OWNER_ENV] = _merge(os.environ.get(OWNER_ENV), _token)
        subprocess.Popen = ManagedPopen
        tempfile.mkdtemp = mkdtemp
        shutil.rmtree = _rmtree
        atexit.register(cleanup)
        try:
            os.register_at_fork(after_in_child=_after_fork_child)
        except AttributeError:
            pass

        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
                current = signal.getsignal(sig)
                if sig == signal.SIGHUP and current == signal.SIG_IGN:
                    continue
                _previous[sig] = current
                signal.signal(sig, _on_signal)

        original_run = unittest.TestCase.run

        def run(self, result=None):
            with scope():
                return original_run(self, result)

        run.__wrapped__ = original_run
        run.__doc__ = original_run.__doc__
        unittest.TestCase.run = run


def previous_signal_handler(sig):
    """Handler that was active before the harness installed its own."""
    return _previous.get(sig, signal.getsignal(sig))


sys.modules.setdefault("_proc", sys.modules[__name__])

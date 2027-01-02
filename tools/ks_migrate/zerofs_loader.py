"""Load a quiesced live view into the dataset's ZeroFS volume (ZFS->S3 reverse migration).

Runs a private stock ZeroFS instance on the dataset's normal volume URL (lib.workspace_s3_url), so the
next normal promote opens exactly this volume. grailctl serves <volume root>/data as the dataset
(cmd_promote: data_dir = <mnt>/data), so the live view is loaded there; other top-level entries stay.
A missing volume is created fresh by ZeroFS; an existing (stale) volume is overwritten at the
filesystem level: no S3 object is deleted by this code.

When invoked under sudo (euid == 0 with owner/SUDO_UID set), ZeroFS and its FUSE mount run in an
unprivileged worker subprocess as that user — never as root — inside an isolated worker-owned temp
directory under /tmp (so default 0700 root-owned --work-dir works and root never follows symlinks
inside a worker-owned directory).
The caller must hold the migration fence (owner = ks-migration sentinel) so no promote can race it.
"""
from __future__ import annotations

import ctypes
import json
import os
import pwd
import shutil
import signal
import stat
import subprocess
import contextlib
import sys
import tempfile
import time
from typing import Any, Callable, Iterator, Dict, List, Optional, Tuple

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
LIB_DIR = os.path.abspath(os.path.join(HERE, "..", "..", "lib"))
if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)

from adapters import CopyStats, sync_tree, tree_digest  # noqa: E402


class ZeroFsLoadError(RuntimeError):
    pass


def _test_pause(stage: str, meta: Optional[Dict[str, Any]] = None) -> None:
    sig_dir = os.environ.get("KS_MIGRATE_TEST_SIGNAL_DIR")
    if not sig_dir:
        return
    os.makedirs(sig_dir, exist_ok=True)
    marker = os.path.join(sig_dir, stage)
    with open(marker + ".tmp", "w") as f:
        json.dump(meta or {"pid": os.getpid()}, f)
    os.replace(marker + ".tmp", marker)
    if os.environ.get("KS_MIGRATE_TEST_PAUSE") != stage:
        return
    rel = os.path.join(sig_dir, f"release_{stage}")
    end = time.time() + 45.0
    while time.time() < end:
        if os.path.exists(rel):
            return
        time.sleep(0.1)


def _stop(pid: int, timeout: float = 20.0) -> None:
    if not pid or pid <= 1:
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    end = time.time() + timeout
    while time.time() < end:
        try:
            done, _ = os.waitpid(pid, os.WNOHANG)
            if done:
                return
        except ChildProcessError:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
        time.sleep(0.2)
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _write_pid_record(pid_file: str, rec: Dict[str, Any]) -> None:
    try:
        with open(pid_file + ".tmp", "w") as f:
            json.dump(rec, f)
        os.replace(pid_file + ".tmp", pid_file)
    except OSError:
        pass



_REAL_POPEN = subprocess.Popen


def _pdeathsig_preexec(parent: int) -> Callable[[], None]:
    def _fn() -> None:
        # Runs in the child after fork, before exec: no file on disk is executed, so a noexec /tmp is fine.
        ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGTERM, 0, 0, 0)  # PR_SET_PDEATHSIG
        if os.getppid() != parent:
            os._exit(143)
    return _fn


class _DieWithParentPopen(_REAL_POPEN):  # type: ignore[misc,valid-type]
    """Popen that arms PR_SET_PDEATHSIG in ZeroFS children started by zfs-migrate."""

    def __init__(self, args: Any, *a: Any, **kw: Any) -> None:
        argv = args if isinstance(args, (list, tuple)) else [args]
        prog = os.path.basename(os.fsdecode(argv[0])) if argv else ""
        if prog.startswith("zerofs") and kw.get("preexec_fn") is None and sys.platform.startswith("linux"):
            kw["preexec_fn"] = _pdeathsig_preexec(os.getpid())
        super().__init__(args, *a, **kw)


@contextlib.contextmanager
def _zerofs_dies_with_parent(lib: Any = None) -> Iterator[None]:
    """Make ZeroFS processes started through lib (start_zerofs_pair, zerofs_flush) die with this process."""
    lib_sp = getattr(lib, "subprocess", subprocess)
    patched = subprocess.Popen is not _REAL_POPEN or lib_sp.Popen is not _REAL_POPEN
    if patched or not sys.platform.startswith("linux"):
        yield
        return
    subprocess.Popen = _DieWithParentPopen  # type: ignore[misc]
    try:
        yield
    finally:
        subprocess.Popen = _REAL_POPEN  # type: ignore[misc]


def _exit_with_parent() -> None:
    """Worker (sudo path): terminate like Ctrl-C/SIGTERM when the zfs-migrate parent dies."""
    if not sys.platform.startswith("linux"):
        return
    ppid = int(os.environ.get("KS_MIGRATE_PARENT_PID") or os.getppid())
    try:
        ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGTERM, 0, 0, 0)
    except Exception:
        return
    if os.getppid() != ppid:
        os.kill(os.getpid(), signal.SIGTERM)

def _run_zerofs_op(lib: Any, cfg: Dict[str, Any], s3_url: str, zerofs_bin: str, workdir: str,
                   data_subdir: str, op: str, src_dir: Optional[str] = None,
                   dest_dir: Optional[str] = None, pid_file: Optional[str] = None) -> Dict[str, Any]:
    read_only = op in ("verify", "export_existing")
    rdir = tempfile.mkdtemp(prefix="ksmz-", dir="/tmp")
    os.chmod(rdir, 0o700)
    mnt = os.path.join(workdir, "zerofs-mnt")
    os.makedirs(workdir, exist_ok=True)
    cfg_path = os.path.join(rdir, "zerofs.toml")
    sock_9p, sock_rpc = os.path.join(rdir, "9.sock"), os.path.join(rdir, "r.sock")
    srv_log = os.path.join(workdir, "zerofs-srv.log")
    mnt_log = os.path.join(workdir, "zerofs-mnt.log")
    lib.write_zerofs_toml(cfg_path=cfg_path, cfg=cfg, s3_url=s3_url,
                          cache_dir=os.path.join(rdir, "cache"), sock_9p=sock_9p, sock_rpc=sock_rpc,
                          password_override=cfg["password"])
    srv_pid = None
    mnt_pid = None
    pids: Dict[str, Any] = {"mnt": mnt, "rdir": rdir}

    def _on_srv(pid: int, _st: Any) -> None:
        pids["srv_pid"] = pid
        if pid_file:
            _write_pid_record(pid_file, pids)

    with _zerofs_dies_with_parent(lib):
        try:
          srv_pid, mnt_pid = lib.start_zerofs_pair(zerofs_bin, cfg_path, sock_9p, sock_rpc, mnt,
                                                   srv_log, mnt_log, read_only=read_only, access="owner",
                                                   writeback=not read_only, sudo_mount=False,
                                                   on_srv_started=_on_srv)
          pids.update(srv_pid=srv_pid, mnt_pid=mnt_pid)
          if pid_file:
              _write_pid_record(pid_file, pids)
          data_dir = os.path.join(mnt, data_subdir)
          if os.path.islink(data_dir):
              raise ZeroFsLoadError(f"ZeroFS volume {data_subdir!r} is a symlink; refusing")
          if op == "load":
              assert src_dir is not None
              stats = CopyStats()
              sync_tree(src_dir, data_dir, stats, preserve_owner=True)
              _test_pause("in_load", {"worker_pid": os.getpid(), "srv_pid": srv_pid, "mnt_pid": mnt_pid,
                                      "euid": os.geteuid()})
              res: Dict[str, Any] = {"digest": tree_digest(data_dir), "stats": stats.as_dict()}
          elif op == "verify":
              res = {"digest": tree_digest(data_dir) if os.path.isdir(data_dir) else tree_digest(mnt)}
          elif op == "export_existing":
              assert dest_dir is not None
              if os.path.isdir(data_dir) and any(os.scandir(data_dir)):
                  sync_tree(data_dir, dest_dir, preserve_owner=True)
                  has_files = any(True for _, _, files in os.walk(dest_dir) for _ in files)
                  res = {"exists": True, "has_files": has_files}
              else:
                  res = {"exists": os.path.isdir(data_dir), "has_files": False}
          else:
              raise ZeroFsLoadError(f"unknown op: {op}")

          if not read_only:
              lib.fsync_tree(mnt)
          if not lib.unmount_fuse(mnt):
              raise ZeroFsLoadError(f"could not unmount {mnt}")
          if not read_only:
              lib.zerofs_flush(zerofs_bin, cfg_path, timeout=120.0)
          return res
        finally:
          try:
              lib.unmount_fuse(mnt, lazy_only=True)
          except Exception:
              pass
          if mnt_pid:
              _stop(mnt_pid, timeout=5.0)
          if srv_pid:
              _stop(srv_pid, timeout=20.0)
          shutil.rmtree(rdir, ignore_errors=True)


def _stage_readable_for(src: str, stage: str, uid: int, gid: int) -> None:
    """Copy src -> stage preserving ownership, then chown only entries unreadable by uid."""
    if os.path.exists(stage):
        shutil.rmtree(stage)
    sync_tree(src, stage, preserve_owner=True)
    os.lchown(stage, uid, gid)
    for root, dirs, files in os.walk(stage, followlinks=False):
        for n in list(dirs):
            p = os.path.join(root, n)
            st = os.lstat(p)
            if stat.S_ISLNK(st.st_mode):
                dirs.remove(n)
                continue
            mode = stat.S_IMODE(st.st_mode)
            readable = ((st.st_uid == uid and (mode & 0o500) == 0o500)
                        or (st.st_gid == gid and (mode & 0o050) == 0o050)
                        or (mode & 0o005) == 0o005)
            if not readable:
                os.lchown(p, uid, gid)
                os.chmod(p, mode)
        for n in files:
            p = os.path.join(root, n)
            st = os.lstat(p)
            if stat.S_ISLNK(st.st_mode):
                continue
            mode = stat.S_IMODE(st.st_mode)
            readable = ((st.st_uid == uid and (mode & 0o400) == 0o400)
                        or (st.st_gid == gid and (mode & 0o040) == 0o040)
                        or (mode & 0o004) == 0o004)
            if not readable:
                os.lchown(p, uid, gid)
                os.chmod(p, mode)


class ZeroFsLiveLoader:
    DATA_SUBDIR = "data"

    def __init__(self, lib: Any, cfg: Dict[str, Any], dataset: str, workdir: str,
                 owner: Optional[Tuple[int, int]] = None, s3_client: Any = None) -> None:
        self.lib, self.cfg, self.dataset = lib, cfg, dataset
        self.owner = owner
        self.s3_client = s3_client
        self.workdir = workdir
        self.s3_url = lib.workspace_s3_url(cfg, dataset)
        self.zerofs_bin = cfg.get("zerofs_bin") or lib.DEFAULT_ZEROFS_BIN

    def _volume_s3_prefix(self) -> str:
        pfx = str(self.cfg.get("prefix") or "").strip("/")
        return f"{pfx}/{self.dataset}/" if pfx else f"{self.dataset}/"

    def volume_exists_in_s3(self) -> bool:
        if self.s3_client is None:
            return True
        try:
            return bool(self.s3_client.list_keys(self._volume_s3_prefix(), max_keys=1))
        except Exception:
            return True

    def describe(self) -> Dict[str, Any]:
        return {"s3_url": self.s3_url, "zerofs_bin": self.zerofs_bin, "data_subdir": self.DATA_SUBDIR,
                "run_as": list(self.owner) if (os.geteuid() == 0 and self.owner) else None}

    def _cleanup_worker_pids(self, pid_file: str) -> None:
        if not os.path.isfile(pid_file):
            return
        try:
            with open(pid_file) as f:
                rec = json.load(f)
        except Exception:
            return
        mnt = rec.get("mnt")
        if mnt:
            try:
                self.lib.unmount_fuse(mnt, lazy_only=True)
            except Exception:
                pass
        for k in ("mnt_pid", "srv_pid"):
            p = rec.get(k)
            if isinstance(p, int) and p > 1:
                _stop(p, timeout=5.0)
        rdir = rec.get("rdir")
        if isinstance(rdir, str) and rdir.startswith("/tmp/ksmz-"):
            shutil.rmtree(rdir, ignore_errors=True)

    def _invoke(self, op: str, src_dir: Optional[str] = None, dest_dir: Optional[str] = None) -> Dict[str, Any]:
        os.makedirs(self.workdir, exist_ok=True)
        drop = os.geteuid() == 0 and self.owner is not None and self.owner[0] != 0
        if not drop:
            return _run_zerofs_op(self.lib, self.cfg, self.s3_url, self.zerofs_bin, self.workdir,
                                  self.DATA_SUBDIR, op, src_dir=src_dir, dest_dir=dest_dir)
        uid, gid = self.owner
        # Isolated per-invocation temp root under /tmp so default 0700 root --work-dir works
        # and root never performs symlink-following operations inside a worker-owned directory.
        wtmp = tempfile.mkdtemp(prefix="ksmz-w-", dir="/tmp")
        os.chmod(wtmp, 0o700)
        worker_run = os.path.join(wtmp, "run")
        os.makedirs(worker_run, mode=0o700)
        pid_file = os.path.join(worker_run, "pids.json")
        worker_src = None
        worker_dest = None
        if op == "load" and src_dir is not None:
            worker_src = os.path.join(wtmp, "stage-in")
            _stage_readable_for(src_dir, worker_src, uid, gid)
        if dest_dir is not None:
            worker_dest = os.path.join(worker_run, "export-out")
            os.makedirs(worker_dest, mode=0o700)
            os.chown(worker_dest, uid, gid)
        os.chown(worker_run, uid, gid)
        os.chown(wtmp, uid, gid)

        # Never leave extra_groups=None (which would inherit root's supplementary groups).
        extra_groups: List[int] = []
        env = dict(os.environ, KS_MIGRATE_PARENT_PID=str(os.getpid()))
        try:
            pw = pwd.getpwuid(uid)
            env["HOME"] = pw.pw_dir
            env["USER"] = pw.pw_name
            env["LOGNAME"] = pw.pw_name
            extra_groups = os.getgrouplist(pw.pw_name, gid)
        except KeyError:
            extra_groups = []
        payload = json.dumps({
            "cfg": {k: self.cfg.get(k) for k in ("password", "access_key", "secret_key",
                                                 "s3_endpoint", "bucket", "prefix", "region", "allow_http")},
            "s3_url": self.s3_url, "zerofs_bin": self.zerofs_bin, "workdir": worker_run,
            "data_subdir": self.DATA_SUBDIR, "op": op, "src_dir": worker_src,
            "dest_dir": worker_dest, "pid_file": pid_file,
        })
        try:
            proc = subprocess.run(
                [sys.executable, os.path.abspath(__file__), "--worker"],
                input=payload, text=True, capture_output=True, timeout=600,
                user=uid, group=gid, extra_groups=extra_groups, env=env,
            )
            if proc.returncode != 0:
                self._cleanup_worker_pids(pid_file)
                raise ZeroFsLoadError(f"ZeroFS worker ({op}) failed rc={proc.returncode}: "
                                      f"{proc.stderr.strip()[-1000:] or proc.stdout.strip()[-1000:]}")
            lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
            if not lines:
                raise ZeroFsLoadError(f"ZeroFS worker ({op}) produced no output")
            out = json.loads(lines[-1])
            if op == "export_existing" and dest_dir is not None and worker_dest and os.path.isdir(worker_dest):
                if out.get("has_files"):
                    sync_tree(worker_dest, dest_dir, preserve_owner=True)
            return out
        except subprocess.TimeoutExpired:
            self._cleanup_worker_pids(pid_file)
            raise ZeroFsLoadError(f"ZeroFS worker ({op}) timed out after 600s")
        finally:
            self._cleanup_worker_pids(pid_file)
            shutil.rmtree(wtmp, ignore_errors=True)

    def export_existing(self, dest_dir: str) -> bool:
        """If an existing ZeroFS volume has files in data/, copy them to dest_dir read-only."""
        if not self.volume_exists_in_s3():
            return False
        if os.path.exists(dest_dir):
            shutil.rmtree(dest_dir)
        os.makedirs(dest_dir, exist_ok=True)
        res = self._invoke("export_existing", dest_dir=dest_dir)
        return bool(res.get("has_files"))

    def load(self, live_src: str, stats: Optional[CopyStats] = None) -> Dict[str, Any]:
        """Make the volume data/ equal to live_src, flush, then re-open read-only and digest it."""
        want = tree_digest(live_src)
        res = self._invoke("load", src_dir=live_src)
        if stats is not None and isinstance(res.get("stats"), dict):
            s = res["stats"]
            stats.files_copied += int(s.get("files_copied", 0))
            stats.files_unchanged += int(s.get("files_unchanged", 0))
            stats.bytes_copied += int(s.get("bytes_copied", 0))
            stats.deleted += int(s.get("deleted", 0))
        if res.get("digest") != want:
            raise ZeroFsLoadError("ZeroFS volume differs from the live view right after loading")
        got = self.verify()
        if got != want:
            raise ZeroFsLoadError("ZeroFS volume differs from the live view after flush and re-open")
        return {"digest": got, "s3_url": self.s3_url}

    def verify(self) -> str:
        """Digest of the persisted volume, read through a fresh read-only ZeroFS instance."""
        return str(self._invoke("verify")["digest"])


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        import bot_ws_lib
        _exit_with_parent()
        req = json.loads(sys.stdin.read())
        out = _run_zerofs_op(
            bot_ws_lib, req["cfg"], req["s3_url"], req["zerofs_bin"], req["workdir"],
            req["data_subdir"], req["op"], src_dir=req.get("src_dir"), dest_dir=req.get("dest_dir"),
            pid_file=req.get("pid_file"),
        )
        print(json.dumps(out))

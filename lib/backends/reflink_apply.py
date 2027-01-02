#!/usr/bin/env python3
"""Apply identical-file extent sharing inside one dataset. Dry-run by default.

Never prints file names or contents. Skips SQLite databases and files that are
open for writing or recently modified.
"""
from __future__ import annotations

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import os
import stat
import struct
import sys
import tempfile
import time

SQLITE_MAGIC = b"SQLite format 3\x00"
SQLITE_SUFFIXES = (".db", ".sqlite", ".sqlite3", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal")
SQLITE_TAILS = ("-wal", "-shm", "-journal")
TEMP_PREFIX = ".ks-reflink-"

# struct file_dedupe_range { u64 src_offset; u64 src_length; u16 dest_count; u16 r1; u32 r2; info[] }
# struct file_dedupe_range_info { s64 dest_fd; u64 dest_offset; u64 bytes_deduped; s32 status; u32 reserved }
FIDEDUPERANGE = 0xC0189436
FICLONE = 0x40049409
FILE_DEDUPE_RANGE_SAME = 0
FILE_DEDUPE_RANGE_DIFFERS = 1


class ApplyError(Exception):
    pass


def open_ro(path, flags=0):
    base = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | flags
    try:
        return os.open(path, base | getattr(os, "O_NOATIME", 0))
    except PermissionError as e:
        if e.errno == errno.EPERM and hasattr(os, "O_NOATIME"):
            return os.open(path, base)
        raise


def is_sqlite_name(name):
    low = name.lower()
    if low.endswith(SQLITE_SUFFIXES):
        return True
    if low.endswith(SQLITE_TAILS) and any(x in low for x in (".db", ".sqlite")):
        return True
    return False


def mount_id(fd):
    try:
        with open(f"/proc/self/fdinfo/{fd}", "r", encoding="ascii") as f:
            for line in f:
                if line.startswith("mnt_id:"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None


def writable_open_inodes():
    """Return set of (dev, ino) currently opened for writing or mapped writable."""
    found = set()
    self_pid = str(os.getpid())
    try:
        pids = os.listdir("/proc")
    except OSError:
        raise ApplyError("cannot inspect open files") from None
    for pid in pids:
        if not pid.isdigit() or pid == self_pid:
            continue
        fd_dir = f"/proc/{pid}/fd"
        try:
            fds = os.listdir(fd_dir)
        except OSError:
            continue
        for fd in fds:
            path = f"{fd_dir}/{fd}"
            try:
                st = os.stat(path)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            flags = None
            try:
                with open(f"/proc/{pid}/fdinfo/{fd}", "r", encoding="ascii") as info:
                    for line in info:
                        if line.startswith("flags:"):
                            flags = int(line.split()[1], 8)
                            break
            except OSError:
                continue
            if flags is not None and (flags & os.O_ACCMODE) != os.O_RDONLY:
                found.add((st.st_dev, st.st_ino))
        try:
            with open(f"/proc/{pid}/maps", "r", encoding="utf-8", errors="replace") as maps:
                for line in maps:
                    parts = line.split()
                    if len(parts) < 5:
                        continue
                    perms = parts[1]
                    if "w" not in perms:
                        continue
                    try:
                        ino = int(parts[4])
                    except ValueError:
                        continue
                    if ino == 0:
                        continue
                    span = parts[0]
                    try:
                        mst = os.stat(f"/proc/{pid}/map_files/{span}")
                    except OSError:
                        # Without the mapping's device, an inode number alone can collide.
                        continue
                    if stat.S_ISREG(mst.st_mode):
                        found.add((mst.st_dev, mst.st_ino))
        except OSError:
            continue
    return found


def being_written(st, writers, quiet_seconds, now):
    if (st.st_dev, st.st_ino) in writers or ("ino", st.st_ino) in writers:
        return True
    if quiet_seconds > 0 and (now - st.st_mtime) < quiet_seconds:
        return True
    return False


def hash_fd(fd, size):
    h = hashlib.blake2b(digest_size=16)
    off = 0
    while off < size:
        chunk = os.pread(fd, min(1024 * 1024, size - off), off)
        if not chunk:
            break
        h.update(chunk)
        off += len(chunk)
    if off != size:
        raise OSError("short read")
    return h.digest()


def same_bytes(fd_a, fd_b, size):
    off = 0
    while off < size:
        n = min(1024 * 1024, size - off)
        a = os.pread(fd_a, n, off)
        b = os.pread(fd_b, n, off)
        if a != b or len(a) != n:
            return False
        off += n
    return True


def fideduperange(src_fd, dst_fd, length):
    info = struct.pack("=qQqiI", dst_fd, 0, 0, 0, 0)
    header = struct.pack("=QQHHI", 0, length, 1, 0, 0)
    buf = bytearray(header + info)
    fcntl.ioctl(src_fd, FIDEDUPERANGE, buf, True)
    dest_fd, dest_offset, bytes_deduped, status, reserved = struct.unpack("=qQqiI", buf[24:])
    return status, bytes_deduped


def copy_xattrs(src_fd, dst_fd):
    try:
        names = os.listxattr(src_fd)
    except OSError as e:
        if e.errno in (errno.ENOTSUP, errno.EOPNOTSUPP):
            return
        raise
    for name in names:
        os.setxattr(dst_fd, name, os.getxattr(src_fd, name))


def atomic_replace(src_path, dst_path, dst_st):
    directory = os.path.dirname(dst_path)
    fd_tmp = None
    tmp = None
    src_fd = None
    try:
        src_fd = open_ro(src_path)
        fd_tmp, tmp = tempfile.mkstemp(prefix=TEMP_PREFIX, dir=directory)
        # Only FICLONE is accepted here. copy_file_range may silently copy bytes
        # without sharing extents, which would replace the file and save nothing.
        fcntl.ioctl(fd_tmp, FICLONE, src_fd)
        if os.fstat(fd_tmp).st_size != dst_st.st_size:
            raise OSError("clone size mismatch")
        os.fchmod(fd_tmp, stat.S_IMODE(dst_st.st_mode))
        try:
            os.fchown(fd_tmp, dst_st.st_uid, dst_st.st_gid)
        except PermissionError:
            raise OSError("cannot preserve owner")
        copy_xattrs_from_path(dst_path, fd_tmp)
        os.fsync(fd_tmp)
        os.close(fd_tmp)
        fd_tmp = None
        os.utime(tmp, ns=(dst_st.st_atime_ns, dst_st.st_mtime_ns), follow_symlinks=False)
        os.replace(tmp, dst_path)
        tmp = None
    finally:
        if fd_tmp is not None:
            os.close(fd_tmp)
        if tmp is not None:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        if src_fd is not None:
            os.close(src_fd)


def copy_xattrs_from_path(path, dst_fd):
    try:
        names = os.listxattr(path, follow_symlinks=False)
    except OSError as e:
        if e.errno in (errno.ENOTSUP, errno.EOPNOTSUPP):
            return
        raise
    for name in names:
        os.setxattr(dst_fd, name, os.getxattr(path, name, follow_symlinks=False))


def walk_files(root):
    root = os.path.abspath(root)
    st_root = os.lstat(root)
    if stat.S_ISLNK(st_root.st_mode) or not stat.S_ISDIR(st_root.st_mode):
        raise ApplyError("dataset root must be a directory")
    root_fd = open_ro(root, os.O_DIRECTORY)
    try:
        root_mnt = mount_id(root_fd)
        root_dev = os.fstat(root_fd).st_dev
    finally:
        os.close(root_fd)
    files = []
    skipped = {
        "symlink": 0, "special": 0, "sqlite": 0, "hardlink": 0,
        "other_mount": 0, "empty": 0, "unreadable": 0,
    }
    stack = [root]
    while stack:
        dp = stack.pop()
        try:
            entries = list(os.scandir(dp))
        except OSError:
            skipped["unreadable"] += 1
            continue
        for ent in entries:
            if ent.name.startswith(TEMP_PREFIX):
                continue
            try:
                st = ent.stat(follow_symlinks=False)
            except OSError:
                skipped["unreadable"] += 1
                continue
            if stat.S_ISLNK(st.st_mode):
                skipped["symlink"] += 1
                continue
            if stat.S_ISDIR(st.st_mode):
                if st.st_dev != root_dev:
                    skipped["other_mount"] += 1
                    continue
                stack.append(ent.path)
                continue
            if not stat.S_ISREG(st.st_mode):
                skipped["special"] += 1
                continue
            if st.st_dev != root_dev:
                skipped["other_mount"] += 1
                continue
            if st.st_nlink > 1:
                skipped["hardlink"] += 1
                continue
            if st.st_size == 0:
                skipped["empty"] += 1
                continue
            if is_sqlite_name(ent.name):
                skipped["sqlite"] += 1
                continue
            files.append((ent.path, st))
    return files, skipped, root_dev, root_mnt


def inspect(path, st):
    fd = open_ro(path)
    try:
        now_st = os.fstat(fd)
        if (now_st.st_ino != st.st_ino or now_st.st_dev != st.st_dev or
                not stat.S_ISREG(now_st.st_mode)):
            raise OSError("changed")
        head = os.pread(fd, 16, 0)
        if head.startswith(SQLITE_MAGIC):
            return None, "sqlite"
        digest = hash_fd(fd, now_st.st_size)
        return (digest, now_st), None
    finally:
        os.close(fd)


def plan_groups(files, writers, quiet, skipped):
    groups = {}
    busy = 0
    now = time.time()
    for path, st in files:
        if being_written(st, writers, quiet, now):
            busy += 1
            continue
        try:
            info, why = inspect(path, st)
        except OSError:
            skipped["unreadable"] += 1
            continue
        if why == "sqlite":
            skipped["sqlite"] += 1
            continue
        digest, now_st = info
        groups.setdefault((now_st.st_size, digest), []).append((path, now_st))
    skipped["busy_or_recent"] = busy
    return groups


def apply_pair(src, dst, execute, writers, quiet, quiesced=False):
    src_path, src_st = src
    dst_path, dst_st = dst
    now = time.time()
    if being_written(src_st, writers, quiet, now) or being_written(dst_st, writers, quiet, now):
        return "skipped_busy", None
    if not execute:
        return "planned", "fideduperange_or_replace"
    src_fd = dst_fd = None
    try:
        src_fd = open_ro(src_path)
        dst_fd = os.open(dst_path, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW)
        s1 = os.fstat(src_fd)
        d1 = os.fstat(dst_fd)
        if s1.st_size != d1.st_size or s1.st_ino == d1.st_ino:
            return "skipped_changed", None
        if not same_bytes(src_fd, dst_fd, s1.st_size):
            return "skipped_changed", None
        writers2 = writable_open_inodes()
        if being_written(s1, writers2, quiet, time.time()) or being_written(d1, writers2, quiet, time.time()):
            return "skipped_busy", None
        if (s1.st_mtime_ns != src_st.st_mtime_ns or d1.st_mtime_ns != dst_st.st_mtime_ns or
                s1.st_ctime_ns != src_st.st_ctime_ns or d1.st_ctime_ns != dst_st.st_ctime_ns):
            return "skipped_changed", None
        try:
            status, shared = fideduperange(src_fd, dst_fd, s1.st_size)
            if status == FILE_DEDUPE_RANGE_SAME and shared == s1.st_size:
                return "shared", "fideduperange"
            if status == FILE_DEDUPE_RANGE_DIFFERS:
                return "skipped_changed", None
        except OSError:
            pass
    finally:
        if src_fd is not None:
            os.close(src_fd)
        if dst_fd is not None:
            os.close(dst_fd)

    # Fallback: atomic replace. It can lose a concurrent write, so it runs only
    # when the dataset is quiesced.
    if not quiesced:
        return "skipped_not_quiesced", "replace"
    try:
        s2 = os.lstat(src_path)
        d2 = os.lstat(dst_path)
    except OSError:
        return "skipped_changed", None
    if not stat.S_ISREG(s2.st_mode) or not stat.S_ISREG(d2.st_mode):
        return "skipped_changed", None
    writers3 = writable_open_inodes()
    if being_written(s2, writers3, quiet, time.time()) or being_written(d2, writers3, quiet, time.time()):
        return "skipped_busy", None
    if (s2.st_mtime_ns != src_st.st_mtime_ns or d2.st_mtime_ns != dst_st.st_mtime_ns or
            s2.st_size != d2.st_size or d2.st_nlink != 1):
        return "skipped_changed", None
    try:
        atomic_replace(src_path, dst_path, d2)
    except OSError:
        return "failed", "replace"
    return "shared", "replace"


def run(root, execute, quiet, quiesced=False):
    files, skipped, root_dev, root_mnt = walk_files(root)
    writers = writable_open_inodes()
    groups = plan_groups(files, writers, quiet, skipped)
    counts = {
        "planned": 0, "shared": 0, "skipped_busy": 0, "skipped_changed": 0,
        "skipped_not_quiesced": 0, "failed": 0,
    }
    methods = {"fideduperange": 0, "replace": 0, "fideduperange_or_replace": 0}
    planned_bytes = 0
    groups_with_dups = 0
    for members in groups.values():
        if len(members) < 2:
            continue
        groups_with_dups += 1
        members = sorted(members, key=lambda x: (x[1].st_mtime_ns, x[1].st_ino))
        source = members[0]
        for dst in members[1:]:
            status, method = apply_pair(source, dst, execute, writers, quiet, quiesced)
            counts[status] = counts.get(status, 0) + 1
            if method:
                methods[method] = methods.get(method, 0) + 1
            if status in ("planned", "shared"):
                planned_bytes += dst[1].st_size
    return {
        "schema": "keelstate.zfs.reflink-apply.v1",
        "execute": bool(execute),
        "dry_run": not execute,
        "files_considered": len(files),
        "duplicate_groups": groups_with_dups,
        "logical_bytes_shared_or_planned": planned_bytes,
        "counts": counts,
        "methods": methods,
        "skipped": skipped,
    }


def main(argv=None):
    p = argparse.ArgumentParser(description="Share extents of identical files in one dataset. Dry-run by default.")
    p.add_argument("dataset")
    p.add_argument("--execute", action="store_true", help="apply changes; default is dry-run")
    p.add_argument("--quiesced", action="store_true",
                   help="confirm the dataset is quiesced; required for atomic replace")
    p.add_argument("--lease", help="exclusive lock file held for the duration of --execute")
    p.add_argument("--quiet-seconds", type=float, default=2.0,
                   help="skip files modified more recently than this")
    p.add_argument("--advisor-json", help="advisor output; apply only if the dataset recommendation is reflink")
    p.add_argument("--dataset-id", default=None, help="anonymous dataset id inside advisor JSON")
    args = p.parse_args(argv)
    try:
        if args.quiet_seconds < 0:
            raise ApplyError("quiet seconds must be non-negative")
        if args.advisor_json:
            with open(args.advisor_json, "r", encoding="utf-8") as f:
                doc = json.load(f)
            items = doc.get("datasets") or []
            chosen = None
            if args.dataset_id:
                for item in items:
                    if item.get("dataset") == args.dataset_id:
                        chosen = item
                        break
            elif len(items) == 1:
                chosen = items[0]
            if chosen is None:
                raise ApplyError("advisor output does not identify one dataset")
            rec = (chosen.get("analysis") or {}).get("recommendation")
            if rec != "reflink":
                print(json.dumps({
                    "schema": "keelstate.zfs.reflink-apply.v1",
                    "execute": False,
                    "dry_run": True,
                    "skipped_reason": "recommendation_is_not_reflink",
                    "recommendation": rec,
                }, indent=2))
                return 0
        lease_fd = None
        if args.execute and args.lease:
            lease_fd = os.open(args.lease, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
            try:
                fcntl.flock(lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(lease_fd)
                raise ApplyError("exclusive lease is held by another process") from None
            args.quiesced = True
        if args.execute and not args.quiesced:
            # FIDEDUPERANGE is attempted first; replace is refused unless quiesced.
            pass
        try:
            result = run(args.dataset, args.execute, args.quiet_seconds, args.quiesced)
        finally:
            if lease_fd is not None:
                fcntl.flock(lease_fd, fcntl.LOCK_UN)
                os.close(lease_fd)
        json.dump(result, sys.stdout, indent=2)
        sys.stdout.write("\n")
        return 1 if result["counts"].get("failed") else 0
    except ApplyError as e:
        print(f"reflink_apply: {e}", file=sys.stderr)
        return 2
    except (OSError, ValueError, json.JSONDecodeError):
        print("reflink_apply: error", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

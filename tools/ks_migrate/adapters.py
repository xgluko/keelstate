"""Real adapters for Keelstate backend migration (round 2).

- DiskS3: an on-disk object store speaking the s3_epoch.S3Client.request() contract
  (GET with Range, PUT with If-Match / If-None-Match, DELETE, ListObjectsV2), so the
  real pitr_lib.PitrStore and s3_epoch.EpochStore run unchanged against local files.
- S3PitrAdapter: reads/writes PITR history through the real pitr_lib.
- ZfsCommandAdapter: drives ZFS through argv commands (real zfs or a command fake).
- Streaming, bounded-memory tree copy with per-snapshot deltas.
"""
from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import threading
import urllib.parse
import xml.sax.saxutils as sx
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

BUF = 1 << 20  # 1 MiB streaming buffer

SNAP_NAME_RE = re.compile(
    r"^ks-pitr-(?P<tier>[a-z0-9_-]+)-e(?P<epoch>\d+)-g(?P<gen>\d+)-(?P<ts>\d{8}T\d{6}Z)(?:-(?P<suffix>[a-z0-9_-]+))?$"
)
PRE_RESTORE_RE = re.compile(r"^ks-pre-restore-e(?P<epoch>\d+)-(?P<ts>\d{8}T\d{6}Z)$")


class AdapterError(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# On-disk S3
# ---------------------------------------------------------------------------

class DiskS3:
    """Objects live as files under root/objects; ETags in root/etags.json. Conditional writes are atomic under a lock."""

    def __init__(self, root: str) -> None:
        self.root = root
        self.obj = os.path.join(root, "objects")
        os.makedirs(self.obj, exist_ok=True)
        self.meta_path = os.path.join(root, "etags.json")
        self.lock = threading.Lock()
        self.seq = 0
        self.calls: List[Tuple[str, str]] = []

    def _meta(self) -> Dict[str, str]:
        if not os.path.exists(self.meta_path):
            return {}
        with open(self.meta_path) as f:
            return json.load(f)

    def _save_meta(self, m: Dict[str, str]) -> None:
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(m, f)
        os.replace(tmp, self.meta_path)

    def _path(self, key: str) -> str:
        key = urllib.parse.unquote(key).lstrip("/")
        if ".." in key.split("/"):
            raise AdapterError("bad key")
        return os.path.join(self.obj, key)

    def _etag(self, data: bytes) -> str:
        self.seq += 1
        return hashlib.md5(data).hexdigest() + f"-{self.seq}"

    def request(self, method: str, key: str = "", body: bytes = b"", query: Optional[Dict[str, str]] = None,
                extra_headers: Optional[Dict[str, str]] = None, **kwargs: Any) -> Tuple[int, Optional[str], bytes]:
        headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
        query = query or {}
        with self.lock:
            self.calls.append((method, key))
            meta = self._meta()
            if method == "GET" and query.get("list-type") == "2":
                prefix = query.get("prefix", "")
                keys = sorted(k for k in meta if k.startswith(prefix))
                parts = ['<?xml version="1.0"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
                         "<IsTruncated>false</IsTruncated>"]
                for k in keys:
                    p = self._path(k)
                    mtime = dt.datetime.fromtimestamp(os.path.getmtime(p), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    parts.append(f"<Contents><Key>{sx.escape(k)}</Key><Size>{os.path.getsize(p)}</Size>"
                                 f"<LastModified>{mtime}</LastModified><ETag>&quot;{meta[k]}&quot;</ETag></Contents>")
                parts.append("</ListBucketResult>")
                return 200, None, "".join(parts).encode()
            k = urllib.parse.unquote(key).lstrip("/")
            p = self._path(k)
            if method in ("GET", "HEAD"):
                if k not in meta or not os.path.exists(p):
                    return 404, None, b""
                with open(p, "rb") as f:
                    data = f.read()
                if "range" in headers:
                    a, b = map(int, headers["range"].removeprefix("bytes=").split("-"))
                    return 206, meta[k], data[a:b + 1]
                return 200, meta[k], data
            if method == "PUT":
                exists = k in meta
                if headers.get("if-none-match") == "*" and exists:
                    return 412, None, b""
                if "if-match" in headers:
                    want = headers["if-match"].strip('"')
                    if not exists or meta[k] != want:
                        return 412, None, b""
                os.makedirs(os.path.dirname(p), exist_ok=True)
                tmp = p + ".tmp"
                with open(tmp, "wb") as f:
                    f.write(body)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, p)
                meta[k] = self._etag(body)
                self._save_meta(meta)
                return 200, meta[k], b""
            if method == "DELETE":
                if os.path.exists(p):
                    os.unlink(p)
                meta.pop(k, None)
                self._save_meta(meta)
                return 204, None, b""
            return 400, None, b""


# ---------------------------------------------------------------------------
# Streaming tree helpers
# ---------------------------------------------------------------------------

def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(BUF)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def copy_stream(src: str, dst: str) -> int:
    n = 0
    with open(src, "rb") as r, open(dst, "wb") as w:
        while True:
            b = r.read(BUF)
            if not b:
                break
            w.write(b)
            n += len(b)
    st = os.stat(src)
    os.chmod(dst, stat.S_IMODE(st.st_mode))
    os.utime(dst, ns=(st.st_atime_ns, st.st_mtime_ns))
    return n


def walk_tree(root: str) -> Iterator[Tuple[str, str, os.stat_result]]:
    """Yield (relpath, kind, lstat) for every entry under root, sorted, without following symlinks."""
    if not os.path.isdir(root):
        raise AdapterError(f"tree root is missing or not a directory: {root}")
    def _onerror(err: OSError) -> None:
        raise AdapterError(f"cannot traverse {root}: {err}") from err
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False, onerror=_onerror):
        if os.path.abspath(dirpath) == os.path.abspath(root) and ".zfs" in dirnames:
            dirnames.remove(".zfs")  # ZFS snapshot control directory is not dataset content
        # Directory symlinks appear in dirnames under followlinks=False; emit them as symlinks
        # and do not descend into them.
        dir_symlinks: List[str] = []
        for dn in list(dirnames):
            if os.path.islink(os.path.join(dirpath, dn)):
                dirnames.remove(dn)
                dir_symlinks.append(dn)
        dirnames.sort()
        rel_dir = os.path.relpath(dirpath, root)
        if rel_dir != ".":
            yield rel_dir.replace(os.sep, "/"), "dir", os.lstat(dirpath)
        for fn in sorted(list(filenames) + dir_symlinks):
            ap = os.path.join(dirpath, fn)
            st = os.lstat(ap)
            rel = os.path.relpath(ap, root).replace(os.sep, "/")
            if stat.S_ISLNK(st.st_mode):
                yield rel, "symlink", st
            elif stat.S_ISREG(st.st_mode):
                yield rel, "file", st
            else:
                yield rel, "other", st


def tree_digest(root: str, regular_only: bool = False) -> str:
    """Full digest of a directory tree. regular_only mirrors what S3 PITR stores (regular files, mode & 0o777)."""
    h = hashlib.sha256()
    entries = list(walk_tree(root))
    if regular_only:
        for rel, kind, st in sorted(e for e in entries if e[1] == "file"):
            h.update(b"F\x00" + rel.encode() + b"\x00" + str(stat.S_IMODE(st.st_mode) & 0o777).encode() + b"\x00"
                     + sha256_file(os.path.join(root, rel)).encode() + b"\n")
        return h.hexdigest()
    for rel, kind, st in entries:
        ap = os.path.join(root, rel)
        mode = oct(stat.S_IMODE(st.st_mode)).encode()
        if kind == "file":
            h.update(b"F\x00" + rel.encode() + b"\x00" + mode + b"\x00" + sha256_file(ap).encode() + b"\n")
        elif kind == "symlink":
            h.update(b"L\x00" + rel.encode() + b"\x00" + os.readlink(ap).encode() + b"\n")
        elif kind == "dir":
            h.update(b"D\x00" + rel.encode() + b"\x00" + mode + b"\n")
    return h.hexdigest()


def is_sqlite(path: str) -> bool:
    try:
        with open(path, "rb") as f:
            return f.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


def sqlite_logical_digest(path: str) -> str:
    """Hash of the logical SQL dump. pitr_lib stores SQLite files through sqlite3_backup
    (backup_and_check_sqlite), which may rewrite bytes (header change counter etc.), so raw
    bytes of a SQLite file are not comparable across the S3 PITR boundary."""
    h = hashlib.sha256()
    c = sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)
    try:
        for line in c.iterdump():
            h.update(line.encode("utf-8", "surrogateescape") + b"\n")
    finally:
        c.close()
    return h.hexdigest()


def content_digest(root: str, regular_only: bool = True) -> str:
    """Like tree_digest, but SQLite files are hashed by logical content."""
    h = hashlib.sha256()
    entries = list(walk_tree(root))
    for rel, kind, st in entries:
        ap = os.path.join(root, rel)
        mode = oct(stat.S_IMODE(st.st_mode)).encode()
        if kind == "file":
            fh = sqlite_logical_digest(ap) if is_sqlite(ap) else sha256_file(ap)
            m = str(stat.S_IMODE(st.st_mode) & 0o777).encode() if regular_only else mode
            h.update(b"F\x00" + rel.encode() + b"\x00" + m + b"\x00" + fh.encode() + b"\n")
        elif not regular_only and kind == "symlink":
            h.update(b"L\x00" + rel.encode() + b"\x00" + os.readlink(ap).encode() + b"\n")
        elif not regular_only and kind == "dir":
            h.update(b"D\x00" + rel.encode() + b"\x00" + mode + b"\n")
    return h.hexdigest()


def pitr_merkle_of_dir(root: str, merkle_fn: Callable[[List[Dict[str, Any]]], str]) -> str:
    files = []
    for rel, kind, st in walk_tree(root):
        if kind == "file":
            files.append({"path": rel, "mode": stat.S_IMODE(st.st_mode) & 0o777,
                          "sha256": sha256_file(os.path.join(root, rel))})
    return merkle_fn(files)


class CopyStats:
    def __init__(self) -> None:
        self.bytes_copied = 0
        self.files_copied = 0
        self.files_unchanged = 0
        self.files_linked = 0
        self.deleted = 0

    def as_dict(self) -> Dict[str, int]:
        return dict(self.__dict__)


def _try_lchown(path: str, uid: int, gid: int) -> None:
    try:
        os.lchown(path, uid, gid)
    except (PermissionError, OSError):
        pass


def sync_tree(src: str, dst: str, stats: Optional[CopyStats] = None, link_unchanged_from: Optional[str] = None,
              preserve_owner: bool = True) -> CopyStats:
    """Make dst equal to src, touching only entries that differ (per-snapshot delta). Streams file data."""
    stats = stats or CopyStats()
    if os.path.islink(dst):
        raise AdapterError(f"destination root is a symlink: {dst}")
    os.makedirs(dst, exist_ok=True)
    want: Dict[str, Tuple[str, os.stat_result]] = {rel: (kind, st) for rel, kind, st in walk_tree(src)}
    have: Dict[str, Tuple[str, os.stat_result]] = {rel: (kind, st) for rel, kind, st in walk_tree(dst)}
    # Existing read-only destination dirs must allow deletions and writes below them.
    for rel, (kind, st) in have.items():
        if kind == "dir":
            p_ = os.path.join(dst, rel)
            if not stat.S_IMODE(st.st_mode) & stat.S_IWUSR:
                os.chmod(p_, stat.S_IMODE(st.st_mode) | stat.S_IRWXU)
    dst_root_mode = stat.S_IMODE(os.stat(dst).st_mode)
    if not dst_root_mode & stat.S_IWUSR:
        os.chmod(dst, dst_root_mode | stat.S_IRWXU)
    # delete extras (deepest first)
    for rel in sorted(set(have) - set(want), key=lambda r: r.count("/"), reverse=True):
        p = os.path.join(dst, rel)
        if have[rel][0] == "dir":
            if os.path.isdir(p) and not os.listdir(p):
                os.rmdir(p)
        elif os.path.lexists(p):
            os.unlink(p)
        stats.deleted += 1
    hardlinked: Dict[Tuple[int, int], str] = {}
    deferred_dirs: List[Tuple[str, os.stat_result]] = []
    try:
        for rel in sorted(want, key=lambda r: r.count("/")):
            kind, st = want[rel]
            sp, dp = os.path.join(src, rel), os.path.join(dst, rel)
            cur = have.get(rel)
            if cur and cur[0] != kind:
                if cur[0] == "dir":
                    shutil.rmtree(dp)
                else:
                    os.unlink(dp)
                cur = None
            if kind == "dir":
                if os.path.islink(dp):
                    os.unlink(dp)
                os.makedirs(dp, exist_ok=True)
                if preserve_owner:
                    _try_lchown(dp, st.st_uid, st.st_gid)
                # Apply the final mode after children are written (a read-only source dir must stay fillable).
                os.chmod(dp, stat.S_IMODE(st.st_mode) | stat.S_IRWXU)
                deferred_dirs.append((dp, st))
            elif kind == "symlink":
                tgt = os.readlink(sp)
                if cur and os.readlink(dp) == tgt:
                    if preserve_owner and (cur[1].st_uid != st.st_uid or cur[1].st_gid != st.st_gid):
                        _try_lchown(dp, st.st_uid, st.st_gid)
                    stats.files_unchanged += 1
                    continue
                if os.path.lexists(dp):
                    os.unlink(dp)
                os.symlink(tgt, dp)
                if preserve_owner:
                    _try_lchown(dp, st.st_uid, st.st_gid)
                stats.files_copied += 1
            elif kind == "file":
                if st.st_nlink > 1:
                    first = hardlinked.get((st.st_dev, st.st_ino))
                    if first is not None and os.path.isfile(first):
                        if os.path.lexists(dp):
                            if os.path.isfile(dp) and os.stat(dp).st_ino == os.stat(first).st_ino and os.stat(dp).st_dev == os.stat(first).st_dev:
                                stats.files_unchanged += 1
                                continue
                            os.unlink(dp)
                        os.link(first, dp)
                        stats.files_copied += 1
                        continue
                    hardlinked[(st.st_dev, st.st_ino)] = dp
                if st.st_nlink <= 1 and cur and cur[0] == "file" and cur[1].st_nlink > 1 and os.path.lexists(dp):
                    os.unlink(dp)  # source copy is independent; do not keep a stale hard link in dst
                    cur = None
                if cur and cur[1].st_size == st.st_size and sha256_file(dp) == sha256_file(sp):
                    if preserve_owner and (cur[1].st_uid != st.st_uid or cur[1].st_gid != st.st_gid):
                        _try_lchown(dp, st.st_uid, st.st_gid)
                    if stat.S_IMODE(cur[1].st_mode) != stat.S_IMODE(st.st_mode):
                        os.chmod(dp, stat.S_IMODE(st.st_mode))
                    stats.files_unchanged += 1
                    continue
                if os.path.lexists(dp):
                    os.unlink(dp)
                stats.bytes_copied += copy_stream(sp, dp)
                if preserve_owner:
                    _try_lchown(dp, st.st_uid, st.st_gid)
                    os.chmod(dp, stat.S_IMODE(st.st_mode))
                stats.files_copied += 1
    finally:
        if stat.S_IMODE(os.stat(dst).st_mode) != dst_root_mode:
            os.chmod(dst, dst_root_mode)
        for dp, st in sorted(deferred_dirs, key=lambda x: x[0].count(os.sep), reverse=True):
            os.chmod(dp, stat.S_IMODE(st.st_mode))
        for rel, (kind, st) in have.items():
            if kind == "dir" and rel not in want:
                p_ = os.path.join(dst, rel)
                if os.path.isdir(p_) and not os.path.islink(p_):
                    os.chmod(p_, stat.S_IMODE(st.st_mode))
    return stats


def sqlite_integrity(root: str) -> List[Tuple[str, bool, str]]:
    out = []
    for rel, kind, st in walk_tree(root):
        if kind != "file":
            continue
        p = os.path.join(root, rel)
        with open(p, "rb") as f:
            if f.read(16) != b"SQLite format 3\x00":
                continue
        try:
            c = sqlite3.connect(f"file:{p}?mode=ro&immutable=1", uri=True)
            try:
                r = c.execute("PRAGMA integrity_check;").fetchone()
                out.append((rel, bool(r) and r[0] == "ok", str(r[0]) if r else "none"))
            finally:
                c.close()
        except sqlite3.DatabaseError as e:
            out.append((rel, False, str(e)))
    return out


# ---------------------------------------------------------------------------
# S3 PITR adapter (real pitr_lib)
# ---------------------------------------------------------------------------

class S3PitrAdapter:
    name = "s3_zerofs"

    def __init__(self, store: Any, pitr_lib: Any, workdir: str) -> None:
        self.store = store
        self.pitr = pitr_lib
        self.workdir = workdir
        os.makedirs(workdir, exist_ok=True)

    def history(self) -> List[Dict[str, Any]]:
        ring, _, warns = self.store.read_ring(verify=True)
        if ring is None:
            return []
        bad = [w for w in warns if "mismatch" in w or w.startswith("Corrupt")]
        if bad:
            raise AdapterError("ring integrity: " + "; ".join(bad))
        out = []
        for e in sorted(ring.get("entries", []), key=lambda x: int(x["txg"])):
            out.append({"id": f"txg:{e['txg']}", "txg": int(e["txg"]), "timestamp": e["timestamp"],
                        "tier": e.get("tier", "hot"), "epoch": int(e.get("epoch", 0)),
                        "merkle_root": e["merkle_root"], "kind": "pitr",
                        "restored_from": (f"txg:{e['cas_root']['restored_from_txg']}"
                                          if (e.get("cas_root") or {}).get("restored_from_txg") else None),
                        "holds": []})
        return out

    def materialize(self, point_id: str, dest: str) -> None:
        if os.path.exists(dest):
            shutil.rmtree(dest)
        self.store.restore(point_id, to_dir=dest)

    def ring_frozen(self) -> bool:
        ring, _, _ = self.store.read_ring(verify=True)
        return bool(ring and ring.get("handover_pending"))

    def write_point(self, staging: str, point: Dict[str, Any], max_epoch: Optional[int] = None) -> str:
        # ring epochs must be monotonic and must never exceed the authoritative fenced owner epoch.
        ring, _, _ = self.store.read_ring(verify=True)
        ring_ep = 0
        if ring:
            ring_ep = max([int(ring.get("head_epoch", 0) or 0), int(ring.get("owner_epoch", 0) or 0)]
                          + [int(e.get("epoch", 0) or 0) for e in ring.get("entries", [])])
        pt_ep = int(point["epoch"] or 0)
        if max_epoch is not None and (pt_ep > max_epoch or ring_ep > max_epoch):
            raise AdapterError(f"epoch {max(pt_ep, ring_ep)} exceeds fenced owner epoch {max_epoch}; refusing PITR write")
        ep = max(pt_ep, getattr(self, "_last_epoch", 0), ring_ep) or None
        res = self.store.snapshot(staging, tier=point["tier"] if point["kind"] == "pitr" else "hot",
                                  force=True, timestamp_override=point["timestamp"],
                                  expected_epoch=ep)
        self._last_epoch = ep or 0
        self.last_written_epoch = ep or 0
        if res.get("skipped"):
            raise AdapterError(f"target snapshot skipped unexpectedly: {res}")
        return f"txg:{res['uberblock']['txg']}"

    # Sidecar for old-volume entries that PITR does not store (*.tmp, *.pyc, excluded dirs,
    # symlinks, empty dirs). Encrypted with the PITR key, written once (If-None-Match: *), never deleted.
    def _sidecar_key(self, name: str) -> str:
        st = self.store
        p = f"{st.base_prefix}/" if st.base_prefix else ""
        return f"{p}pitr/{st.dataset}/migration-sidecar/{name}"

    def put_sidecar(self, name: str, data: bytes) -> str:
        key = self._sidecar_key(name)
        blob = self.pitr._encrypt_blob(self.store.key, data, key.encode("utf-8"))
        client = self.store.s3.client
        st, _, _ = client.request("PUT", key, body=blob, extra_headers={"If-None-Match": "*"})
        if st == 412:
            gst, _, existing = client.request("GET", key)
            if not (200 <= gst < 300) or existing != blob:
                raise AdapterError(f"sidecar {key} already exists with different content; refusing to overwrite")
        elif not (200 <= st < 300):
            raise AdapterError(f"sidecar PUT {key} failed HTTP {st}")
        return key

    def get_sidecar(self, key: str) -> bytes:
        gst, _, blob = self.store.s3.client.request("GET", key)
        if not (200 <= gst < 300):
            raise AdapterError(f"sidecar GET {key} failed HTTP {gst}")
        return self.pitr._decrypt_blob(self.store.key, blob, key.encode("utf-8"))

    def head_txg(self) -> Optional[int]:
        ring, _, _ = self.store.read_ring(verify=True)
        return int(ring["head_txg"]) if ring and ring.get("entries") else None


# ---------------------------------------------------------------------------
# ZFS command adapter
# ---------------------------------------------------------------------------

class Runner:
    def run(self, argv: List[str], stdin: Optional[bytes] = None) -> Tuple[int, str, str]:
        raise NotImplementedError


class SubprocessRunner(Runner):
    def __init__(self, prefix: Optional[List[str]] = None) -> None:
        self.prefix = prefix or []

    def run(self, argv: List[str], stdin: Optional[bytes] = None) -> Tuple[int, str, str]:
        p = subprocess.run(self.prefix + argv, input=stdin, capture_output=True, timeout=600)
        return p.returncode, p.stdout.decode(errors="replace"), p.stderr.decode(errors="replace")


ZFS_PROPS_READ = ["org.keelstate:epoch", "org.keelstate:tier", "org.keelstate:owner", "org.keelstate:migrated_from",
                  "org.keelstate:src_txg", "org.keelstate:src_timestamp", "org.keelstate:src_kind",
                  "org.keelstate:restored_from", "org.keelstate:holds"]


def _expand(c: str) -> str:
    return dt.datetime.strptime(c, "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ZfsCommandAdapter:
    name = "zfs"

    def __init__(self, runner: Runner, ds_path: str, mountpoint: str) -> None:
        self.r = runner
        self.ds = ds_path
        self.mnt = mountpoint

    def _run(self, argv: List[str], stdin: Optional[bytes] = None, check: bool = True) -> str:
        rc, out, err = self.r.run(argv, stdin)
        if check and rc != 0:
            raise AdapterError(f"{' '.join(argv)} failed rc={rc}: {err.strip()}")
        return out

    def exists(self) -> bool:
        rc, _, _ = self.r.run(["zfs", "list", "-H", "-o", "name", self.ds])
        return rc == 0

    def get(self, prop: str, target: Optional[str] = None) -> str:
        return self._run(["zfs", "get", "-Hp", "-o", "value", prop, target or self.ds]).strip()

    def set(self, *props: str, target: Optional[str] = None) -> None:
        self._run(["zfs", "set", *props, target or self.ds])

    def create(self, props: Optional[Dict[str, str]] = None, raw_key: Optional[bytes] = None) -> None:
        argv = ["zfs", "create", "-o", f"mountpoint={self.mnt}"]
        for k, v in (props or {}).items():
            argv += ["-o", f"{k}={v}"]
        stdin = None
        if raw_key is not None:
            argv += ["-o", "encryption=aes-256-gcm", "-o", "keyformat=raw", "-o", "keylocation=prompt"]
            stdin = raw_key
        argv.append(self.ds)
        self._run(argv, stdin)
        if self.get("mounted") != "yes":
            self._run(["zfs", "mount", self.ds], check=False)

    def history(self) -> List[Dict[str, Any]]:
        cols = ["name", "creation", "guid"] + ZFS_PROPS_READ
        out = self._run(["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", ",".join(cols), self.ds], check=False)
        res = []
        for line in out.splitlines():
            if not line.strip():
                continue
            parts = line.split("\t")
            parts += ["-"] * (len(cols) - len(parts))
            short = parts[0].split("@", 1)[1]
            props = {c: (None if v == "-" else v) for c, v in zip(cols[3:], parts[3:])}
            m = SNAP_NAME_RE.match(short)
            pr = PRE_RESTORE_RE.match(short)
            created = dt.datetime.fromtimestamp(int(parts[1]), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if m:
                kind = "pitr"
                tier = props["org.keelstate:tier"] or m.group("tier")
                epoch = int(props["org.keelstate:epoch"] or m.group("epoch"))
            elif pr:
                kind, tier, epoch = "pre_restore", "pre-restore", int(pr.group("epoch"))
            else:
                kind, tier = "manual", "manual"
                epoch = int(props["org.keelstate:epoch"] or 0)
            # Original time survives migration in org.keelstate:src_timestamp; creation is the receive time.
            # Native snapshots carry their time in the name (second precision); migrated ones keep
            # the original RFC3339 time in org.keelstate:src_timestamp. Manual snapshots: creation.
            if props["org.keelstate:src_timestamp"]:
                ts = props["org.keelstate:src_timestamp"]
            elif m:
                ts = _expand(m.group("ts"))
            elif pr:
                ts = _expand(pr.group("ts"))
            else:
                ts = created
            holds = self.holds(short)
            if m:
                order = int(m.group("gen"))
            elif props["org.keelstate:src_txg"]:
                order = int(props["org.keelstate:src_txg"])
            else:
                order = 0
            res.append({"id": short, "timestamp": ts, "created_at": created, "creation": int(parts[1]),
                        "order": order, "tier": tier, "epoch": epoch,
                        "kind": props["org.keelstate:src_kind"] or kind, "guid": parts[2],
                        "restored_from": props["org.keelstate:restored_from"], "holds": holds,
                        "migrated_from": props["org.keelstate:migrated_from"],
                        "src_txg": int(props["org.keelstate:src_txg"]) if props["org.keelstate:src_txg"] else None})
        # Ties within one second: creation time, then generation/txg from the name, then name.
        res.sort(key=lambda s: (s["timestamp"], s["creation"], s["order"], s["id"]))
        return res

    def holds(self, short: str) -> List[str]:
        rc, out, _ = self.r.run(["zfs", "holds", "-H", f"{self.ds}@{short}"])
        if rc != 0:
            return []
        return [ln.split("\t")[1].strip() for ln in out.splitlines() if len(ln.split("\t")) >= 2 and ln.split("\t")[1].strip()]

    def snapshot_dir(self, short: str) -> str:
        return os.path.join(self.mnt, ".zfs", "snapshot", short)

    def materialize(self, point_id: str, dest: str) -> None:
        src = self.snapshot_dir(point_id)
        if not os.path.isdir(src):
            raise AdapterError(f"snapshot directory {src} not accessible (snapdir=hidden?)")
        if os.path.exists(dest):
            shutil.rmtree(dest)
        os.makedirs(dest)
        sync_tree(src, dest)

    def snapshot(self, short: str, props: Dict[str, Any]) -> str:
        argv = ["zfs", "snapshot"]
        for k, v in props.items():
            if v is None:
                continue
            argv += ["-o", f"{k}={v}"]
        argv.append(f"{self.ds}@{short}")
        self._run(argv)
        return short

    def hold(self, short: str, tag: str) -> None:
        self._run(["zfs", "hold", tag, f"{self.ds}@{short}"])

    def destroy_all_snapshots(self) -> None:
        snaps = [h["id"] for h in self.history()]
        for s in snaps:
            for t in self.holds(s):
                self._run(["zfs", "release", t, f"{self.ds}@{s}"])
        if snaps:
            self._run(["zfs", "destroy", f"{self.ds}@" + ",".join(snaps)])

    def clear_live(self) -> None:
        for name in os.listdir(self.mnt):
            if name == ".zfs":
                continue
            p = os.path.join(self.mnt, name)
            if os.path.isdir(p) and not os.path.islink(p):
                shutil.rmtree(p)
            else:
                os.unlink(p)

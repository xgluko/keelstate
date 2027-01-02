"""Round 2 migration engine: real S3 PITR adapter + ZFS command adapter, streaming deltas,
owner-record binding, durable journal."""
from __future__ import annotations

import copy
import hashlib
import io
import tarfile
import datetime as dt
import json
import os
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple

import pitr_lib as pitr_excludes
from adapters import (AdapterError, walk_tree, sha256_file, is_sqlite, sqlite_logical_digest, CopyStats, S3PitrAdapter, ZfsCommandAdapter, pitr_merkle_of_dir,
                      sqlite_integrity, sync_tree, tree_digest, content_digest, SNAP_NAME_RE)

S3, ZFS = "s3_zerofs", "zfs"
BINDING_FIELD = "ks_backend"          # extension field in _grail_meta/<ds>/owner.json
MIGRATION_FIELD = "ks_migration"
MIGRATION_OWNER_PREFIX = "ks-migration:"  # sentinel owner; no real host_id may use ':'? see REPORT

PLANNED, FENCED, SEEDED, SYNCED, VERIFIED, CUTOVER, COMMITTED, ROLLED_BACK, REVERSE_REQUIRED = (
    "PLANNED", "FENCED", "SEEDED", "SYNCED", "VERIFIED", "CUTOVER", "COMMITTED", "ROLLED_BACK", "REVERSE_REQUIRED")


def _extract_sidecar_entries(tf: "tarfile.TarFile", dest: str) -> None:
    """Extract a sidecar written by _write_sidecar (regular files, dirs, symlinks).

    Member names must stay inside dest and no member may be written through a symlink.
    Symlink targets are recreated verbatim (absolute or outward links such as venv /
    node_modules links are ordinary content here), unlike tarfile's "data" filter which
    rejects them and made reverse migration fail on volumes containing such links.
    """
    dest_abs = os.path.abspath(dest)
    for m in tf.getmembers():
        name = m.name
        parts = [c for c in name.split("/") if c not in ("", ".")]
        if name.startswith("/") or ".." in parts or "\x00" in name or not parts:
            raise VerificationError(f"unsafe sidecar member name {name!r}")
        target = os.path.join(dest_abs, *parts)
        # Refuse to traverse a symlinked parent inside dest.
        cur = dest_abs
        for c in parts[:-1]:
            cur = os.path.join(cur, c)
            if os.path.islink(cur):
                raise VerificationError(f"sidecar member {name!r} traverses a symlink")
            if not os.path.isdir(cur):
                os.mkdir(cur, 0o700)
        if os.path.lexists(target):
            raise VerificationError(f"duplicate sidecar member {name!r}")
        if m.isdir():
            os.mkdir(target, 0o700)
        elif m.issym():
            os.symlink(m.linkname, target)
        elif m.islnk():
            raise VerificationError(f"unexpected hard link in sidecar: {name!r}")
        elif m.isfile():
            src_f = tf.extractfile(m)
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(fd, "wb") as out_f:
                if src_f is not None:
                    shutil.copyfileobj(src_f, out_f)
        else:
            raise VerificationError(f"unexpected sidecar member type for {name!r}")


class MigrationError(RuntimeError):
    pass


class VerificationError(MigrationError):
    pass


class CrashInjected(BaseException):
    pass


def compact_ts(rfc: str) -> str:
    d = dt.datetime.fromisoformat(rfc.replace("Z", "+00:00")).astimezone(dt.timezone.utc)
    return d.strftime("%Y%m%dT%H%M%SZ")


# ---------------------------------------------------------------------------
# Binding in the owner record
# ---------------------------------------------------------------------------

class OwnerBinding:
    """Backend binding stored as an extension field of the dataset owner record.

    Why owner.json: it is the one CAS object every writer path already reads
    (promote, flush, PITR epoch lease, watchdog poll), and promote_epoch preserves
    unknown extension fields (s3_epoch._RESERVED_OWNER_FIELDS).
    Missing field == "s3_zerofs" (all pre-migration datasets).
    """

    def __init__(self, epoch_store: Any, dataset: str) -> None:
        self.es = epoch_store
        self.ds = dataset

    def read(self) -> Dict[str, Any]:
        rec, etag = self.es.get_owner(self.ds)
        if rec is None:
            raise MigrationError("no owner record")
        return rec

    @staticmethod
    def backend_of(rec: Dict[str, Any]) -> str:
        return rec.get(BINDING_FIELD) or S3

    def _cas(self, mutate) -> Dict[str, Any]:
        import json as _j
        for _ in range(8):
            rec, etag = self.es.get_owner(self.ds)
            new = copy.deepcopy(rec)
            mutate(new)
            body = _j.dumps(new, indent=2).encode()
            st, _, _ = self.es.client.request("PUT", self.es.owner_key(self.ds), body=body,
                                              extra_headers={"If-Match": f'"{etag}"', "Content-Type": "application/json"})
            if 200 <= st < 300:
                return new
            if st != 412:
                raise MigrationError(f"owner CAS failed HTTP {st}")
        raise MigrationError("owner CAS retries exhausted")

    def fence(self, migration_id: str, direction: str) -> Dict[str, Any]:
        """Quiesce barrier: owner becomes a sentinel no host matches, migration metadata recorded.
        Epoch is unchanged so a rollback before cutover needs no epoch change."""
        def m(r):
            mig = r.get(MIGRATION_FIELD)
            if mig and mig.get("state") == "copying":
                if mig.get("id") == migration_id:
                    return
                raise MigrationError("another migration is in progress")
            r[MIGRATION_FIELD] = {"id": migration_id, "direction": direction, "state": "copying",
                                  "prev_owner": r["owner"], "prev_epoch": int(r["epoch"])}
            r["owner"] = MIGRATION_OWNER_PREFIX + migration_id
        return self._cas(m)

    def unfence(self, migration_id: str) -> Dict[str, Any]:
        def m(r):
            mig = r.get(MIGRATION_FIELD) or {}
            if mig.get("id") == migration_id and mig.get("state") == "copying":
                r["owner"] = mig["prev_owner"]
                r[MIGRATION_FIELD] = dict(mig, state="rolled_back")
        return self._cas(m)

    def cutover(self, migration_id: str, target_backend: str, target_owner: str) -> Dict[str, Any]:
        def m(r):
            mig = r.get(MIGRATION_FIELD) or {}
            if mig.get("id") == migration_id and mig.get("state") == "cutover":
                return
            if not (mig.get("id") == migration_id and mig.get("state") == "copying"):
                raise MigrationError("cutover without our fence")
            r["epoch"] = int(r["epoch"]) + 1
            r["owner"] = target_owner
            r[BINDING_FIELD] = target_backend
            r[MIGRATION_FIELD] = dict(mig, state="cutover", cutover_epoch=r["epoch"])
        return self._cas(m)

    def rollback_after_cutover(self, migration_id: str, source_backend: str) -> Dict[str, Any]:
        def m(r):
            mig = r.get(MIGRATION_FIELD) or {}
            if mig.get("state") == "rolled_back":
                return
            if not (mig.get("id") == migration_id and mig.get("state") == "cutover"):
                raise MigrationError("not in cutover")
            r["epoch"] = int(r["epoch"]) + 1
            r["owner"] = mig["prev_owner"]
            r[BINDING_FIELD] = source_backend
            r[MIGRATION_FIELD] = dict(mig, state="rolled_back")
        return self._cas(m)

    def commit(self, migration_id: str) -> Dict[str, Any]:
        def m(r):
            mig = r.get(MIGRATION_FIELD) or {}
            r[MIGRATION_FIELD] = dict(mig, state="committed")
        return self._cas(m)


def client_backend_check(rec: Dict[str, Any], client_backend: str, aware: bool) -> Optional[str]:
    """What a client does before writing. aware=False models an old client that ignores ks_backend.
    Returns None if allowed, else a refusal reason."""
    owner = str(rec.get("owner", ""))
    if owner.startswith(MIGRATION_OWNER_PREFIX):
        return "owner is migration sentinel"
    if aware and OwnerBinding.backend_of(rec) != client_backend:
        return f"bound to {OwnerBinding.backend_of(rec)}"
    return None


# ---------------------------------------------------------------------------
# Journal
# ---------------------------------------------------------------------------

class Journal:
    def __init__(self, path: str) -> None:
        self.path = path

    def load(self) -> Optional[Dict[str, Any]]:
        if not os.path.exists(self.path):
            return None
        with open(self.path) as f:
            return json.load(f)

    def save(self, st: Dict[str, Any]) -> None:
        d = os.path.dirname(os.path.abspath(self.path))
        fd, tmp = tempfile.mkstemp(dir=d, prefix=".jrnl-")
        with os.fdopen(fd, "w") as f:
            json.dump(st, f, indent=1, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)


# ---------------------------------------------------------------------------
# Migrator
# ---------------------------------------------------------------------------

class Migrator:
    """source/target: adapters. live_src: directory of the quiesced source live view.
    target_live: directory where the target live view is written (ZFS mountpoint or a staging dir
    that is later loaded into the ZeroFS volume)."""

    def __init__(self, dataset: str, source: Any, target: Any, binding: OwnerBinding, live_src: str,
                 target_live: str, workdir: str, journal_path: str, pitr_lib: Any, migration_id: str = "mig-1",
                 manual_policy: str = "preserve", crash_after: Optional[str] = None,
                 live_loader: Any = None) -> None:
        if source.name == target.name:
            raise MigrationError("backends must differ")
        if manual_policy not in ("preserve", "skip"):
            raise MigrationError("manual_policy must be preserve or skip")
        self.dataset, self.src, self.dst, self.bind = dataset, source, target, binding
        self.live_src, self.target_live, self.workdir = live_src, target_live, workdir
        self.journal = Journal(journal_path)
        self.pitr = pitr_lib
        self.mid = migration_id
        self.manual_policy = manual_policy
        self.crash_after = crash_after
        self.stats = CopyStats()
        # ZFS->S3: loads the live head into the dataset's ZeroFS volume (zerofs_loader.ZeroFsLiveLoader).
        self.live_loader = live_loader
        os.makedirs(workdir, exist_ok=True)

    # staging dirs: two alternating slots are not needed; one staging dir is updated by deltas
    @property
    def staging(self) -> str:
        return os.path.join(self.workdir, "staging")

    @property
    def extract(self) -> str:
        return os.path.join(self.workdir, "extract")

    def _crash(self, p: str) -> None:
        if self.crash_after == p:
            self.crash_after = None
            raise CrashInjected(p)

    def state(self) -> Dict[str, Any]:
        st = self.journal.load()
        if st is None:
            raise MigrationError("no journal")
        return st

    def _phase(self, st, ph):
        st["phase"] = ph
        st.setdefault("log", []).append(ph)
        self.journal.save(st)
        self._crash(ph)

    def _select(self, hist: List[Dict[str, Any]], st) -> List[Dict[str, Any]]:
        out = []
        for h in hist:
            if h["kind"] in ("manual", "pre_restore") and self.manual_policy == "skip" and h["kind"] == "manual":
                st["warnings"].append(f"manual snapshot {h['id']} skipped by policy")
                continue
            out.append(h)
        return out

    def plan(self):
        if self.journal.load() is not None:
            raise MigrationError("journal exists")
        if not os.path.isdir(self.live_src):
            raise MigrationError(f"live_src is missing or not a directory: {self.live_src}")
        rec = self.bind.read()
        if str(rec.get("owner", "")).startswith(MIGRATION_OWNER_PREFIX):
            raise MigrationError(f"dataset is already fenced by {rec.get('owner')}; abort or resume that migration")
        if OwnerBinding.backend_of(rec) != self.src.name:
            raise MigrationError("source is not the bound backend")
        st = {"migration_id": self.mid, "dataset": self.dataset, "direction": f"{self.src.name}->{self.dst.name}",
              "source_backend": self.src.name, "target_backend": self.dst.name, "source_owner": rec["owner"],
              "source_epoch": int(rec["epoch"]), "phase": PLANNED, "log": [PLANNED], "snapshot_map": [],
              "warnings": [], "manual_policy": self.manual_policy}
        self.journal.save(st)
        self._crash(PLANNED)
        return st

    def fence(self):
        st = self.state()
        if st["phase"] != PLANNED:
            return st
        self.bind.fence(self.mid, st["direction"])
        self._crash("fence_applied")
        # Caller must now stop the source writer (unmount / stop watchdog) and confirm it.
        # Live S3 writes are not checked against owner.json per write; only the watchdog poll
        # (fencing_poll_secs, default 0 = off) or an unmount stops them.
        hist = self._select(self.src.history(), st)
        st["history"] = hist
        st["fenced_live_digest"] = tree_digest(self.live_src)
        self._phase(st, FENCED)
        return st

    def _target_has_data(self) -> bool:
        if self.dst.history():
            return True
        if os.path.isdir(self.target_live):
            return any(n != ".zfs" for n in os.listdir(self.target_live))
        return False

    def _reset_target(self) -> None:
        if self.dst.name == ZFS:
            self.dst.destroy_all_snapshots()
            self.dst.clear_live()
        else:
            raise MigrationError("rebuilding a retained S3 PITR copy is not implemented in round 2")

    def _write_target_point(self, h: Dict[str, Any], k: int) -> str:
        if self.dst.name == ZFS:
            tier = re.sub(r"[^a-z0-9_-]", "-", h["tier"].lower()) or "hot"
            if h["kind"] == "pre_restore":
                short = f"ks-pre-restore-e{h['epoch']}-{compact_ts(h['timestamp'])}"
            elif h["kind"] == "manual":
                short = f"migrated-manual-{k:04d}-{compact_ts(h['timestamp'])}"
            else:
                short = f"ks-pitr-{tier}-e{h['epoch']}-g{k}-{compact_ts(h['timestamp'])}-mig{k:04d}"
            existing = {x["id"] for x in self.dst.history()}
            if short not in existing:
                props = {"org.keelstate:epoch": h["epoch"], "org.keelstate:tier": h["tier"],
                         "org.keelstate:migrated_from": h["id"], "org.keelstate:src_timestamp": h["timestamp"],
                         "org.keelstate:src_kind": h["kind"]}
                if h.get("txg") is not None:
                    props["org.keelstate:src_txg"] = h["txg"]
                self.dst.snapshot(short, props)
            for tag in h.get("holds", []):
                if tag not in self.dst.holds(short):
                    self.dst.hold(short, tag)
            return short
        done = self.state().get("snapshot_map", [])
        for m in done:
            if m["src"] == h["id"]:
                return m["dst"]
        # Crash between the ring commit and the journal save: adopt an identical trailing entry
        # instead of writing a duplicate.
        mapped = {m["dst"] for m in done}
        hist = self.dst.history()
        if hist and hist[-1]["id"] not in mapped and hist[-1]["timestamp"] == h["timestamp"]:
            last = hist[-1]["id"]
            self.dst.materialize(last, self.extract)
            if content_digest(self.extract, regular_only=True) == content_digest(self.staging, regular_only=True):
                return last
        max_ep = int(self.state().get("source_epoch", 0)) or None
        self._assert_fenced(self.state())
        return self.dst.write_point(self.staging, h, max_epoch=max_ep)

    def _assert_fenced(self, st: Dict[str, Any]) -> None:
        rec = self.bind.read()
        mig = rec.get(MIGRATION_FIELD) or {}
        if not (str(rec.get("owner", "")) == MIGRATION_OWNER_PREFIX + self.mid
                and mig.get("id") == self.mid
                and mig.get("state") == "copying"
                and mig.get("direction") == st.get("direction")):
            raise MigrationError("migration fence was lost or aborted; refusing to mutate target")

    def seed(self):
        st = self.state()
        if st["phase"] != FENCED:
            return st
        self._assert_fenced(st)
        if self.dst.name == ZFS and not self.dst.exists():
            raise MigrationError("target ZFS dataset must be created first")
        if not st.get("target_prepared"):
            # Validate local target_live staging directory independently of retained S3 history.
            if os.path.isdir(self.target_live) and any(n != ".zfs" for n in os.listdir(self.target_live)):
                if self.dst.name == S3:
                    raise MigrationError(f"target staging directory is not empty: {self.target_live}")
            retained = self.dst.history() if self.dst.name == S3 else []
            if retained:
                # Return to a prefix that kept its PITR ring: keep every entry, append after it.
                st["retained_history"] = [{"id": x["id"], "timestamp": x["timestamp"], "epoch": x["epoch"],
                                           "merkle_root": x.get("merkle_root")}
                                          for x in retained]
                st["warnings"].append(f"target S3 PITR ring keeps {len(retained)} earlier entries; "
                                      "migrated points are appended after them")
            elif self._target_has_data():
                if not st.get("target_retained_readonly"):
                    raise MigrationError("target holds data and is not marked as a retained read-only copy")
                self._reset_target()
                st["target_rebuilt"] = True
            if self.dst.name == S3 and self.live_loader is not None and hasattr(self.live_loader, "export_existing"):
                self._preserve_existing_volume_in_pitr(st)
            st["target_prepared"] = True
            self.journal.save(st)
        done = {m["src"] for m in st["snapshot_map"]}
        if os.path.isdir(self.staging) and not done:
            shutil.rmtree(self.staging)
        os.makedirs(self.staging, exist_ok=True)
        k = len(st["snapshot_map"])
        for h in st["history"]:
            if h["id"] in done:
                continue
            k += 1
            self.src.materialize(h["id"], self.extract)
            reuse = self._retained_match(st, h, self.extract)
            if self.src.name == S3 and h.get("merkle_root"):
                got = pitr_merkle_of_dir(self.extract, self.pitr.compute_merkle_root)
                if got != h["merkle_root"]:
                    raise VerificationError(f"source point {h['id']} does not match its merkle_root")
            sync_tree(self.extract, self.staging, self.stats)   # delta against previous point
            if self.dst.name == ZFS:
                # ZFS snapshots capture the live dataset, so stage the point into the dataset first.
                os.makedirs(self.target_live, exist_ok=True)
                sync_tree(self.staging, self.target_live, self.stats)
            entry_extra: Dict[str, Any] = {}
            if reuse is not None:
                tid = reuse["id"]
                entry_extra = {"reused_retained": True, "dst_epoch": int(reuse["epoch"]),
                               "dst_timestamp": reuse["timestamp"]}
            else:
                tid = self._write_target_point(h, k)
                if self.dst.name == S3 and getattr(self.dst, "last_written_epoch", None) is not None:
                    entry_extra = {"dst_epoch": int(self.dst.last_written_epoch)}
            st["snapshot_map"].append(dict({"src": h["id"], "dst": tid, "timestamp": h["timestamp"], "tier": h["tier"],
                                       "epoch": h["epoch"], "kind": h["kind"], "holds": h.get("holds", []),
                                       "restored_from": h.get("restored_from"),
                                       "digest": content_digest(self.staging, regular_only=True)}, **entry_extra))
            if reuse is not None:
                self.dst.materialize(tid, os.path.join(self.workdir, "retained-check"))
                if (content_digest(os.path.join(self.workdir, "retained-check"), regular_only=True)
                        != content_digest(self.staging, regular_only=True)):
                    raise VerificationError(f"{h['id']} claims to come from retained {tid} but its content differs")
            if self.dst.name == S3 and h["kind"] != "pitr":
                st["warnings"].append(f"{h['kind']} snapshot {h['id']} stored as S3 ring entry {tid} (tier=hot)")
            if self.dst.name == S3 and h.get("holds"):
                st["warnings"].append(f"{h['id']}: holds {h['holds']} recorded in map; S3 has no holds")
            self.journal.save(st)
            self._crash(f"seed_item_{k}")
        by_src = {m["src"]: m["dst"] for m in st["snapshot_map"]}
        guid = {h.get("guid"): h["id"] for h in st["history"]}
        for m in st["snapshot_map"]:
            rf = m.get("restored_from")
            if rf:
                src_ref = rf if rf in by_src else guid.get(rf)
                m["restored_from_dst"] = by_src.get(src_ref)
                if self.dst.name == ZFS and m["restored_from_dst"]:
                    self.dst.set(f"org.keelstate:restored_from={m['restored_from_dst']}", target=f"{self.dst.ds}@{m['dst']}")
        self._phase(st, SEEDED)
        return st

    @staticmethod
    def _pitr_excluded(rel: str, is_dir: bool = False) -> bool:
        parts = rel.split("/")
        dirs = parts if is_dir else parts[:-1]
        if any(d in pitr_excludes.DEFAULT_EXCLUDE_DIRS for d in dirs):
            return True
        if is_dir:
            return False
        name = parts[-1]
        return name in pitr_excludes.DEFAULT_EXCLUDE_NAMES or os.path.splitext(name)[1] in pitr_excludes.DEFAULT_EXCLUDE_EXTS

    @staticmethod
    def _file_cmp(path: str) -> str:
        # PITR stores SQLite databases logically; compare them the same way content_digest does.
        return sqlite_logical_digest(path) if is_sqlite(path) else sha256_file(path)

    def _omitted_by_pitr(self, export_dir: str, restored_dir: str) -> List[Tuple[str, str]]:
        """Entries of the old volume that the restored PITR point does not hold.
        Only entries PITR excludes by rule, symlinks and empty dirs are acceptable; anything else is data loss."""
        exp = {rel: (kind, stt) for rel, kind, stt in walk_tree(export_dir)}
        res = {rel: (kind, stt) for rel, kind, stt in walk_tree(restored_dir)} if os.path.isdir(restored_dir) else {}
        extra = [r for r in res if r not in exp]
        if extra:
            raise VerificationError(f"restored PITR backup holds entries absent from the old volume: {extra[:5]}")
        omitted: List[Tuple[str, str]] = []
        for rel, (kind, stt) in sorted(exp.items()):
            got = res.get(rel)
            if got is not None and got[0] == kind:
                if kind == "file" and \
                        self._file_cmp(os.path.join(export_dir, rel)) != self._file_cmp(os.path.join(restored_dir, rel)):
                    raise VerificationError(f"restored PITR backup differs from the old volume at {rel}")
                if kind == "symlink" and os.readlink(os.path.join(export_dir, rel)) != os.readlink(os.path.join(restored_dir, rel)):
                    raise VerificationError(f"restored PITR backup differs from the old volume at symlink {rel}")
                continue
            if kind == "file" and self._pitr_excluded(rel):
                omitted.append((rel, kind))
            elif kind == "symlink":
                omitted.append((rel, kind))
            elif kind == "dir" and self._pitr_excluded(rel, is_dir=True):
                omitted.append((rel, kind))
            elif kind == "dir" and not any(os.scandir(os.path.join(export_dir, rel))):
                omitted.append((rel, kind))
            else:
                raise VerificationError(f"PITR backup omitted {kind} {rel} from the old volume without an exclusion rule; "
                                        "refusing overwrite")
        return omitted

    def _write_sidecar(self, st, export_dir: str, omitted: List[Tuple[str, str]], restored_dir: str) -> None:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tf:
            for rel, kind in omitted:
                tf.add(os.path.join(export_dir, rel), arcname=rel, recursive=False)
        data = buf.getvalue()
        digest = hashlib.sha256(data).hexdigest()
        key = self.dst.put_sidecar(f"{self.mid}-{digest[:16]}.tar", data)
        # Read back, decrypt, extract and compare every omitted entry before permitting overwrite.
        back = self.dst.get_sidecar(key)
        if hashlib.sha256(back).hexdigest() != digest:
            raise VerificationError("sidecar read-back differs from what was written")
        chk = os.path.join(self.workdir, "sidecar-verify")
        if os.path.exists(chk):
            shutil.rmtree(chk)
        os.makedirs(chk)
        try:
            with tarfile.open(fileobj=io.BytesIO(back), mode="r") as tf:
                _extract_sidecar_entries(tf, chk)
            for rel, kind in omitted:
                a, b = os.path.join(export_dir, rel), os.path.join(chk, rel)
                if kind == "file" and (not os.path.isfile(b) or sha256_file(a) != sha256_file(b)):
                    raise VerificationError(f"sidecar did not preserve {rel}")
                if kind == "symlink" and (not os.path.islink(b) or os.readlink(a) != os.readlink(b)):
                    raise VerificationError(f"sidecar did not preserve symlink {rel}")
                if kind == "dir" and not os.path.isdir(b):
                    raise VerificationError(f"sidecar did not preserve directory {rel}")
        finally:
            shutil.rmtree(chk, ignore_errors=True)
        st["pre_overwrite_sidecar"] = {"key": key, "sha256": digest, "entries": [r for r, _ in omitted]}
        st["warnings"].append(f"{len(omitted)} old-volume entries that PITR does not store (e.g. *.tmp, symlinks) "
                              f"preserved encrypted in sidecar {key}")

    def _preserve_existing_volume_in_pitr(self, st) -> None:
        """Before overwriting an existing S3 ZeroFS volume, ensure its content exists in PITR (plus an
        encrypted sidecar for entries PITR excludes) and is recoverable."""
        if st.get("existing_volume_checked"):
            return
        self._assert_fenced(st)
        preserve_dir = os.path.join(self.workdir, "pre-overwrite-volume")
        verify_dir = os.path.join(self.workdir, "pre-overwrite-verify")
        try:
            has_files = bool(self.live_loader.export_existing(preserve_dir))
            if has_files:
                merkle = pitr_merkle_of_dir(preserve_dir, self.pitr.compute_merkle_root)
                cur_hist = self.dst.history()
                tid = next((x["id"] for x in cur_hist if x.get("merkle_root") == merkle), None)
                if tid is None:
                    ring_ep = max([int(x.get("epoch", 0) or 0) for x in cur_hist] or [1])
                    # Keep the ring chronological: timestamp <= earliest new ZFS point to be appended.
                    new_ts = [h["timestamp"] for h in st.get("history") or [] if not h.get("migrated_from")]
                    if new_ts:
                        earliest = dt.datetime.fromisoformat(min(new_ts).replace("Z", "+00:00"))
                        pres_ts = (earliest - dt.timedelta(seconds=1)).astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    else:
                        pres_ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    max_ep = int(st.get("source_epoch", 0)) or None
                    tid = self.dst.write_point(preserve_dir, {
                        "id": "pre-overwrite-volume", "epoch": ring_ep, "tier": "hot",
                        "kind": "pitr", "timestamp": pres_ts,
                    }, max_epoch=max_ep)
                    ep_written = getattr(self.dst, "last_written_epoch", ring_ep)
                    st.setdefault("retained_history", []).append({
                        "id": tid, "timestamp": pres_ts, "epoch": int(ep_written), "merkle_root": merkle,
                    })
                    st["pre_overwrite_pitr_point"] = tid
                    st["warnings"].append(f"existing ZeroFS volume had un-snapshotted data; preserved in PITR as {tid} before overwrite")
                # Independently restore and compare the whole old volume before permitting overwrite.
                self.dst.materialize(tid, verify_dir)
                omitted = self._omitted_by_pitr(preserve_dir, verify_dir)
                if omitted:
                    self._write_sidecar(st, preserve_dir, omitted, verify_dir)
                st["pre_overwrite_backup_point"] = tid
        finally:
            for d in (preserve_dir, verify_dir):
                if os.path.exists(d):
                    shutil.rmtree(d, ignore_errors=True)
        st["existing_volume_checked"] = True

    def _retained_match(self, st, h, extract_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Retained S3 ring entry matching this ZFS point (by migrated_from or retry timestamp+content)."""
        if self.dst.name != S3:
            return None
        retained = st.get("retained_history") or []
        mf = h.get("migrated_from")
        if mf:
            for x in retained:
                if x["id"] == mf:
                    return x
        if extract_dir and retained:
            want = content_digest(extract_dir, regular_only=True)
            chk = os.path.join(self.workdir, "retained-retry-check")
            for x in retained:
                if x.get("timestamp") == h.get("timestamp"):
                    self.dst.materialize(x["id"], chk)
                    if content_digest(chk, regular_only=True) == want:
                        return x
        return None

    def sync_live(self):
        st = self.state()
        if st["phase"] != SEEDED:
            return st
        self._assert_fenced(st)
        if tree_digest(self.live_src) != st["fenced_live_digest"]:
            raise MigrationError("source live view changed after fence")
        os.makedirs(self.target_live, exist_ok=True)
        sync_tree(self.live_src, self.target_live, self.stats)
        if self.live_loader is not None:
            st["zerofs_live"] = self.live_loader.load(self.live_src, self.stats)
            self.journal.save(st)
            self._crash("zerofs_loaded")
            sig_dir = os.environ.get("KS_MIGRATE_TEST_SIGNAL_DIR")
            if sig_dir:
                os.makedirs(sig_dir, exist_ok=True)
                marker = os.path.join(sig_dir, "after_load")
                with open(marker + ".tmp", "w") as f:
                    json.dump({"pid": os.getpid()}, f)
                os.replace(marker + ".tmp", marker)
                if os.environ.get("KS_MIGRATE_TEST_PAUSE") == "after_load":
                    rel = os.path.join(sig_dir, "release_after_load")
                    import time as _t
                    end = _t.time() + 45.0
                    while _t.time() < end and not os.path.exists(rel):
                        _t.sleep(0.1)
        self._phase(st, SYNCED)
        return st

    def check(self, st) -> Dict[str, Any]:
        errors: List[str] = []
        sqlite_n = 0
        dst_hist = {x["id"]: x for x in self.dst.history()}
        retained_ids = [x["id"] for x in st.get("retained_history") or []]
        expected_ids = set(retained_ids) | {m["dst"] for m in st["snapshot_map"]}
        if len(dst_hist) != len(expected_ids):
            errors.append(f"target history count {len(dst_hist)} != expected {len(expected_ids)} "
                          f"(map {len(st['snapshot_map'])}, retained {len(retained_ids)})")
        for rid in retained_ids:
            if rid not in dst_hist:
                errors.append(f"retained target point {rid} is missing")
        for m in st["snapshot_map"]:
            d = dst_hist.get(m["dst"])
            if d is None:
                errors.append(f"missing target point {m['dst']}")
                continue
            self.src.materialize(m["src"], self.extract)
            sd = content_digest(self.extract, regular_only=True)
            self.dst.materialize(m["dst"], self.extract)
            dd = content_digest(self.extract, regular_only=True)
            if sd != dd or sd != m["digest"]:
                errors.append(f"content mismatch {m['src']} -> {m['dst']}")
            if d["timestamp"] != m.get("dst_timestamp", m["timestamp"]):
                errors.append(f"timestamp mismatch {m['src']} -> {m['dst']}: {d['timestamp']} vs {m['timestamp']}")
            if int(d["epoch"]) != int(m.get("dst_epoch", m["epoch"])) and m["kind"] != "manual":
                errors.append(f"epoch mismatch {m['src']} -> {m['dst']}")
            if self.dst.name == ZFS:
                for tag in m["holds"]:
                    if tag not in d["holds"]:
                        errors.append(f"hold {tag} missing on {m['dst']}")
            for p, ok, msg in sqlite_integrity(self.extract):
                sqlite_n += 1
                if not ok:
                    errors.append(f"sqlite integrity {m['dst']}:{p}: {msg}")
        if tree_digest(self.live_src) != st["fenced_live_digest"]:
            errors.append("source live view changed since fence")
        if tree_digest(self.target_live) != tree_digest(self.live_src):
            errors.append("live head differs")
        for p, ok, msg in sqlite_integrity(self.target_live):
            sqlite_n += 1
            if not ok:
                errors.append(f"sqlite integrity live:{p}: {msg}")
        if self.live_loader is not None:
            try:
                if self.live_loader.verify() != tree_digest(self.live_src):
                    errors.append("ZeroFS volume differs from the live view")
            except Exception as e:
                errors.append(f"ZeroFS volume verification failed: {str(e)[:200]}")
        rec = self.bind.read()
        mig = rec.get(MIGRATION_FIELD) or {}
        if not (mig.get("id") == self.mid and mig.get("state") == "copying"):
            errors.append("owner record is not fenced by this migration")
        return {"ok": not errors, "errors": errors, "points": len(st["snapshot_map"]), "sqlite_checked": sqlite_n}

    def verify(self):
        st = self.state()
        if st["phase"] not in (SYNCED, VERIFIED):
            raise MigrationError(f"cannot verify in {st['phase']}")
        rep = self.check(st)
        st["verification"] = rep
        if not rep["ok"]:
            self.journal.save(st)
            raise VerificationError("; ".join(rep["errors"]))
        if st["phase"] == SYNCED:
            self._phase(st, VERIFIED)
        return st

    def cutover(self, target_owner: Optional[str] = None):
        st = self.state()
        if st["phase"] == CUTOVER:
            return st
        if st["phase"] != VERIFIED:
            raise MigrationError("cutover requires VERIFIED")
        rec = self.bind.read()
        mig = rec.get(MIGRATION_FIELD) or {}
        already = mig.get("id") == self.mid and mig.get("state") == "cutover"
        if not already:
            # The source must still be fenced by this migration, and its live view unchanged since the fence.
            if not (mig.get("id") == self.mid and mig.get("state") == "copying"
                    and str(rec.get("owner", "")).startswith(MIGRATION_OWNER_PREFIX)):
                raise MigrationError("source is not fenced by this migration; refusing cutover")
            if st.get("fenced_live_digest") is not None and tree_digest(self.live_src) != st["fenced_live_digest"]:
                raise MigrationError("source live view changed after the fence; refusing cutover")
            rep = self.check(st)
            if not rep["ok"]:
                raise VerificationError("pre-cutover re-verify failed: " + "; ".join(rep["errors"]))
        rec = self.bind.cutover(self.mid, self.dst.name, target_owner or st["source_owner"])
        self._crash("cutover_applied")
        if self.dst.name == ZFS:
            self.dst.set("readonly=off")
        st["cutover_epoch"] = int(rec["epoch"])
        st["target_live_at_cutover"] = tree_digest(self.target_live)
        if self.live_loader is not None:
            st["target_volume_at_cutover"] = self.live_loader.verify()
        st["target_hist_at_cutover"] = len(self.dst.history())
        self._phase(st, CUTOVER)
        return st

    def commit(self):
        st = self.state()
        if st["phase"] != CUTOVER:
            raise MigrationError("commit requires CUTOVER")
        self.bind.commit(self.mid)
        self._phase(st, COMMITTED)
        return st

    def rollback(self):
        st = self.state()
        ph = st["phase"]
        if ph == COMMITTED:
            raise MigrationError("committed; use reverse migration")
        if ph == ROLLED_BACK:
            return st
        if ph in (CUTOVER, REVERSE_REQUIRED):
            vol_changed = False
            if self.live_loader is not None:
                try:
                    vol_changed = self.live_loader.verify() != st.get("target_volume_at_cutover")
                except Exception:
                    vol_changed = True
            diverged = (vol_changed or tree_digest(self.target_live) != st["target_live_at_cutover"]
                        or len(self.dst.history()) != st["target_hist_at_cutover"])
            if diverged:
                self._phase(st, REVERSE_REQUIRED)
                raise MigrationError("target changed after cutover; reverse migration required")
            self.bind.rollback_after_cutover(self.mid, self.src.name)
            if self.dst.name == ZFS:
                self.dst.set("readonly=on")
        else:
            rec = self.bind.read()
            mig = rec.get(MIGRATION_FIELD) or {}
            if mig.get("id") == self.mid and mig.get("state") == "copying":
                if st.get("target_prepared") and self.dst.name == ZFS:
                    self._reset_target()
                self.bind.unfence(self.mid)
        self._phase(st, ROLLED_BACK)
        return st

    def run(self, target_owner: Optional[str] = None):
        if self.journal.load() is None:
            self.plan()
        st = self.state()
        steps = {PLANNED: self.fence, FENCED: self.seed, SEEDED: self.sync_live, SYNCED: self.verify}
        while st["phase"] in steps:
            st = steps[st["phase"]]()
        if st["phase"] == VERIFIED:
            st = self.cutover(target_owner)
        st["copy_stats"] = self.stats.as_dict()
        return st


def resolve_selector(st: Dict[str, Any], selector: str) -> Optional[str]:
    sel = selector.strip()
    m = re.fullmatch(r"(?:txg:)?(\d+)", sel)
    for e in st["snapshot_map"]:
        if sel.lstrip("@") == e["src"]:
            return e["dst"]
        if m and e["src"] == f"txg:{int(m.group(1))}":
            return e["dst"]
    if sel in ("latest", "head") and st["snapshot_map"]:
        return st["snapshot_map"][-1]["dst"]
    return None

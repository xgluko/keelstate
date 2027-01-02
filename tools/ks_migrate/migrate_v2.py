"""Round 2 migration engine: real S3 PITR adapter + ZFS command adapter, streaming deltas,
owner-record binding, durable journal."""
from __future__ import annotations

import copy
import datetime as dt
import json
import os
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional

from adapters import (AdapterError, CopyStats, S3PitrAdapter, ZfsCommandAdapter, pitr_merkle_of_dir,
                      sqlite_integrity, sync_tree, tree_digest, content_digest, SNAP_NAME_RE)

S3, ZFS = "s3_zerofs", "zfs"
BINDING_FIELD = "ks_backend"          # extension field in _grail_meta/<ds>/owner.json
MIGRATION_FIELD = "ks_migration"
MIGRATION_OWNER_PREFIX = "ks-migration:"  # sentinel owner; no real host_id may use ':'? see REPORT

PLANNED, FENCED, SEEDED, SYNCED, VERIFIED, CUTOVER, COMMITTED, ROLLED_BACK, REVERSE_REQUIRED = (
    "PLANNED", "FENCED", "SEEDED", "SYNCED", "VERIFIED", "CUTOVER", "COMMITTED", "ROLLED_BACK", "REVERSE_REQUIRED")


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
                 manual_policy: str = "preserve", crash_after: Optional[str] = None) -> None:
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
        rec = self.bind.read()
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
        return self.dst.write_point(self.staging, h)

    def seed(self):
        st = self.state()
        if st["phase"] != FENCED:
            return st
        if self.dst.name == ZFS and not self.dst.exists():
            raise MigrationError("target ZFS dataset must be created first")
        if not st.get("target_prepared"):
            if self._target_has_data():
                if not st.get("target_retained_readonly"):
                    raise MigrationError("target holds data and is not marked as a retained read-only copy")
                self._reset_target()
                st["target_rebuilt"] = True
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
            if self.src.name == S3 and h.get("merkle_root"):
                got = pitr_merkle_of_dir(self.extract, self.pitr.compute_merkle_root)
                if got != h["merkle_root"]:
                    raise VerificationError(f"source point {h['id']} does not match its merkle_root")
            sync_tree(self.extract, self.staging, self.stats)   # delta against previous point
            if self.dst.name == ZFS:
                # ZFS snapshots capture the live dataset, so stage the point into the dataset first.
                os.makedirs(self.target_live, exist_ok=True)
                sync_tree(self.staging, self.target_live, self.stats)
            tid = self._write_target_point(h, k)
            st["snapshot_map"].append({"src": h["id"], "dst": tid, "timestamp": h["timestamp"], "tier": h["tier"],
                                       "epoch": h["epoch"], "kind": h["kind"], "holds": h.get("holds", []),
                                       "restored_from": h.get("restored_from"),
                                       "digest": content_digest(self.staging, regular_only=True)})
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

    def sync_live(self):
        st = self.state()
        if st["phase"] != SEEDED:
            return st
        if tree_digest(self.live_src) != st["fenced_live_digest"]:
            raise MigrationError("source live view changed after fence")
        os.makedirs(self.target_live, exist_ok=True)
        sync_tree(self.live_src, self.target_live, self.stats)
        self._phase(st, SYNCED)
        return st

    def check(self, st) -> Dict[str, Any]:
        errors: List[str] = []
        sqlite_n = 0
        dst_hist = {x["id"]: x for x in self.dst.history()}
        if len(dst_hist) != len(st["snapshot_map"]):
            errors.append(f"target history count {len(dst_hist)} != map {len(st['snapshot_map'])}")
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
            if d["timestamp"] != m["timestamp"]:
                errors.append(f"timestamp mismatch {m['src']} -> {m['dst']}: {d['timestamp']} vs {m['timestamp']}")
            if int(d["epoch"]) != int(m["epoch"]) and m["kind"] != "manual":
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
            diverged = (tree_digest(self.target_live) != st["target_live_at_cutover"]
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

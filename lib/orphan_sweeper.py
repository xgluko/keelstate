"""Opt-in orphan segment sweeper for Keelstate with stock ZeroFS 2.3.7.

Never called by mount, promote, or history prune. Disabled invocations perform
no storage requests. Enabled invocations are dry-runs unless --apply is given.
"""
from __future__ import annotations

import argparse
import secrets
import hashlib
import json
import math
import re
import struct
import time
import xml.etree.ElementTree as ET
from urllib.parse import urlsplit

import bot_ws_lib as lib
import orphan_format as fmt
import pitr_lib
import r2_usage
import s3_epoch

MIN_GRACE = 600.0
VERIFIED_SUFFIX = ".verified"
RESTORE_MAX_BYTES = 256 << 20
RETAINED_SUFFIX = ".retained"
DEFAULT_GRACE = 3600.0
# Local clock may lead storage time by at most this much before --apply refuses.
MAX_CLOCK_SKEW = 120.0
SEGMENT_RE = re.compile(r"([0-9a-f]{2})/([0-9a-f]{16})/([0-9a-f]{16})")
MANIFEST_RE = re.compile(r"([0-9]{20})\.manifest")
SIDECAR_RE = re.compile(r"[A-Za-z0-9_.-]+[.]tar")
WAL_RE = re.compile(r"([0-9]{20})\.sst")

RING_FIELDS = {
    "schema_version", "dataset", "head_txg", "head_epoch", "owner_epoch",
    "writer_epoch", "generation", "active_generation", "updated_at", "max_entries",
    "entries", "handover_pending", "handover_id", "handover_started_at",
    "fence_nonce", "sha256",
}
ENTRY_FIELDS = {
    "schema_version", "dataset", "txg", "epoch", "timestamp", "parent_txg",
    "merkle_root", "backend", "cas_root", "checkpoint_ref", "sqlite_checks",
    "file_count", "total_bytes", "tier", "host_id", "sha256",
}
CAS_FIELDS = {
    "generation_id", "base_txg", "pack_key", "manifest_offset", "manifest_length",
    "compression", "encryption", "delta_bytes", "new_chunks", "reused_chunks",
    "pack_count", "restored_from_txg",
}
SNAPSHOT_FIELDS = {
    "schema_version", "dataset", "txg", "generation_id", "merkle_root",
    "referenced_packs", "files",
}


class SweepError(Exception):
    def __init__(self, message, reason="sweep_aborted", code=6):
        super().__init__(message)
        self.reason = reason
        self.code = code


def require(condition, message, reason="sweep_aborted", code=6):
    if not condition:
        raise SweepError(message, reason, code)


def _json(data):
    def pairs(items):
        d = {}
        for k, v in items:
            require(k not in d, "duplicate key in metadata JSON")
            d[k] = v
        return d
    obj = json.loads(data.decode("utf-8"), object_pairs_hook=pairs)
    require(isinstance(obj, dict), "metadata JSON is not an object")
    return obj


class Store:
    def __init__(self, client, budget=None, max_class_a=None):
        self.client = client
        self.budget = budget
        self.default_max_class_a = self.max_class_a = max_class_a
        self.class_a_requests = 0

    def _request(self, method, key="", *, query=None, extra_headers=None, **kwargs):
        request_class, _ = r2_usage.classify_http_op(method, key=key, query=query)
        if self.budget is not None:
            try:
                self.budget.check()
            except SweepError:
                raise
            except Exception as exc:
                raise SweepError("cannot check R2 usage ledger", "r2_usage_unavailable", 7) from exc
        limits = None
        if request_class == "class_a":
            if isinstance(self.budget, ClassABudget):
                limits = self.budget.limits
            if self.max_class_a is not None and self.class_a_requests >= self.max_class_a:
                raise SweepError("per-invocation Class A request cap reached",
                                 "class_a_budget_exhausted", 7)
            self.class_a_requests += 1
        try:
            return self.client.request(method, key, query=query, extra_headers=extra_headers,
                                       max_attempts_override=1, require_usage=self.budget is not None,
                                       class_a_limits=limits, follow_redirects=False, **kwargs)
        except r2_usage.ClassALimitReached as exc:
            self.class_a_requests -= 1
            raise SweepError("monthly R2 Class A hard limit reached",
                             "r2_class_a_hard_limit", 7) from exc
        except s3_epoch.S3UsageError as exc:
            if request_class == "class_a":
                self.class_a_requests -= 1
            raise SweepError("cannot record R2 usage", "r2_usage_unavailable", 7) from exc

    def get(self, key, optional=False, byte_range=None):
        headers = None
        if byte_range is not None:
            start, end = byte_range
            headers = {"Range": f"bytes={start}-{end}"}
        st, etag, data = self._request("GET", key, extra_headers=headers)
        if st == 404 and optional:
            return None, None
        if byte_range is not None:
            start, end = byte_range
            if st == 200:
                data = data[start:end + 1]
            else:
                require(st == 206, f"range GET failed for {key} (HTTP {st})")
            require(len(data) == end - start + 1, f"short range GET for {key}")
        else:
            require(st == 200, f"GET failed for {key} (HTTP {st})")
        return data, etag

    def list(self, prefix):
        result = {}
        token = None
        seen = set()
        while True:
            q = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
            if token:
                q["continuation-token"] = token
            st, _, body = self._request("GET", "", query=q)
            require(st == 200, f"LIST failed for {prefix} (HTTP {st})")
            root = ET.fromstring(body)
            ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
            for item in root.findall(f"{ns}Contents"):
                key = item.findtext(f"{ns}Key")
                size = item.findtext(f"{ns}Size")
                modified = item.findtext(f"{ns}LastModified")
                etag = item.findtext(f"{ns}ETag")
                require(key is not None and key.startswith(prefix) and key not in result,
                        "invalid or duplicate key in object listing")
                require(size is not None and modified and etag, f"incomplete metadata for listed object {key}")
                size = int(size)
                dt = pitr_lib.parse_rfc3339(modified)
                require(size >= 0 and dt.tzinfo is not None, f"invalid metadata for listed object {key}")
                result[key] = {"size": size, "mtime": dt.timestamp(), "etag": etag}
            trunc = root.findtext(f"{ns}IsTruncated")
            require(trunc in ("true", "false"), "object listing has no valid truncation flag")
            if trunc == "false":
                return result
            token = root.findtext(f"{ns}NextContinuationToken")
            require(token and token not in seen, "invalid object listing continuation token")
            seen.add(token)

    def delete(self, key):
        st, _, _ = self._request("DELETE", key)
        require(st in (200, 202, 204), f"DELETE failed or outcome unknown for {key} (HTTP {st})",
                "delete_failed", 5)

    def put_if_absent(self, key, data):
        """PUT with If-None-Match: * (the conditional PUT Keelstate already relies on)."""
        st, _, _ = self._request("PUT", key, body=data, extra_headers={"If-None-Match": "*"})
        if st == 412:
            return False
        require(st in (200, 201, 204), f"conditional PUT failed for {key} (HTTP {st})")
        return True

    def put_empty(self, key):
        """Create an empty marker object unless it exists."""
        st, _, _ = self._request("PUT", key, extra_headers={"If-None-Match": "*"})
        if st == 412:
            return False
        require(st in (200, 201, 204), f"marker PUT failed for {key} (HTTP {st})")
        return True

    def copy(self, src, dst, src_etag, *, dst_absent=False):
        """Server-side copy; the source must still have src_etag."""
        from urllib.parse import quote
        bucket = getattr(self.client, "bucket", None)
        require(isinstance(bucket, str) and bucket, "storage client has no bucket name")
        headers = {"x-amz-copy-source": "/" + quote(bucket + "/" + src, safe="/-_.~"),
                   "x-amz-copy-source-if-match": src_etag,
                   "Content-Type": "application/octet-stream"}
        if dst_absent:
            headers["If-None-Match"] = "*"
        st, _, body = self._request("PUT", dst, extra_headers=headers)
        if dst_absent and st == 412:
            return False
        require(st == 200 and b"<Error" not in body,
                f"copy failed or outcome unknown for {src} (HTTP {st})")
        return True

    def same_content(self, a, b, size):
        """Compare two objects by ranged reads, without holding whole segments."""
        step = 8 << 20
        for start in range(0, max(size, 1), step):
            end = min(start + step, size) - 1
            if end < start:
                break
            da, _ = self.get(a, byte_range=(start, end))
            db, _ = self.get(b, byte_range=(start, end))
            if da != db:
                return False
        return True


class ClassABudget:
    def __init__(self, usage, registry_dir, dataset, config):
        self.usage = usage
        self.registry_dir = registry_dir
        self.dataset = dataset
        self.config = config

    @property
    def limits(self):
        volume_limit = self.config.get("per_volume_class_a_hard_limit")
        return int(self.config["class_a_hard_limit"]), int(volume_limit or 0)

    def check(self):
        host_limit, volume_limit = self.limits
        usage = self.usage.get_month_usage(
            self.registry_dir,
            dataset=self.dataset,
            warn_threshold=int(self.config["class_a_warn"]),
            hard_limit=host_limit,
            per_volume_hard_limit=volume_limit,
        )
        if usage["budget_state"] == "hard_limit":
            raise SweepError("monthly R2 Class A hard limit reached",
                             "r2_class_a_hard_limit", 7)


def parse_segment(suffix):
    m = SEGMENT_RE.fullmatch(suffix)
    if not m:
        return None
    shard, epoch, counter = m.groups()
    sid = (int(epoch, 16), int(counter, 16))
    if int(shard, 16) != sid[1] & 255:
        return None
    return sid


def _digest(data):
    return None if data is None else hashlib.sha256(data).hexdigest()


class Sweeper:
    def __init__(self, store, prefix, dataset, password, master_key=None, clock=time.time):
        pitr_lib.validate_dataset_id(dataset)
        require(dataset not in ("pitr", "_grail_meta"), "reserved dataset namespace", "invalid_dataset_id", 2)
        parts = prefix.strip("/").split("/") if prefix.strip("/") else []
        require(all(p not in ("", ".", "..") and "\\" not in p and not any(ord(c) < 32 for c in p)
                    for p in parts), "invalid storage prefix", "invalid_config", 2)
        self.store = store
        self.prefix = "/".join(parts) + "/" if parts else ""
        self.dataset = dataset
        self.root = self.prefix + dataset + "/"
        self.owner_key = self.prefix + "_grail_meta/" + dataset + "/owner.json"
        # Copies of deleted orphans, kept outside the dataset and PITR roots so
        # ZeroFS, PITR and the layout checks never see them.
        self.quarantine_root = self.prefix + "_grail_meta/" + dataset + "/orphan-quarantine/"
        self.pitr_root = self.prefix + "pitr/" + dataset + "/"
        self.password = password
        self.master_key = master_key
        self.clock = clock

    def snapshot(self, expected=None):
        objects = self.store.list(self.root)
        pitr = self.store.list(self.pitr_root)
        baseline, baseline_etag = self.store.get(self.pitr_root + "handover-baseline.json", optional=True)
        owner, owner_etag = self.store.get(self.owner_key, optional=True)
        ring, ring_etag = self.store.get(self.pitr_root + "ring.json", optional=True)
        owner_epoch, ring_epoch = self._epochs(owner, ring, expected)

        metadata = {}
        for key, meta in objects.items():
            rel = key[len(self.root):]
            top = rel.split("/", 1)[0]
            if top == "segments" and "/" in rel:
                continue
            if top in ("compacted", "compactions") and "/" in rel:
                metadata[key] = (meta["size"], meta["etag"], meta["mtime"])
                continue
            if rel.startswith("manifest/") and "/" in rel:
                require(MANIFEST_RE.fullmatch(rel[len("manifest/"):]), "unsupported manifest object")
            elif rel.startswith("wal/") and "/" in rel:
                require(WAL_RE.fullmatch(rel[len("wal/"):]), "unsupported WAL object")
            elif rel in ("zerofs.key", ".zerofs_bucket_id"):
                pass
            elif rel.startswith(".zerofs_compatibility_test_") and "/" not in rel:
                continue
            else:
                raise SweepError(f"unsupported storage layout or ZeroFS HA replication: {rel}",
                                 "unsupported_storage_layout")
            metadata[key] = (meta["size"], meta["etag"], meta["mtime"])

        signature = (
            tuple(sorted(metadata.items())),
            tuple(sorted((k, v["size"], v["etag"], v["mtime"]) for k, v in pitr.items())),
            _digest(owner), owner_etag, _digest(ring), ring_etag, _digest(baseline), baseline_etag,
        )
        return {
            "objects": objects, "pitr": pitr, "owner": owner, "ring": ring,
            "baseline": baseline, "signature": signature,
            "owner_etag": owner_etag, "ring_etag": ring_etag,
            "owner_epoch": owner_epoch, "ring_epoch": ring_epoch,
        }

    def _epochs(self, owner_data, ring_data, expected):
        try:
            owner = _json(owner_data) if owner_data is not None else None
            parsed_owner = lib.parse_valid_owner_record(owner)
            require(parsed_owner is not None, "owner.json is missing or invalid", "owner_invalid", 8)
            owner_epoch = parsed_owner[1]
            ring_epoch = None
            if ring_data is not None:
                ring = _json(ring_data)
                epochs = [ring[k] for k in ("owner_epoch", "writer_epoch", "head_epoch") if k in ring]
                require(epochs and all(type(e) is int and e >= 0 for e in epochs),
                        "missing or invalid PITR ring epoch", "pitr_corrupt")
                ring_epoch = max(epochs)
        except (ValueError, TypeError, OverflowError, SweepError) as exc:
            if expected is None:
                raise
            raise SweepError("owner or PITR ring became invalid", "epoch_moved", 4) from exc
        if expected is not None:
            require((owner_epoch, ring_epoch) == (expected["owner_epoch"], expected["ring_epoch"]),
                    "owner or PITR ring epoch changed during the sweep", "epoch_moved", 4)
        require(ring_epoch is None or ring_epoch <= owner_epoch,
                "PITR ring owner epoch is ahead of owner.json", "epoch_mismatch", 8)
        return owner_epoch, ring_epoch

    def _table(self, key, sst_key, metadata, wal=False):
        require(key in metadata, f"referenced metadata object is missing: {key}")
        data, etag = self.store.get(key)
        expected = metadata[key]
        require(etag == expected["etag"] and len(data) == expected["size"],
                f"metadata object changed while reading: {key}")
        return fmt.read_sst(data, sst_key, wal=wal)

    def references(self, snap):
        objects = snap["objects"]
        prefix = self.root + "manifest/"
        manifests = {int(k[len(prefix):-len(".manifest")]): k for k in objects if k.startswith(prefix)}
        require(manifests, "no ZeroFS manifest found")
        latest_id = max(manifests)
        todo = [latest_id]
        parsed = {}
        while todo:
            mid = todo.pop()
            if mid in parsed:
                continue
            key = f"{prefix}{mid:020d}.manifest"
            require(key in objects, f"checkpoint manifest is missing: {key}")
            data, etag = self.store.get(key)
            require(etag == objects[key]["etag"], f"manifest changed while reading: {key}")
            m = fmt.parse_manifest(data)
            parsed[mid] = m
            for cp in m["checkpoints"]:
                require(cp <= mid, "checkpoint refers to a future manifest")
                todo.append(cp)

        latest = parsed[latest_id]
        require(latest["initialized"] and latest["writer_epoch"] > 0, "ZeroFS database is not initialized")
        for m in parsed.values():
            require(m["writer_epoch"] <= latest["writer_epoch"], "inconsistent writer epochs")

        key_obj = self.root + "zerofs.key"
        key_data, key_etag = self.store.get(key_obj)
        require(key_obj in objects and objects[key_obj]["etag"] == key_etag, "ZeroFS key changed")
        dek = fmt.unwrap_dek(key_data, self.password)
        sst_key = fmt.subkey(dek, b"zerofs-v1-encryption")
        seg_key = fmt.subkey(dek, b"zerofs-v1-segment")

        tables = {}
        for m in parsed.values():
            for sid in m["ssts"]:
                tables[f"{self.root}compacted/{sid}.sst"] = False
            require(m["wal_id_last_seen"] - m["replay_after_wal_id"] <= len(objects),
                    "manifest WAL range contains missing objects")
            for wid in range(m["replay_after_wal_id"] + 1, m["wal_id_last_seen"] + 1):
                tables[f"{self.root}wal/{wid:020d}.sst"] = True

        # Durable WAL files newer than the manifest have not necessarily flushed.
        # Include them conservatively, as well as any WAL beyond a checkpoint.
        wal_prefix = self.root + "wal/"
        oldest = min(m["replay_after_wal_id"] for m in parsed.values())
        for key in objects:
            if key.startswith(wal_prefix):
                wid = int(key[len(wal_prefix):-4])
                if wid > oldest:
                    tables[key] = True

        refs = set()
        for key, wal in sorted(tables.items()):
            refs.update(self._table(key, sst_key, objects, wal=wal))
        return refs, latest, seg_key, len(parsed)

    def check_pitr(self, snap):
        owner = _json(snap["owner"])
        require(owner.get("schema_version") == 1 and owner.get("dataset") == self.dataset,
                "unsupported Keelstate owner record")
        pitr = snap["pitr"]
        ring_key = self.pitr_root + "ring.json"
        packs_prefix = self.pitr_root + "packs/"
        pending_prefix = self.pitr_root + "pending/"
        sidecar_prefix = self.pitr_root + "migration-sidecar/"
        baseline_key = self.pitr_root + "handover-baseline.json"
        entries = []

        for key in pitr:
            if key in (ring_key, baseline_key) or key.startswith(packs_prefix):
                continue
            if key.startswith(pending_prefix):
                raise SweepError("PITR snapshot publication is pending; retry after it completes",
                                 "pitr_pending")
            if key.startswith(sidecar_prefix) and SIDECAR_RE.fullmatch(key[len(sidecar_prefix):]):
                continue  # zfs-migrate backup of old-volume entries PITR does not store; never swept
            raise SweepError(f"unsupported PITR metadata object: {key}", "pitr_unsupported")

        history_objects = [k for k in pitr if k != baseline_key]
        if snap["ring"] is None:
            require(owner.get("pitr_ring") is not True and not history_objects,
                    "PITR history exists or is expected, but its ring is missing", "pitr_corrupt")
        else:
            ring = _json(snap["ring"])
            require(pitr_lib.verify_canonical_sha256(ring), "PITR ring checksum mismatch", "pitr_corrupt")
            require(ring.get("schema_version") == 1 and ring.get("dataset") == self.dataset,
                    "unsupported PITR ring", "pitr_unsupported")
            require(not set(ring) - RING_FIELDS, "unsupported PITR ring fields", "pitr_unsupported")
            require(not ring.get("handover_pending"), "PITR handover is in progress", "pitr_pending")
            require(isinstance(ring.get("entries"), list), "invalid PITR entries", "pitr_corrupt")
            txgs = []
            for e in ring["entries"]:
                require(isinstance(e, dict) and isinstance(e.get("txg"), int), "invalid PITR entry", "pitr_corrupt")
                txgs.append(e["txg"])
            require(len(txgs) == len(set(txgs)), "duplicate PITR transaction", "pitr_corrupt")
            require(ring.get("head_txg") == (max(txgs) if txgs else 0), "PITR ring head mismatch", "pitr_corrupt")
            entries.extend(ring["entries"])

        if snap["baseline"] is not None:
            base = _json(snap["baseline"])
            require(pitr_lib.verify_canonical_sha256(base) and base.get("schema_version") == 1
                    and base.get("dataset") == self.dataset and isinstance(base.get("open"), bool)
                    and isinstance(base.get("entries"), list), "corrupt legacy PITR baseline", "pitr_corrupt")
            if base["open"]:
                raise SweepError("legacy PITR handover is still open", "pitr_pending")

        if entries:
            require(self.master_key, "GRAIL_MASTER_KEY or GRAIL_BUNDLE is required to verify retained PITR snapshots",
                    "missing_master_key", 3)
        key = pitr_lib.derive_pitr_key(self.master_key, self.dataset) if entries else None

        for e in entries:
            require(isinstance(e, dict) and pitr_lib.verify_canonical_sha256(e),
                    "PITR snapshot checksum mismatch", "pitr_corrupt")
            require(not set(e) - ENTRY_FIELDS and e.get("schema_version") == 1
                    and e.get("dataset") == self.dataset and e.get("backend") == "cas_pack"
                    and e.get("checkpoint_ref") is None,
                    "unsupported PITR snapshot format", "pitr_unsupported")
            cr = e.get("cas_root")
            require(isinstance(cr, dict) and not set(cr) - CAS_FIELDS, "invalid PITR snapshot root", "pitr_corrupt")
            pk = cr.get("pack_key")
            off, length = cr.get("manifest_offset"), cr.get("manifest_length")
            require(isinstance(pk, str) and pk.startswith(packs_prefix) and pk.endswith(".kpack") and pk in pitr,
                    "retained PITR pack is missing or outside its namespace", "pitr_corrupt")
            require(type(off) is int and type(length) is int and off >= 0 and length > 0
                    and off + length <= pitr[pk]["size"], "invalid PITR manifest range", "pitr_corrupt")
            data, etag = self.store.get(pk, byte_range=(off, off + length - 1))
            if etag is not None:
                require(etag == pitr[pk]["etag"], "PITR pack changed while reading", "pitr_corrupt")
            m = pitr_lib.decode_manifest(key, data)
            require(isinstance(m, dict) and not set(m) - SNAPSHOT_FIELDS
                    and m.get("schema_version") == 1 and m.get("dataset") == self.dataset
                    and m.get("txg") == e["txg"] and m.get("merkle_root") == e.get("merkle_root"),
                    "unsupported or inconsistent PITR snapshot manifest", "pitr_unsupported")
            refs = m.get("referenced_packs")
            require(isinstance(refs, list) and refs and pk in refs, "invalid PITR pack references", "pitr_corrupt")
            for ref in refs:
                require(isinstance(ref, str) and ref.startswith(packs_prefix)
                        and ref.endswith(".kpack") and ref in pitr,
                        "retained PITR snapshot references a missing or external object", "pitr_corrupt")
            files = m.get("files")
            require(isinstance(files, list), "invalid PITR file list", "pitr_corrupt")
            for f in files:
                require(isinstance(f, dict) and not set(f) - {"path", "mode", "mtime_ns", "size", "sha256", "sqlite_checks", "sqlite", "chunks"},
                        "unsupported PITR file metadata", "pitr_unsupported")
                chunks = f.get("chunks")
                require(isinstance(chunks, list), "invalid PITR file chunks", "pitr_corrupt")
                for c in chunks:
                    require(isinstance(c, list) and len(c) == 5 and type(c[1]) is int
                            and 0 <= c[1] < len(refs), "unsupported PITR chunk reference", "pitr_unsupported")
        return len(entries)

    def _quarantine_key(self, key):
        # Each deletion gets its own copy, so expiry in another run can never
        # remove the copy that belongs to a deletion in progress.
        return (self.quarantine_root + key[len(self.root + "segments/"):] + "/"
                + secrets.token_hex(8))



    def _quarantine(self, key, meta):
        """Copy the candidate before DELETE and verify the copy byte for byte."""
        qkey = self._quarantine_key(key)
        created = self.store.copy(key, qkey, meta["etag"], dst_absent=True)
        require(created, f"quarantine copy {qkey} already exists; retry the command",
                "concurrent_change", 4)
        try:
            copied = self.store.list(qkey).get(qkey)
            verified = (copied is not None and copied["size"] == meta["size"]
                        and self.store.same_content(key, qkey, meta["size"]))
        except BaseException:
            self._drop_unverified(qkey)
            raise
        if not verified:
            self._drop_unverified(qkey)
            raise SweepError(f"quarantine copy of {key} could not be verified")
        # Only a verified copy gets a marker; recovery ignores copies without it.
        marked = self.store.put_empty(qkey + VERIFIED_SUFFIX)
        require(marked, f"verification marker for {qkey} already exists; retry the command",
                "concurrent_change", 4)
        # Some backends (for example rclone serve s3) give a copy the source
        # object's LastModified. In that case use the verification marker, which
        # was just written with a direct PUT. Backends that stamp copies with the
        # current time need no extra request.
        if not self._fresh_storage_time(copied["mtime"]):
            marker_key = qkey + VERIFIED_SUFFIX
            marker = self.store.list(marker_key).get(marker_key)
            self._check_clock(marker["mtime"] if marker is not None and marker["size"] == 0 else None,
                              "quarantine verification marker")
        return qkey

    def _drop_unverified(self, qkey):
        try:
            self.store.delete(qkey)
        except Exception:
            pass  # Without a marker the copy is never used for recovery.

    def _restore(self, key, qkey, meta):
        """Put a quarantined segment back unless the key exists again."""
        present = self.store.list(key).get(key)
        if present is not None:
            require(present["size"] == meta["size"]
                    and self.store.same_content(qkey, key, meta["size"]),
                    f"{key} exists again but differs from {qkey}; inspect both")
            return "present"
        # Restore with a conditional PUT, not a conditional copy: destination
        # preconditions on CopyObject are not relied on. The copy is bounded.
        require(meta["size"] <= RESTORE_MAX_BYTES,
                f"{key} is too large to restore automatically; recover it from {qkey}")
        data, _ = self.store.get(qkey)
        require(len(data) == meta["size"], f"quarantine copy {qkey} changed while reading")
        created = self.store.put_if_absent(key, data)
        back = self.store.list(key).get(key)
        good = (back is not None and back["size"] == meta["size"]
                and self.store.same_content(qkey, key, meta["size"]))
        # Never delete the object here: it may have been replaced concurrently.
        require(good, f"restore of {key} from {qkey} could not be verified")
        return "restored" if created else "present"

    def _fresh_storage_time(self, storage_mtime):
        # Grace and retention are measured as local clock minus a storage
        # LastModified. Whole seconds and coarser rounding (for example whole
        # minutes) fit within MAX_CLOCK_SKEW. A missing, epoch (zero) or
        # non-finite timestamp is not evidence of storage time.
        if storage_mtime is None:
            return False
        if not math.isfinite(storage_mtime) or storage_mtime <= 0:
            return False
        now = self.clock()
        return math.isfinite(now) and now - storage_mtime <= MAX_CLOCK_SKEW

    def _storage_clock_trusted(self):
        """Sample storage time with a transient, directly written object."""
        key = self.prefix + "_grail_meta/" + self.dataset + "/orphan-sweep-clock-" + secrets.token_hex(8)
        if not self.store.put_if_absent(key, b""):
            return False
        try:
            probe = self.store.list(key).get(key)
        finally:
            try:
                self.store.delete(key)
            except Exception:
                pass
        return probe is not None and self._fresh_storage_time(probe["mtime"])

    def _check_clock(self, storage_mtime, what):
        # If the local clock leads storage time, young segments look old, so
        # refuse to delete unless a fresh direct write proves otherwise.
        require(self._fresh_storage_time(storage_mtime),
                f"local clock is ahead of storage time or storage time is unavailable ({what}); "
                "refusing to delete anything",
                "clock_skew", 4)

    def _recover_quarantine(self, snap, refs, report, grace):
        """Restore quarantined segments that became referenced; expire old copies."""
        listed = self.store.list(self.quarantine_root)
        # Expiry is decided lazily: only when a copy is otherwise eligible, the
        # storage clock is sampled with a transient probe object (see
        # _storage_clock_trusted). None = not sampled yet.
        clock_ok = [None]
        seg_prefix = self.root + "segments/"
        groups = {}
        def expiry_clock_ok():
            if clock_ok[0] is None:
                clock_ok[0] = self._storage_clock_trusted()
            return clock_ok[0]

        markers = {k for k in listed if k.endswith(VERIFIED_SUFFIX)}
        retained = {k[:-len(RETAINED_SUFFIX)]: listed[k] for k in listed if k.endswith(RETAINED_SUFFIX)}
        # Validate the whole listing before any cleanup.
        for qkey, qmeta in sorted(listed.items()):
            if qkey.endswith(RETAINED_SUFFIX):
                rrel = qkey[:-len(RETAINED_SUFFIX)][len(self.quarantine_root):]
                rsuffix, _, rgen = rrel.rpartition("/")
                require(parse_segment(rsuffix) is not None and re.fullmatch(r"[0-9a-f]{16}", rgen)
                        and qmeta["size"] == 0,
                        f"unrecognized object in quarantine: {qkey}")
                continue
            if qkey in markers:
                mrel = qkey[:-len(VERIFIED_SUFFIX)][len(self.quarantine_root):]
                msuffix, _, mgen = mrel.rpartition("/")
                require(parse_segment(msuffix) is not None and re.fullmatch(r"[0-9a-f]{16}", mgen)
                        and qmeta["size"] == 0,
                        f"unrecognized object in quarantine: {qkey}")
                continue
            suffix, _, gen = qkey[len(self.quarantine_root):].rpartition("/")
            require(parse_segment(suffix) is not None and re.fullmatch(r"[0-9a-f]{16}", gen),
                    f"unrecognized object in quarantine: {qkey}")
        for qkey, qmeta in sorted(listed.items()):
            if qkey in markers or qkey.endswith(RETAINED_SUFFIX):
                continue
            suffix = qkey[len(self.quarantine_root):].rpartition("/")[0]
            if qkey + VERIFIED_SUFFIX not in markers:
                # Never verified (interrupted or failed verification): not a recovery source.
                suffix = qkey[len(self.quarantine_root):].rpartition("/")[0]
                if (self.clock() - qmeta["mtime"] >= grace
                        and self.store.list(seg_prefix + suffix).get(seg_prefix + suffix) is None
                        and expiry_clock_ok()):
                    self.store.delete(qkey)
                    report["quarantine_expired"].append(qkey)
                else:
                    self._note_quarantined(report, qkey)
                continue
            if qkey in retained:
                # Retention counts from after the deletion.
                qmeta = dict(qmeta, mtime=max(qmeta["mtime"], retained[qkey]["mtime"]))
            groups.setdefault(suffix, []).append((qkey, qmeta))
        for marker in sorted(markers):
            if marker[:-len(VERIFIED_SUFFIX)] not in listed:
                self.store.delete(marker)
        for suffix, copies in sorted(groups.items()):
            sid = parse_segment(suffix)
            key = seg_prefix + suffix
            present = snap["objects"].get(key)
            if present is None and sid in refs:
                # Copies of one segment must agree; otherwise stop for inspection.
                qkey, qmeta = max(copies, key=lambda c: c[1]["mtime"])
                for other, ometa in copies:
                    require(ometa["size"] == qmeta["size"]
                            and (other == qkey or self.store.same_content(other, qkey, qmeta["size"])),
                            f"quarantine copies of {key} differ; inspect {self.quarantine_root + suffix}/")
                try:
                    outcome = self._restore(key, qkey, qmeta)
                except Exception as exc:
                    report["restore_failed"] = {"key": key, "quarantine": qkey}
                    raise SweepError(f"could not restore {key}; recover it from {qkey}",
                                     "restore_failed", 6) from exc
                report["restored"].append({"key": key, "bytes": qmeta["size"], "quarantine": qkey,
                                           "outcome": outcome})
                continue
            for qkey, qmeta in copies:
                if self.clock() - qmeta["mtime"] < grace:
                    self._note_quarantined(report, qkey)
                    continue
                present = self.store.list(key).get(key)
                if present is not None:
                    # Never expire a copy while its segment exists: the copy may
                    # belong to a deletion that is still in progress.
                    self._note_quarantined(report, qkey)
                    continue
                else:
                    # Re-read state immediately before dropping a copy.
                    if not expiry_clock_ok():
                        self._note_quarantined(report, qkey)
                        continue
                    fresh = self.snapshot(snap)
                    self._check_signature(snap, fresh)
                    fresh_refs, _, _, _ = self.references(fresh)
                    if key in fresh["objects"] or sid in fresh_refs:
                        self._note_quarantined(report, qkey)
                        continue
                    self._check_signature(snap, self.snapshot(snap))
                self.store.delete(qkey)
                self.store.delete(qkey + VERIFIED_SUFFIX)
                if qkey in retained:
                    self.store.delete(qkey + RETAINED_SUFFIX)
                report["quarantine_expired"].append(qkey)

    @staticmethod
    def _note_quarantined(report, qkey):
        if qkey not in report["quarantined"]:
            report["quarantined"].append(qkey)

    def _settle_after_delete(self, key, sid, qkey, meta, snap, item, report):
        """After DELETE, look again; undo the deletion if anything moved."""
        try:
            present = self.store.list(key).get(key)
            qmeta = self.store.list(qkey).get(qkey) if present is not None else None
            same = present is None or (qmeta is not None and present["size"] == qmeta["size"]
                                       and self.store.same_content(qkey, key, qmeta["size"]))
        except SweepError as exc:
            if exc.code == 7:
                self._note_quarantined(report, qkey)
                report["unverified_deletes"] = report.get("unverified_deletes", []) + [key]
                raise
            self._undo(key, qkey, meta, item, report)
            raise
        except Exception:
            self._undo(key, qkey, meta, item, report)
            raise
        if present is None:
            # Start the retention period after the deletion.
            try:
                self.store.put_empty(qkey + RETAINED_SUFFIX)
            except Exception:
                pass  # Without it, retention counts from the copy time (earlier).
        if present is not None:
            # The DELETE did not happen, or the key was written again.
            if item in report["deleted"]:
                report["deleted"].remove(item)
            # A mismatch is reported as is; nothing is restored or deleted.
            require(same, f"{key} exists after DELETE but differs from {qkey}; inspect both",
                    "concurrent_change", 4)
            report["kept"][key] = "delete_not_applied"
            return
        try:
            after = self.snapshot(snap)
            changed = after["signature"] != snap["signature"]
            if not changed:
                fresh_refs, _, _, _ = self.references(after)
                changed = sid in fresh_refs
                if not changed:
                    again = self.snapshot(snap)
                    changed = again["signature"] != snap["signature"]
        except SweepError as exc:
            if exc.code == 7:
                # Budget exhausted: keep the verified copy and report the limit.
                self._note_quarantined(report, qkey)
                report["unverified_deletes"] = report.get("unverified_deletes", []) + [key]
                raise
            self._undo(key, qkey, meta, item, report)
            raise
        except Exception:
            # Cannot prove the deletion was safe: put the segment back.
            self._undo(key, qkey, meta, item, report)
            raise
        if changed:
            self._undo(key, qkey, meta, item, report)
            raise SweepError("ownership, metadata or references changed during deletion; "
                             f"{key} was restored from {qkey}", "concurrent_change", 4)
        self._note_quarantined(report, qkey)

    def _undo(self, key, qkey, meta, item, report):
        try:
            outcome = self._restore(key, qkey, meta)
        except Exception as exc:
            if item in report["deleted"]:
                report["deleted"].remove(item)
            report["restore_failed"] = {"key": key, "quarantine": qkey}
            raise SweepError(f"could not restore {key}; recover it from {qkey}",
                             "restore_failed", 6) from exc
        if item in report["deleted"]:
            report["deleted"].remove(item)
        report["restored"].append({"key": key, "bytes": meta["size"], "quarantine": qkey,
                                   "outcome": outcome})

    def _recheck_before_delete(self, snap):
        # Read ownership and the ring first, then list the dataset last, so a
        # manifest or WAL published while the owner or ring is read is seen.
        owner, owner_etag = self.store.get(self.owner_key, optional=True)
        ring, ring_etag = self.store.get(self.pitr_root + "ring.json", optional=True)
        objects = self.store.list(self.root)
        # Re-read the owner last so an ownership change during the ring read or
        # the listing is seen before DELETE.
        owner_after, owner_after_etag = self.store.get(self.owner_key, optional=True)
        self._epochs(owner_after, ring, snap)
        require(objects == snap["objects"]
                and (owner, owner_etag) == (snap["owner"], snap["owner_etag"])
                and (owner_after, owner_after_etag) == (snap["owner"], snap["owner_etag"])
                and (ring, ring_etag) == (snap["ring"], snap["ring_etag"]),
                "dataset, owner or PITR ring changed before deletion", "concurrent_change", 4)

    def _unchanged(self, snap):
        current = self.snapshot(snap)
        self._check_signature(snap, current)
        return current

    @staticmethod
    def _check_signature(snap, current):
        require(current["signature"] == snap["signature"],
                "ownership, ZeroFS metadata, or PITR state changed during the sweep; retry the command",
                "concurrent_change", 4)

    def run(self, *, enabled=False, apply=False, grace=DEFAULT_GRACE, max_delete=100,
            max_class_a=None, before_delete=None):
        if enabled is not True:
            return disabled_report()
        require(type(enabled) is bool and type(apply) is bool, "invalid sweeper flags", "invalid_args", 2)
        require(isinstance(grace, (int, float)) and math.isfinite(grace) and grace >= MIN_GRACE,
                f"grace must be a finite number of seconds, at least {int(MIN_GRACE)}", "invalid_args", 2)
        require(type(max_delete) is int and 1 <= max_delete <= 10000,
                "max-delete must be between 1 and 10000", "invalid_args", 2)
        require(max_class_a is None or type(max_class_a) is int and max_class_a > 0,
                "max-class-a must be a positive integer", "invalid_args", 2)
        self.store.class_a_requests = 0
        self.store.max_class_a = self.store.default_max_class_a if max_class_a is None else max_class_a
        report = {
            "ok": True, "enabled": True, "dataset": self.dataset, "dry_run": not apply,
            "grace_secs": grace, "would_delete": [], "deleted": [], "kept": {},
            "quarantined": [], "restored": [], "quarantine_expired": [],
        }
        try:
            fmt.dependencies()
            snap = self.snapshot()
            report["pitr_snapshots"] = self.check_pitr(snap)
            refs, latest, seg_key, count = self.references(snap)
            if apply:
                self._recover_quarantine(snap, refs, report, grace)
                if report["restored"]:
                    snap = self.snapshot()
                    self.check_pitr(snap)
                    refs, latest, seg_key, count = self.references(snap)
            epoch = latest["writer_epoch"]
            report.update(writer_epoch=epoch, manifests_read=count)
            candidates = []
            seg_prefix = self.root + "segments/"
            for key, meta in sorted(snap["objects"].items()):
                if not key.startswith(seg_prefix):
                    continue
                sid = parse_segment(key[len(seg_prefix):])
                if sid is None:
                    report["kept"][key] = "unrecognized_segment_key"
                elif sid in refs:
                    report["kept"][key] = "referenced"
                elif sid[0] >= epoch:
                    report["kept"][key] = "current_or_future_epoch"
                elif self.clock() - meta["mtime"] < grace:
                    report["kept"][key] = "within_grace"
                else:
                    try:
                        self._verify_candidate(key, sid, meta, seg_key)
                    except fmt.UnavailableError:
                        raise
                    except fmt.FormatError:
                        report["kept"][key] = "unverified_segment"
                        continue
                    if len(candidates) >= max_delete:
                        report["kept"][key] = "delete_limit"
                        continue
                    candidates.append((key, sid, meta))

            # Verify all candidates and the metadata snapshot before the first deletion.
            self._unchanged(snap)
            for key, sid, meta in candidates:
                if before_delete is not None:
                    before_delete(key)
                current = self.snapshot(snap)
                item = {"key": key, "bytes": meta["size"]}
                changed = current["objects"].get(key) != meta
                if apply and not changed:
                    fresh_refs, latest, _, _ = self.references(current)
                    if sid in fresh_refs:
                        report["kept"][key] = "referenced"
                    self._check_signature(snap, current)
                    if sid in fresh_refs:
                        continue
                    # Catch publications or rewrites during the reference reads.
                    current = self._unchanged(snap)
                else:
                    self._check_signature(snap, current)
                if current["objects"].get(key) != meta:
                    report["kept"][key] = "segment_changed_or_missing"
                elif self.clock() - meta["mtime"] < grace:
                    report["kept"][key] = "within_grace"
                elif not apply:
                    report["would_delete"].append(item)
                else:
                    require(key.startswith(seg_prefix) and parse_segment(key[len(seg_prefix):]) == sid
                            and sid[0] < latest["writer_epoch"], "refusing unsafe deletion")
                    self._recheck_before_delete(current)
                    qkey = self._quarantine(key, meta)
                    # The copy costs requests; check once more before DELETE.
                    self._recheck_before_delete(current)
                    item["quarantine"] = qkey
                    try:
                        self.store.delete(key)
                    except Exception as exc:
                        # A budget refusal occurs before the client sends anything.
                        if isinstance(exc, SweepError) and exc.code == 7:
                            raise
                        report["delete_outcome_unknown"] = key
                        # The failed DELETE may still complete later, so keep the copy.
                        self._note_quarantined(report, qkey)
                        self._settle_after_delete(key, sid, qkey, meta, current, item, report)
                        raise
                    report["deleted"].append(item)
                    self._settle_after_delete(key, sid, qkey, meta, current, item, report)
            self._unchanged(snap)
        except Exception as exc:
            report["ok"] = False
            report["would_delete"] = []
            if isinstance(exc, SweepError):
                report.update(error=str(exc), reason=exc.reason, exit_code=exc.code)
            elif isinstance(exc, fmt.UnavailableError):
                report.update(error=str(exc), reason="sweeper_unavailable", exit_code=3)
            elif isinstance(exc, fmt.FormatError):
                report.update(error=str(exc), reason="metadata_unreadable", exit_code=6)
            else:
                # Do not echo remote response bodies or credential-bearing exceptions.
                report.update(error=f"sweep aborted ({type(exc).__name__})", reason="sweep_aborted", exit_code=6)
        report["class_a_requests"] = self.store.class_a_requests
        return report

    def _verify_candidate(self, key, sid, meta, seg_key):
        size = meta["size"]
        if size < 64 or size > 1 << 30:
            raise fmt.FormatError("invalid segment size")
        footer, etag = self.store.get(key, byte_range=(size - 64, size - 1))
        require(etag in (None, meta["etag"]), f"segment changed while reading: {key}")
        dir_off = struct.unpack_from("<Q", footer, 12)[0]
        dir_len = struct.unpack_from("<I", footer, 20)[0]
        if footer[:4] != b"ZSEG" or dir_off + dir_len + 64 != size:
            raise fmt.FormatError("invalid segment footer")
        directory = b""
        if dir_len:
            directory, etag2 = self.store.get(key, byte_range=(dir_off, size - 65))
            require(etag2 in (None, meta["etag"]), f"segment changed while reading: {key}")
        fmt.verify_segment_tail(directory, footer, size, sid, seg_key)


def disabled_report():
    return {"ok": True, "enabled": False, "dry_run": True, "deleted": [], "would_delete": [],
            "note": "orphan sweeper is off by default; pass --enable-orphan-sweep"}


def cli(args_list, ctl):
    parser = argparse.ArgumentParser(
        prog="keelstate sweep-orphans",
        description="Find unreferenced ZeroFS 2.3.7 segments from fenced writers. "
                    "Disabled by default; enabled without --apply performs a dry run.")
    parser.add_argument("--config", help="Keelstate JSON or TOML config")
    parser.add_argument("--r2-config", help="optional storage config")
    parser.add_argument("--dataset", required=False)
    parser.add_argument("--registry-dir")
    parser.add_argument("--enable-orphan-sweep", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="delete verified orphans")
    mode.add_argument("--dry-run", action="store_true", help="show candidates without deleting (default)")
    parser.add_argument("--grace", type=float, default=DEFAULT_GRACE, help="minimum age in seconds (default 3600, minimum 600)")
    parser.add_argument("--max-delete", type=int, default=100, help="maximum segments per invocation (default 100)")
    parser.add_argument("--max-class-a", type=int, help="maximum Class A requests in this invocation")
    parser.add_argument("--json", action="store_true", help="JSON output (always enabled)")
    try:
        args = parser.parse_args(args_list)
    except SystemExit as exc:
        return int(exc.code or 0)
    if not args.enable_orphan_sweep:
        report = disabled_report()
        if args.apply:
            report.update(ok=False, error="--apply requires --enable-orphan-sweep",
                          reason="sweeper_disabled", exit_code=2)
        print(json.dumps(report, indent=2))
        return report.get("exit_code", 0)

    client = None
    try:
        require(args.dataset, "--dataset is required", "invalid_args", 2)
        require(math.isfinite(args.grace) and args.grace >= MIN_GRACE,
                f"grace must be finite and at least {int(MIN_GRACE)} seconds", "invalid_args", 2)
        require(1 <= args.max_delete <= 10000, "max-delete must be between 1 and 10000", "invalid_args", 2)
        require(args.max_class_a is None or args.max_class_a > 0,
                "max-class-a must be a positive integer", "invalid_args", 2)
        ctl._ensure_site()
        cfg, ds = ctl._resolve_config(args)
        require(not ds.get("branch") and not ds.get("replica"), "branches and replicas are not supported",
                "unsupported_storage_layout")
        endpoint = cfg.get("s3_endpoint") or ""
        bucket = cfg.get("bucket") or ""
        password = cfg.get("password")
        require(endpoint and bucket, "missing S3 endpoint or bucket", "invalid_config", 2)
        u = urlsplit(endpoint)
        require(u.scheme in ("http", "https") and u.hostname and not u.username and not u.password,
                "invalid S3 endpoint", "invalid_config", 2)
        if u.scheme == "http":
            require(cfg.get("allow_http") in (True, "true"), "HTTP S3 endpoint requires allow_http", "invalid_config", 2)
        require(cfg.get("access_key") and cfg.get("secret_key"), "missing S3 credentials", "missing_credentials", 3)
        require(password, "missing ZeroFS password or GRAIL_MASTER_KEY", "missing_credentials", 3)
        fmt.dependencies()
        client = ctl._dataset_client(cfg, args.dataset)
        budget = ClassABudget(ctl.r2_usage, cfg["registry_dir"], args.dataset, cfg["budget"])
        sweeper = Sweeper(Store(client, budget=budget),
                          cfg.get("prefix", ""), args.dataset, password,
                          master_key=cfg.get("master_key"))
        report = sweeper.run(enabled=True, apply=args.apply, grace=args.grace,
                              max_delete=args.max_delete, max_class_a=args.max_class_a)
        text = json.dumps(report, indent=2)
        print(lib.redact_secrets(text, cfg))
        return report.get("exit_code", 0)
    except SweepError as exc:
        report = {"ok": False, "error": str(exc), "reason": exc.reason, "exit_code": exc.code}
    except fmt.UnavailableError as exc:
        report = {"ok": False, "error": str(exc), "reason": "sweeper_unavailable", "exit_code": 3}
    except ctl.GrailError as exc:
        report = {"ok": False, "error": "cannot load sweeper configuration",
                  "reason": exc.reason or "invalid_config", "exit_code": exc.exit_code}
    except pitr_lib.InvalidDatasetError:
        report = {"ok": False, "error": "invalid dataset ID", "reason": "invalid_dataset_id", "exit_code": 2}
    except Exception as exc:
        report = {"ok": False, "error": f"sweep aborted ({type(exc).__name__})", "reason": "sweep_aborted", "exit_code": 6}
    finally:
        if client is not None:
            try:
                client.close()
            except OSError:
                # A socket cleanup error must not obscure the deletion report.
                pass
    print(json.dumps(report, indent=2))
    return report["exit_code"]

"""Opt-in orphan segment sweeper for Keelstate with stock ZeroFS 2.3.7.

Never called by mount, promote, or history prune. Disabled invocations perform
no storage requests. Enabled invocations are dry-runs unless --apply is given.
"""
from __future__ import annotations

import argparse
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

MIN_GRACE = 600.0
DEFAULT_GRACE = 3600.0
SEGMENT_RE = re.compile(r"([0-9a-f]{2})/([0-9a-f]{16})/([0-9a-f]{16})")
MANIFEST_RE = re.compile(r"([0-9]{20})\.manifest")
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
    def __init__(self, client):
        self.client = client

    def get(self, key, optional=False, byte_range=None):
        headers = None
        if byte_range is not None:
            start, end = byte_range
            headers = {"Range": f"bytes={start}-{end}"}
        st, etag, data = self.client.request("GET", key, extra_headers=headers)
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
            st, _, body = self.client.request("GET", "", query=q)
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
        st, _, _ = self.client.request("DELETE", key, max_attempts_override=1)
        require(st in (200, 202, 204), f"DELETE failed or outcome unknown for {key} (HTTP {st})",
                "delete_failed", 5)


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
        self.pitr_root = self.prefix + "pitr/" + dataset + "/"
        self.password = password
        self.master_key = master_key
        self.clock = clock

    def snapshot(self):
        objects = self.store.list(self.root)
        pitr = self.store.list(self.pitr_root)
        owner, owner_etag = self.store.get(self.owner_key)
        ring, ring_etag = self.store.get(self.pitr_root + "ring.json", optional=True)
        baseline, baseline_etag = self.store.get(self.pitr_root + "handover-baseline.json", optional=True)

        metadata = {}
        for key, meta in objects.items():
            rel = key[len(self.root):]
            top = rel.split("/", 1)[0]
            if top == "segments" and "/" in rel:
                continue
            if top in ("compacted", "compactions") and "/" in rel:
                continue  # referenced SSTs are named by the manifest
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
        }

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
        baseline_key = self.pitr_root + "handover-baseline.json"
        entries = []

        for key in pitr:
            if key in (ring_key, baseline_key) or key.startswith(packs_prefix):
                continue
            if key.startswith(pending_prefix):
                raise SweepError("PITR snapshot publication is pending; retry after it completes",
                                 "pitr_pending")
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

    def _unchanged(self, snap):
        current = self.snapshot()
        require(current["signature"] == snap["signature"],
                "ownership, ZeroFS metadata, or PITR state changed during the sweep; retry the command",
                "concurrent_change", 4)
        return current

    def run(self, *, enabled=False, apply=False, grace=DEFAULT_GRACE, max_delete=100, before_delete=None):
        if enabled is not True:
            return disabled_report()
        require(type(enabled) is bool and type(apply) is bool, "invalid sweeper flags", "invalid_args", 2)
        require(isinstance(grace, (int, float)) and math.isfinite(grace) and grace >= MIN_GRACE,
                f"grace must be a finite number of seconds, at least {int(MIN_GRACE)}", "invalid_args", 2)
        require(type(max_delete) is int and 1 <= max_delete <= 10000,
                "max-delete must be between 1 and 10000", "invalid_args", 2)
        report = {
            "ok": True, "enabled": True, "dataset": self.dataset, "dry_run": not apply,
            "grace_secs": grace, "would_delete": [], "deleted": [], "kept": {},
        }
        try:
            snap = self.snapshot()
            report["pitr_snapshots"] = self.check_pitr(snap)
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
                current = self._unchanged(snap)
                now_meta = current["objects"].get(key)
                item = {"key": key, "bytes": meta["size"]}
                if now_meta != meta:
                    report["kept"][key] = "segment_changed_or_missing"
                elif self.clock() - meta["mtime"] < grace:
                    report["kept"][key] = "within_grace"
                elif not apply:
                    report["would_delete"].append(item)
                else:
                    require(key.startswith(seg_prefix) and parse_segment(key[len(seg_prefix):]) == sid
                            and sid not in refs and sid[0] < epoch, "refusing unsafe deletion")
                    try:
                        self.store.delete(key)
                    except Exception:
                        report["delete_outcome_unknown"] = key
                        raise
                    report["deleted"].append(item)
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
        sweeper = Sweeper(Store(client), cfg.get("prefix", ""), args.dataset, password,
                          master_key=cfg.get("master_key"))
        report = sweeper.run(enabled=True, apply=args.apply, grace=args.grace, max_delete=args.max_delete)
        text = json.dumps(report, indent=2)
        print(lib.redact_secrets(text, cfg))
        return report.get("exit_code", 0)
    except SweepError as exc:
        report = {"ok": False, "error": str(exc), "reason": exc.reason, "exit_code": exc.code}
    except fmt.UnavailableError as exc:
        report = {"ok": False, "error": str(exc), "reason": "sweeper_unavailable", "exit_code": 3}
    except ctl.GrailError as exc:
        report = {"ok": False, "error": str(exc), "reason": exc.reason or "invalid_config", "exit_code": exc.exit_code}
    except pitr_lib.InvalidDatasetError as exc:
        report = {"ok": False, "error": str(exc), "reason": "invalid_dataset_id", "exit_code": 2}
    except Exception as exc:
        report = {"ok": False, "error": f"sweep aborted ({type(exc).__name__})", "reason": "sweep_aborted", "exit_code": 6}
    finally:
        if client is not None:
            client.close()
    print(json.dumps(report, indent=2))
    return report["exit_code"]

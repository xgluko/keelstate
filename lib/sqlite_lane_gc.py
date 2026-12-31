#!/usr/bin/env python3
"""Epoch-fenced retention and garbage collection for the optional SQLite lane."""
import os
import re
import sqlite3
import struct
import json
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import sqlite_lane as sl

DEFAULT_KEEP_PREVIOUS = 2
LANE_KEY_RE = re.compile(r"epoch-([0-9]+)/gen-([0-9]+)/(base\.db\.z|wal-([0-9]+)-([0-9]+)\.z)")


def lane_prefix(store, dataset_id: str, db_id: str) -> str:
    sub = f"_grail_sqlite/{dataset_id}/{sl._safe_db_id(db_id, db_id)}"
    base = (store.base_prefix or "").strip("/")
    return f"{base}/{sub}/" if base else f"{sub}/"


def list_all_keys(client, prefix: str) -> List[str]:
    keys: List[str] = []
    token: Optional[str] = None
    seen = set()
    while True:
        q = {"list-type": "2", "prefix": prefix.lstrip("/"), "max-keys": "1000"}
        if token:
            q["continuation-token"] = token
        st, _, body = client.request("GET", "", query=q)
        if not (200 <= st < 300):
            raise sl.SqliteLaneError(
            f"S3 list failed (HTTP {st})", exit_code=5,
            reason="s3_transient" if st >= 500 or st in (408, 429) else "sqlite_lane_error",
        )
        try:
            root = ET.fromstring(body)
        except ET.ParseError as e:
            raise sl.SqliteLaneError(f"S3 list returned invalid XML: {e}", exit_code=5) from e
        if root.tag.rsplit("}", 1)[-1] != "ListBucketResult":
            raise sl.SqliteLaneError("S3 list returned an unexpected XML document", exit_code=5)
        truncated = False
        next_token = None
        for elem in root:
            name = elem.tag.rsplit("}", 1)[-1]
            if name == "Contents":
                for child in elem:
                    if child.tag.rsplit("}", 1)[-1] == "Key" and child.text:
                        keys.append(child.text)
            elif name == "IsTruncated":
                value = (elem.text or "").strip().lower()
                if value not in ("true", "false"):
                    raise sl.SqliteLaneError("S3 list returned invalid pagination state", exit_code=5)
                truncated = value == "true"
            elif name == "NextContinuationToken":
                next_token = elem.text
        if not truncated:
            return keys
        if not next_token or next_token in seen:
            raise sl.SqliteLaneError("S3 list pagination did not advance", exit_code=5)
        seen.add(next_token)
        token = next_token


def label(g: Tuple[int, int]) -> str:
    return f"epoch-{g[0]}/gen-{g[1]:06d}"


def _verify_head_wal(client, prefix: str, latest: Tuple[int, int], keys: List[str],
                     enc_key: Optional[bytes], base_header: bytes) -> Tuple[Optional[bytes], List[bytes]]:
    """Verify that every WAL segment of the retained head can be replayed and return (header, frames)."""
    segments = []
    for k in keys:
        m = LANE_KEY_RE.fullmatch(k[len(prefix):])
        if m and m.group(4) is not None:
            start, end = int(m.group(4)), int(m.group(5))
            if end <= start:
                raise ValueError(f"invalid WAL range in {k}")
            segments.append((start, -end, k))
    segments.sort()

    first_header = None
    s0 = s1 = 0
    nxt = 0
    # Per-frame digests allow overlapping retry segments to be checked for consistency.
    frame_hashes: List[bytes] = []
    frame_bytes: List[bytes] = []
    import hashlib

    for start, neg_end, k in segments:
        end = -neg_end
        if start > nxt:
            raise ValueError(f"gap in latest generation at frame {nxt}")
        st, _, body = client.request("GET", k)
        if st != 200:
            raise ValueError(f"cannot read latest WAL segment {k} (HTTP {st})")
        raw = sl._unpack_blob(body, enc_key, aad_context=k)
        meta_len = struct.unpack(">I", raw[:4])[0]
        meta = json.loads(raw[4:4 + meta_len].decode("utf-8"))
        hpos = 4 + meta_len
        hdr_raw = raw[hpos:hpos + sl.WAL_HEADER_SIZE]
        hdr = sl.parse_wal_header(hdr_raw)
        if hdr is None:
            raise ValueError(f"invalid WAL header in {k}")
        expected = {
            "epoch": latest[0], "generation": latest[1],
            "start_frame": start, "end_frame": end, "page_size": hdr.page_size,
            "checkpoint_seq": hdr.checkpoint_seq, "salt1": hdr.salt1, "salt2": hdr.salt2,
        }
        if not isinstance(meta, dict) or any(meta.get(n) != v for n, v in expected.items()):
            raise ValueError(f"invalid WAL metadata in {k}")
        if first_header is None:
            first_header = hdr_raw
            s0, s1 = hdr.cksum1, hdr.cksum2
            size = int.from_bytes(base_header[16:18], "big") if len(base_header) >= 20 else 0
            if size == 1:
                size = 65536
            if base_header[18:20] != b"\x02\x02" or size != hdr.page_size:
                raise ValueError("latest base is incompatible with its WAL")
        elif hdr_raw != first_header:
            raise ValueError(f"mixed WAL generations in {k}")

        frame_size = sl.WAL_FRAME_HEADER_SIZE + hdr.page_size
        frames = raw[hpos + sl.WAL_HEADER_SIZE:]
        if len(frames) != (end - start) * frame_size:
            raise ValueError(f"invalid WAL segment length in {k}")
        for i in range(end - start):
            off = i * frame_size
            frame = frames[off:off + frame_size]
            idx = start + i
            digest = hashlib.sha256(frame).digest()
            if idx < nxt:
                if frame_hashes[idx] != digest:
                    raise ValueError(f"conflicting overlapping WAL frames in {k}")
                continue
            page_no, db_size, fs1, fs2, c1, c2 = struct.unpack(">6I", frame[:sl.WAL_FRAME_HEADER_SIZE])
            if (fs1, fs2) != (hdr.salt1, hdr.salt2) or page_no == 0:
                raise ValueError(f"invalid WAL frame in {k}")
            s0, s1 = sl._wal_checksum(frame[:8], s0, s1, hdr.big_endian)
            s0, s1 = sl._wal_checksum(frame[sl.WAL_FRAME_HEADER_SIZE:], s0, s1, hdr.big_endian)
            if (s0, s1) != (c1, c2):
                raise ValueError(f"WAL checksum mismatch in {k}")
            frame_hashes.append(digest)
            frame_bytes.append(frame)
            nxt += 1
        if end > start:
            last_off = (end - start - 1) * frame_size
            last_db_size = struct.unpack(">I", frames[last_off + 4:last_off + 8])[0]
            if last_db_size == 0:
                raise ValueError(f"WAL segment does not end at a commit in {k}")
    return first_header, frame_bytes


def _wrap_s3_errors(fn):
    import functools

    @functools.wraps(fn)
    def wrapped(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except sl.s3_epoch.S3EpochError as e:
            raise sl.SqliteLaneError(str(e), exit_code=e.exit_code, reason="s3_error") from e
    return wrapped


@_wrap_s3_errors
def gc_sqlite_lane(
    store,
    dataset_id: str,
    db_id: str,
    host_id: str,
    epoch: int,
    *,
    keep_previous: int = DEFAULT_KEEP_PREVIOUS,
    dry_run: bool = False,
    password: Optional[str] = None,
    local_generation: Optional[int] = None,
) -> Dict[str, Any]:
    """Retain the latest complete generation and keep_previous earlier ones across epochs."""
    if isinstance(keep_previous, bool) or not isinstance(keep_previous, int) or keep_previous < 0:
        raise sl.SqliteLaneError("keep_previous must be an integer >= 0", exit_code=2, reason="invalid_args")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0 or not isinstance(host_id, str) or not host_id:
        raise sl.SqliteLaneError("GC requires a positive integer epoch and a host_id", exit_code=2, reason="invalid_args")
    client = store.client
    prefix = lane_prefix(store, dataset_id, db_id)

    def fence() -> None:
        cur, _ = store.get_owner(dataset_id)
        if cur is None:
            raise sl.SqliteLaneError(
                f"SQLite lane GC refused: no S3 owner record for dataset '{dataset_id}'",
                exit_code=4, reason="no_owner_record",
            )
        owner_epoch = cur.get("epoch") if isinstance(cur, dict) else None
        if not isinstance(cur, dict) or isinstance(owner_epoch, bool) or not isinstance(owner_epoch, int):
            raise sl.SqliteLaneError("SQLite lane GC refused: malformed owner record", exit_code=4, reason="invalid_owner_record")
        if cur.get("owner") != host_id or owner_epoch != epoch:
            raise sl.SqliteLaneError(
                f"SQLite lane GC fenced: S3 owner={cur.get('owner')} epoch={cur.get('epoch')}, "
                f"local host={host_id} epoch={epoch}",
                exit_code=4, reason="fenced",
            )

    fence()
    gens: Dict[Tuple[int, int], List[str]] = {}
    ignored = 0
    for k in list_all_keys(client, prefix):
        m = LANE_KEY_RE.fullmatch(k[len(prefix):]) if k.startswith(prefix) else None
        if not m:
            ignored += 1
            continue
        gens.setdefault((int(m.group(1)), int(m.group(2))), []).append(k)

    if any(g[0] > epoch for g in gens):
        fence()
        raise sl.SqliteLaneError(
            "SQLite lane GC refused: found objects from a newer epoch",
            exit_code=4, reason="newer_epoch_objects",
        )

    def base_of(g: Tuple[int, int]) -> Optional[str]:
        return next((k for k in gens.get(g, []) if k.endswith("/base.db.z")), None)

    complete = sorted(g for g in gens if base_of(g))
    result: Dict[str, Any] = {
        "ok": True, "action": "gc", "dataset": dataset_id,
        "db_id": sl._safe_db_id(db_id, db_id), "epoch": epoch,
        "keep_previous": keep_previous, "dry_run": dry_run,
        "kept_generations": [], "candidate_generations": [],
        "candidate_objects": 0, "deleted_objects": 0, "ignored_objects": ignored,
    }
    if not complete:
        result["skipped"] = "no_complete_generation"
        return result

    latest = complete[-1]
    retained = complete[-(keep_previous + 1):]
    keep = set(retained)
    keep.add(latest)
    current = [g for g in complete if g[0] == epoch]
    if current:
        keep.add(current[-1])
    if local_generation is not None:
        keep.add((epoch, int(local_generation)))

    oldest_kept = retained[0]
    doomed = []
    for g in sorted(gens):
        if g in keep:
            continue
        if base_of(g) or g < oldest_kept:
            doomed.append(g)
        else:
            # Recent orphan fragments may belong to an interrupted writer; preserve newer ones.
            keep.add(g)

    if doomed:
        head = base_of(latest)
        st, _, body = client.request("GET", head)
        if st != 200:
            raise sl.SqliteLaneError(f"SQLite lane GC refused: cannot read latest base (HTTP {st})", exit_code=5)
        enc_key = sl._derive_key(password, dataset_id) if password else None
        try:
            head_db = sl._unpack_blob(body, enc_key, aad_context=head)
            if not head_db.startswith(b"SQLite format 3\x00"):
                raise ValueError("latest base is not a SQLite database")
            head_header = head_db[:100]
            wal_hdr, wal_frames = _verify_head_wal(client, prefix, latest, gens[latest], enc_key, head_header)
            with tempfile.TemporaryDirectory(prefix="keelstate-gc-verify-") as td:
                db_path = os.path.join(td, "head.db")
                with open(db_path, "wb") as f:
                    f.write(head_db)
                del head_db
                if wal_hdr is not None and wal_frames:
                    with open(db_path + "-wal", "wb") as wf:
                        wf.write(wal_hdr)
                        for fr in wal_frames:
                            wf.write(fr)
                conn = sqlite3.connect(db_path, timeout=10.0)
                try:
                    chk = conn.execute("PRAGMA integrity_check").fetchone()
                    if not chk or str(chk[0]).lower() != "ok":
                        raise ValueError(f"latest head failed SQLite integrity_check: {chk}")
                finally:
                    conn.close()
        except sl.SqliteLaneError:
            raise
        except Exception as e:
            raise sl.SqliteLaneError(f"SQLite lane GC refused: {e}", exit_code=5, reason="gc_unsafe_head") from e

    plan: List[str] = []
    for g in doomed:
        base = base_of(g)
        # Base first: restore skips generations without a base, so interrupted GC cannot
        # restore an incomplete retained-looking generation.
        if base:
            plan.append(base)
        plan.extend(sorted(k for k in gens[g] if k != base))

    result["kept_generations"] = [label(g) for g in sorted(keep) if g in gens]
    result["candidate_generations"] = [label(g) for g in doomed]
    result["candidate_objects"] = len(plan)
    if dry_run:
        return result

    for k in plan:
        try:
            fence()
            st, _, _ = client.request("DELETE", k)
            if st not in (200, 202, 204, 404):
                raise sl.SqliteLaneError(f"S3 DELETE failed for {k}: HTTP {st}", exit_code=5, reason="gc_delete_failed")
            result["deleted_objects"] += 1
        except sl.SqliteLaneError as e:
            raise sl.SqliteLaneError(
                f"{e} (GC stopped after deleting {result['deleted_objects']} objects)",
                exit_code=e.exit_code, reason=e.reason,
            ) from e
        except sl.s3_epoch.S3EpochError as e:
            raise sl.SqliteLaneError(
                f"{e} (GC stopped after deleting {result['deleted_objects']} objects)",
                exit_code=e.exit_code, reason="s3_error",
            ) from e
    return result

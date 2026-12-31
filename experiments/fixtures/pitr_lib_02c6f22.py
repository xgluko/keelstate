#!/usr/bin/env python3
"""Keelstate Point-in-Time Recovery (PITR) library.

Implements a ZFS-inspired single-key CAS-fenced Uberblock Ring backed by
immutable, zlib-compressed, AES-256-GCM encrypted CoW delta packfiles (.kpack).

Zero dependency on ZeroFS checkpoints (keeps active_checkpoints == 0 so ZeroFS
v2.3.7 segment deletion and repacking remain 100% unblocked).
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import stat
import struct
import tempfile
import time
import xml.etree.ElementTree as ET
import zlib
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

# ---------------- Constants & Exceptions ----------------

SCHEMA_VERSION = 1
KPACK_MAGIC = b"KPCK\x01"
KPACK_END = b"KEND"
COMP_ZLIB = 1
FLAG_ENCRYPTED_AES256GCM = 1
TRAILER_FMT = ">QQQI12s4s"
TRAILER_SIZE = struct.calcsize(TRAILER_FMT)  # 40 bytes
CHUNK_HDR_FMT = ">II32s"
CHUNK_HDR_SIZE = struct.calcsize(CHUNK_HDR_FMT)  # 40 bytes
NONCE_SIZE = 12
DEFAULT_CHUNK_SIZE = 65536  # 64 KiB for non-SQLite files
SQLITE_MAGIC = b"SQLite format 3\x00"
DEFAULT_MAX_RING_ENTRIES = 512

DEFAULT_EXCLUDE_DIRS = frozenset({
    "__pycache__",
    ".venv",
    "node_modules",
    ".grail-rollback",
})
DEFAULT_EXCLUDE_EXTS = frozenset({".tmp", ".pyc"})
DEFAULT_EXCLUDE_NAMES = frozenset({".DS_Store"})


class PitrError(RuntimeError):
    exit_code: int = 1


class SelectorError(PitrError):
    exit_code: int = 2


class VerificationError(PitrError):
    exit_code: int = 3


class EpochFencedError(PitrError):
    exit_code: int = 4


class RingConflictError(PitrError):
    exit_code: int = 4


class GCAbortError(PitrError):
    exit_code: int = 5


# ---------------- Utilities ----------------

def now_utc() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def format_rfc3339(dt: Optional[datetime.datetime] = None) -> str:
    d = dt or now_utc()
    return d.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_rfc3339(s: str) -> datetime.datetime:
    s = s.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def parse_duration_secs(spec: str) -> float:
    m = re.fullmatch(r"([+-]?)(\d+(?:\.\d+)?)([smhdw])", spec.strip().lower())
    if not m:
        raise SelectorError(f"Invalid duration: {spec!r}")
    sign = -1.0 if m.group(1) == "-" else 1.0
    val = float(m.group(2))
    unit = m.group(3)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]
    return sign * val * mult


def canonical_json_bytes(obj: Dict[str, Any], omit_sha256: bool = True) -> bytes:
    if omit_sha256 and "sha256" in obj:
        obj = {k: v for k, v in obj.items() if k != "sha256"}
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def compute_canonical_sha256(obj: Dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json_bytes(obj, omit_sha256=True)).hexdigest()


def verify_canonical_sha256(obj: Dict[str, Any]) -> bool:
    expected = obj.get("sha256")
    if not isinstance(expected, str) or len(expected) != 64:
        return False
    return hmac.compare_digest(expected, compute_canonical_sha256(obj))


def derive_pitr_key(master_key: str, dataset: str) -> bytes:
    """Derive 32-byte AES-256-GCM key per dataset from GRAIL_MASTER_KEY."""
    return hmac.new(
        master_key.encode("utf-8"),
        f"keelstate-pitr-v1:{dataset}".encode("utf-8"),
        hashlib.sha256,
    ).digest()


def compute_merkle_root(file_entries: List[Dict[str, Any]]) -> str:
    """Canonical SHA-256 Merkle root over sorted (path, mode, file_sha256)."""
    leaves: List[bytes] = []
    for fe in sorted(file_entries, key=lambda x: x["path"]):
        leaf_in = (
            b"F\x00"
            + fe["path"].encode("utf-8")
            + b"\x00"
            + str(int(fe["mode"]) & 0o777).encode("ascii")
            + b"\x00"
            + fe["sha256"].encode("ascii")
        )
        leaves.append(hashlib.sha256(leaf_in).hexdigest().encode("ascii"))
    return hashlib.sha256(b"T\x00" + b"\n".join(leaves)).hexdigest()


def _encrypt_blob(key: bytes, plaintext: bytes, aad: bytes) -> bytes:
    nonce = os.urandom(NONCE_SIZE)
    ct = AESGCM(key).encrypt(nonce, plaintext, aad)
    return nonce + ct


def _decrypt_blob(key: bytes, blob: bytes, aad: bytes) -> bytes:
    if len(blob) < NONCE_SIZE + 16:
        raise VerificationError("Encrypted blob truncated")
    nonce, ct = blob[:NONCE_SIZE], blob[NONCE_SIZE:]
    try:
        return AESGCM(key).decrypt(nonce, ct, aad)
    except Exception as e:
        raise VerificationError(f"AES-256-GCM authentication failed: {e}") from e


# ---------------- Metered S3 Adapter ----------------

class MeteredS3:
    """Thin wrapper over s3_epoch.S3Client adding Range-GET, paginated list-with-meta, and op metering."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.class_a = 0
        self.class_b = 0
        self.deletes = 0
        self.bytes_up = 0
        self.bytes_down = 0

    def reset_metrics(self) -> None:
        self.class_a = self.class_b = self.deletes = self.bytes_up = self.bytes_down = 0

    def metrics(self) -> Dict[str, int]:
        return {
            "class_a": self.class_a,
            "class_b": self.class_b,
            "deletes": self.deletes,
            "bytes_up": self.bytes_up,
            "bytes_down": self.bytes_down,
        }

    def get(self, key: str, byte_range: Optional[Tuple[int, int]] = None) -> Tuple[int, Optional[str], bytes]:
        headers = {}
        if byte_range is not None:
            headers["Range"] = f"bytes={byte_range[0]}-{byte_range[1]}"
        self.class_b += 1
        st, etag, data = self.client.request("GET", key, extra_headers=headers or None)
        self.bytes_down += len(data)
        return st, etag, data

    def put(
        self,
        key: str,
        body: bytes,
        if_match: Optional[str] = None,
        if_none_match: Optional[str] = None,
        content_type: str = "application/octet-stream",
    ) -> Tuple[int, Optional[str], bytes]:
        headers = {"Content-Type": content_type}
        if if_match is not None:
            headers["If-Match"] = if_match
        if if_none_match is not None:
            headers["If-None-Match"] = if_none_match
        self.class_a += 1
        self.bytes_up += len(body)
        return self.client.request("PUT", key, body=body, extra_headers=headers)

    def delete(self, key: str) -> int:
        self.deletes += 1
        st, _, _ = self.client.request("DELETE", key)
        return st

    def list_objects_meta(self, prefix: str) -> List[Dict[str, Any]]:
        """Paginated ListObjectsV2 returning [{key, size, last_modified, etag}]."""
        results: List[Dict[str, Any]] = []
        token: Optional[str] = None
        while True:
            q: Dict[str, str] = {"list-type": "2", "prefix": prefix.lstrip("/"), "max-keys": "1000"}
            if token:
                q["continuation-token"] = token
            self.class_a += 1
            st, _, body = self.client.request("GET", "", query=q)
            self.bytes_down += len(body)
            if not (200 <= st < 300):
                raise PitrError(f"ListObjectsV2 failed (HTTP {st}): {body.decode(errors='replace')[:200]}")
            root = ET.fromstring(body)
            ns = ""
            if root.tag.startswith("{"):
                ns = root.tag.split("}")[0] + "}"
            for item in root.findall(f"{ns}Contents"):
                k_el = item.find(f"{ns}Key")
                s_el = item.find(f"{ns}Size")
                lm_el = item.find(f"{ns}LastModified")
                et_el = item.find(f"{ns}ETag")
                if k_el is not None and k_el.text:
                    lm = parse_rfc3339(lm_el.text) if (lm_el is not None and lm_el.text) else now_utc()
                    results.append({
                        "key": k_el.text,
                        "size": int(s_el.text) if (s_el is not None and s_el.text) else 0,
                        "last_modified": lm,
                        "etag": et_el.text if et_el is not None else None,
                    })
            trunc = root.find(f"{ns}IsTruncated")
            if trunc is not None and (trunc.text or "").lower() == "true":
                nxt = root.find(f"{ns}NextContinuationToken")
                token = nxt.text if nxt is not None else None
                if not token:
                    break
            else:
                break
        return results


# ---------------- SQLite Detection & Safe Backup ----------------

def is_sqlite_file(path: str) -> bool:
    try:
        with open(path, "rb") as f:
            return f.read(16) == SQLITE_MAGIC
    except OSError:
        return False


def backup_and_check_sqlite(src_path: str, tmp_dir: str, rel_path: str) -> Tuple[str, Dict[str, Any]]:
    """Create a WAL-free atomic backup of a SQLite database and verify integrity."""
    safe_name = hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16] + ".sqlite"
    dst_path = os.path.join(tmp_dir, safe_name)
    src_conn = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=30.0)
    dst_conn = sqlite3.connect(dst_path)
    try:
        src_conn.backup(dst_conn)
        dst_conn.commit()
        cur = dst_conn.cursor()
        page_size = int(cur.execute("PRAGMA page_size").fetchone()[0])
        page_count = int(cur.execute("PRAGMA page_count").fetchone()[0])
        chk = cur.execute("PRAGMA quick_check").fetchone()[0]
        if str(chk).lower() != "ok":
            raise VerificationError(f"SQLite quick_check failed for {rel_path}: {chk}")
    finally:
        dst_conn.close()
        src_conn.close()
    return dst_path, {
        "path_sha256": hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16],
        "method": "sqlite3_backup",
        "check_mode": "quick_check",
        "status": "ok",
        "page_size": page_size,
        "pages_total": page_count,
        "pages_changed": 0,  # filled during chunking
    }


def verify_restored_sqlite(path: str) -> Tuple[bool, str]:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        res = conn.execute("PRAGMA integrity_check").fetchone()[0]
        ok = str(res).lower() == "ok"
        return ok, str(res)
    finally:
        conn.close()


# ---------------- .kpack Reader / Writer ----------------

def encode_manifest(key: bytes, manifest: Dict[str, Any]) -> bytes:
    raw = canonical_json_bytes(manifest, omit_sha256=False)
    comp = zlib.compress(raw, level=6)
    return _encrypt_blob(key, comp, b"KPCK-MANIFEST-V1")


def decode_manifest(key: bytes, blob: bytes) -> Dict[str, Any]:
    comp = _decrypt_blob(key, blob, b"KPCK-MANIFEST-V1")
    raw = zlib.decompress(comp)
    return json.loads(raw.decode("utf-8"))


def build_kpack(
    key: bytes,
    new_chunks: List[Tuple[str, bytes]],  # [(chunk_sha256_hex, raw_bytes)]
    manifest: Dict[str, Any],
    uberblock_builder: Callable[[int, int, int], Dict[str, Any]],
) -> Tuple[bytes, Dict[str, Any], Dict[str, Tuple[int, int, int]]]:
    """Assemble an encrypted .kpack binary blob.

    Returns (pack_bytes, finalized_uberblock, chunk_loc_map) where
    chunk_loc_map[sha256_hex] = (offset_in_pack, raw_len, payload_len).
    """
    buf = bytearray()
    buf.extend(KPACK_MAGIC)
    buf.extend(struct.pack(">BH", COMP_ZLIB, FLAG_ENCRYPTED_AES256GCM))

    chunk_locs: Dict[str, Tuple[int, int, int]] = {}
    for ch_sha, raw in new_chunks:
        off = len(buf)
        comp = zlib.compress(raw, level=6)
        enc = _encrypt_blob(key, comp, bytes.fromhex(ch_sha))
        buf.extend(struct.pack(CHUNK_HDR_FMT, len(raw), len(enc), bytes.fromhex(ch_sha)))
        buf.extend(enc)
        chunk_locs[ch_sha] = (off, len(raw), len(enc))

    # Populate chunk offsets in manifest for chunks stored in this pack (pack_idx == current_pack_idx)
    cur_idx = len(manifest["referenced_packs"]) - 1
    for fe in manifest["files"]:
        for c in fe["chunks"]:
            if c[1] == cur_idx and c[2] < 0:
                off, rlen, plen = chunk_locs[c[0]]
                c[2] = off
                c[3] = rlen
                c[4] = plen

    manifest_off = len(buf)
    enc_manifest = encode_manifest(key, manifest)
    manifest_len = len(enc_manifest)
    buf.extend(enc_manifest)

    uber_off = len(buf)
    # delta_bytes = total pack size (computed after uberblock + trailer)
    ub = uberblock_builder(manifest_off, manifest_len, 0)
    ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    # Re-finalize delta_bytes accurately (fixed width not needed; recompute once)
    total_est = uber_off + len(ub_bytes) + TRAILER_SIZE
    ub = uberblock_builder(manifest_off, manifest_len, total_est)
    ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    if uber_off + len(ub_bytes) + TRAILER_SIZE != total_est:
        ub = uberblock_builder(manifest_off, manifest_len, uber_off + len(ub_bytes) + TRAILER_SIZE)
        ub_bytes = canonical_json_bytes(ub, omit_sha256=False)
    uber_len = len(ub_bytes)
    buf.extend(ub_bytes)

    digest12 = hashlib.sha256(bytes(buf)).digest()[:12]
    buf.extend(struct.pack(TRAILER_FMT, manifest_off, manifest_len, uber_off, uber_len, digest12, KPACK_END))
    return bytes(buf), ub, chunk_locs


def parse_kpack_trailer(tail_bytes: bytes) -> Tuple[int, int, int, int, bytes]:
    if len(tail_bytes) < TRAILER_SIZE:
        raise VerificationError("Pack trailer truncated")
    t = tail_bytes[-TRAILER_SIZE:]
    m_off, m_len, u_off, u_len, dig12, magic = struct.unpack(TRAILER_FMT, t)
    if magic != KPACK_END:
        raise VerificationError(f"Bad pack trailer magic: {magic!r}")
    return m_off, m_len, u_off, u_len, dig12


def read_chunk_from_pack_bytes(key: bytes, pack_bytes: bytes, offset: int, expected_sha256: str) -> bytes:
    if offset + CHUNK_HDR_SIZE > len(pack_bytes):
        raise VerificationError(f"Chunk offset {offset} out of bounds")
    raw_len, payload_len, sha_bytes = struct.unpack_from(CHUNK_HDR_FMT, pack_bytes, offset)
    if sha_bytes.hex() != expected_sha256:
        raise VerificationError(f"Chunk header hash mismatch at offset {offset}")
    enc_start = offset + CHUNK_HDR_SIZE
    enc_end = enc_start + payload_len
    if enc_end > len(pack_bytes):
        raise VerificationError(f"Chunk payload truncated at offset {offset}")
    comp = _decrypt_blob(key, pack_bytes[enc_start:enc_end], sha_bytes)
    raw = zlib.decompress(comp)
    if len(raw) != raw_len or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise VerificationError(f"Chunk SHA-256 verification failed for {expected_sha256[:12]}")
    return raw


# ---------------- Main PITR Engine ----------------

class PitrStore:
    """Keelstate Uberblock Ring + Encrypted CAS Packfile PITR engine."""

    def __init__(
        self,
        s3: MeteredS3,
        base_prefix: str,
        dataset: str,
        master_key: str,
        host_id: str,
        epoch_store: Optional[Any] = None,
    ) -> None:
        self.s3 = s3
        self.base_prefix = base_prefix.strip("/")
        self.dataset = dataset
        self.key = derive_pitr_key(master_key, dataset)
        self.host_id = host_id
        self.epoch_store = epoch_store

    def ring_key(self) -> str:
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/ring.json"

    def packs_prefix(self) -> str:
        p = f"{self.base_prefix}/" if self.base_prefix else ""
        return f"{p}pitr/{self.dataset}/packs/"

    def pack_key(self, gen_id: str, txg: int, merkle_root: str) -> str:
        return f"{self.packs_prefix()}{gen_id}/{txg:08x}-{merkle_root[:8]}.kpack"

    # ---- Epoch Fencing ----

    def _verify_epoch_lease(self, expected_epoch: Optional[int]) -> int:
        """Verify caller holds the active epoch lease if epoch_store is configured."""
        if self.epoch_store is None:
            return int(expected_epoch or 1)
        owner, _ = self.epoch_store.get_owner(self.dataset)
        if owner is None:
            if expected_epoch is not None and expected_epoch > 0:
                raise EpochFencedError(f"No owner lease in R2 for {self.dataset}; expected epoch {expected_epoch}")
            return 1
        cur_epoch = int(owner.get("epoch", 0))
        cur_owner = str(owner.get("owner", ""))
        if expected_epoch is not None and cur_epoch != expected_epoch:
            raise EpochFencedError(
                f"Epoch fenced for {self.dataset}: local epoch={expected_epoch}, remote epoch={cur_epoch} (owner={cur_owner})"
            )
        if cur_owner and cur_owner != self.host_id:
            raise EpochFencedError(
                f"Host fenced for {self.dataset}: local host={self.host_id}, remote owner={cur_owner} (epoch={cur_epoch})"
            )
        return cur_epoch

    # ---- Ring Read / CAS Write ----

    def read_ring(self, verify: bool = True) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[str]]:
        """Read ring.json (1 Class B GET). Returns (ring_dict, etag, warnings)."""
        st, etag, data = self.s3.get(self.ring_key())
        if st == 404:
            return None, None, []
        if not (200 <= st < 300):
            raise PitrError(f"Failed to read ring.json (HTTP {st}): {data.decode(errors='replace')[:200]}")
        ring = json.loads(data.decode("utf-8"))
        warnings: List[str] = []
        if verify and not verify_canonical_sha256(ring):
            warnings.append("ring.json envelope sha256 mismatch")
        return ring, etag, warnings

    def _valid_entries(self, ring: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[str]]:
        """Return valid Uberblocks (ascending by txg), skipping any corrupt entries with warnings."""
        valid: List[Dict[str, Any]] = []
        warnings: List[str] = []
        for entry in ring.get("entries", []):
            if verify_canonical_sha256(entry):
                valid.append(entry)
            else:
                warnings.append(f"Corrupt Uberblock skipped: txg={entry.get('txg')}")
        valid.sort(key=lambda e: int(e["txg"]))
        return valid, warnings

    def _assert_ring_epoch_monotonic(self, prev_ring: Optional[Dict[str, Any]], epoch: int) -> None:
        if prev_ring is not None:
            ring_ep = int(prev_ring.get("head_epoch", 0) or 0)
            if ring_ep > epoch:
                raise EpochFencedError(
                    f"Ring epoch regression blocked for {self.dataset}: local epoch={epoch} < ring head_epoch={ring_ep}"
                )

    def _put_ring_cas(self, ring: Dict[str, Any], prev_etag: Optional[str]) -> str:
        # Re-verify authoritative owner.json lease immediately before CAS commit to close upload-time TOCTOU
        if self.epoch_store is not None:
            self._verify_epoch_lease(int(ring.get("head_epoch", 0) or 0))
        ring["sha256"] = compute_canonical_sha256(ring)
        body = canonical_json_bytes(ring, omit_sha256=False)
        if prev_etag is None:
            st, new_etag, err = self.s3.put(
                self.ring_key(), body, if_none_match="*", content_type="application/json"
            )
        else:
            st, new_etag, err = self.s3.put(
                self.ring_key(), body, if_match=prev_etag, content_type="application/json"
            )
        if st == 412:
            raise RingConflictError(f"CAS conflict (HTTP 412) updating {self.ring_key()}")
        if not (200 <= st < 300):
            raise PitrError(f"Failed to PUT ring.json (HTTP {st}): {err.decode(errors='replace')[:200]}")
        return new_etag or ""

    # ---- Selector Resolution (--at) ----

    def resolve_selector(self, ring: Dict[str, Any], selector: str) -> Tuple[Dict[str, Any], List[str]]:
        entries, warnings = self._valid_entries(ring)
        if not entries:
            raise SelectorError("No valid Uberblocks found in ring")
        sel = selector.strip()
        if sel in ("latest", "head"):
            return entries[-1], warnings

        # TXG selector: "txg:42" or bare integer "42"
        m_txg = re.fullmatch(r"(?:txg:)?(\d+)", sel, re.IGNORECASE)
        if m_txg:
            want = int(m_txg.group(1))
            for e in entries:
                if int(e["txg"]) == want:
                    return e, warnings
            raise SelectorError(f"TXG {want} not found in ring")

        # Hash selector: "root:<hex>" or "sha256:<hex>"
        m_hash = re.fullmatch(r"(?:root|sha256):([0-9a-fA-F]{8,64})", sel, re.IGNORECASE)
        if m_hash:
            pfx = m_hash.group(1).lower()
            matches = [
                e for e in entries
                if e.get("merkle_root", "").lower().startswith(pfx)
                or e.get("sha256", "").lower().startswith(pfx)
            ]
            if len(matches) == 1:
                return matches[0], warnings
            if len(matches) > 1:
                raise SelectorError(f"Ambiguous hash prefix {pfx!r} matched {len(matches)} Uberblocks")
            raise SelectorError(f"No Uberblock matching hash prefix {pfx!r}")

        # Time selector: relative ("-30m", "-6h", "-3d") or RFC3339
        if re.fullmatch(r"-\d+(?:\.\d+)?[smhdw]", sel.lower()):
            delta = parse_duration_secs(sel)
            target_dt = now_utc() + datetime.timedelta(seconds=delta)
        else:
            try:
                target_dt = parse_rfc3339(sel)
            except Exception as e:
                raise SelectorError(f"Unrecognized --at selector {selector!r}: {e}") from e

        # PITR floor: latest valid Uberblock with timestamp <= target_dt
        cand: Optional[Dict[str, Any]] = None
        for e in entries:
            edt = parse_rfc3339(e["timestamp"])
            if edt <= target_dt:
                cand = e
        if cand is None:
            raise SelectorError(f"No Uberblock at or before {format_rfc3339(target_dt)}")
        return cand, warnings

    # ---- Manifest Fetch (Range-GET) ----

    def fetch_manifest(self, ub: Dict[str, Any]) -> Dict[str, Any]:
        cr = ub.get("cas_root")
        if ub.get("backend") != "cas_pack" or not cr:
            raise PitrError(f"Unsupported backend in TXG {ub.get('txg')}: {ub.get('backend')}")
        off = int(cr["manifest_offset"])
        length = int(cr["manifest_length"])
        st, _, data = self.s3.get(cr["pack_key"], byte_range=(off, off + length - 1))
        if st not in (200, 206):
            raise VerificationError(f"Failed to Range-GET manifest from {cr['pack_key']} (HTTP {st})")
        if st == 200 and len(data) > length:
            data = data[off : off + length]
        if len(data) != length:
            raise VerificationError(f"Manifest length mismatch: got {len(data)}, expected {length}")
        return decode_manifest(self.key, data)

    # ---- Workspace Scanner & Snapshot ----

    def _scan_workspace(self, source_dir: str, excludes: Optional[Set[str]] = None) -> List[Tuple[str, str, int, int, int]]:
        """Walk source_dir returning sorted [(rel_posix, abs_path, mode, mtime_ns, size)]."""
        ex_dirs = set(DEFAULT_EXCLUDE_DIRS)
        if excludes:
            ex_dirs.update(excludes)
        found: List[Tuple[str, str, int, int, int]] = []
        src_root = os.path.abspath(source_dir)
        for dirpath, dirnames, filenames in os.walk(src_root, followlinks=False):
            # Never exclude .git; filter only excluded dirs
            dirnames[:] = sorted(d for d in dirnames if d not in ex_dirs)
            for fn in sorted(filenames):
                if fn in DEFAULT_EXCLUDE_NAMES:
                    continue
                _, ext = os.path.splitext(fn)
                if ext in DEFAULT_EXCLUDE_EXTS:
                    continue
                ap = os.path.join(dirpath, fn)
                try:
                    st = os.lstat(ap)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                rel = os.path.relpath(ap, src_root).replace(os.sep, "/")
                found.append((rel, ap, st.st_mode & 0o777, st.st_mtime_ns, st.st_size))
        found.sort(key=lambda x: x[0])
        return found

    def snapshot(
        self,
        source_dir: str,
        tier: str = "hot",
        full: bool = False,
        force: bool = False,
        expected_epoch: Optional[int] = None,
        timestamp_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create a new CoW snapshot of source_dir and commit to ring.json via CAS."""
        epoch = self._verify_epoch_lease(expected_epoch)
        ring, prev_etag, _ = self.read_ring(verify=True)
        self._assert_ring_epoch_monotonic(ring, epoch)

        prev_ub: Optional[Dict[str, Any]] = None
        prev_manifest: Optional[Dict[str, Any]] = None
        prev_chunk_index: Dict[str, Tuple[str, int, int, int]] = {}  # sha -> (pack_key, off, raw_len, payload_len)

        if ring is not None:
            valid, _ = self._valid_entries(ring)
            if valid:
                prev_ub = valid[-1]

        next_txg = (int(prev_ub["txg"]) + 1) if prev_ub else 1
        parent_txg = int(prev_ub["txg"]) if prev_ub else 0

        if full or prev_ub is None:
            gen_id = f"gen-{now_utc().strftime('%Y%m%d')}-{next_txg:04d}"
            base_txg = next_txg
        else:
            gen_id = prev_ub["cas_root"]["generation_id"]
            base_txg = int(prev_ub["cas_root"]["base_txg"])
            # Fetch previous manifest (1 Range-GET) to build active generation chunk index
            prev_manifest = self.fetch_manifest(prev_ub)
            prev_packs = prev_manifest.get("referenced_packs", [])
            for fe in prev_manifest.get("files", []):
                for ch_sha, p_idx, off, rlen, plen in fe.get("chunks", []):
                    if ch_sha not in prev_chunk_index and 0 <= p_idx < len(prev_packs):
                        prev_chunk_index[ch_sha] = (prev_packs[p_idx], off, rlen, plen)

        raw_files = self._scan_workspace(source_dir)
        tmp_dir = tempfile.mkdtemp(prefix="keelstate-snap-")
        try:
            # First pass: detect SQLite DBs so we skip their raw -wal/-shm sidecars
            sqlite_rels: Set[str] = set()
            for rel, ap, _, _, _ in raw_files:
                if is_sqlite_file(ap):
                    sqlite_rels.add(rel)

            sidecar_skip: Set[str] = set()
            for sr in sqlite_rels:
                sidecar_skip.add(sr + "-wal")
                sidecar_skip.add(sr + "-shm")

            # Build file chunks & manifest
            referenced_packs: List[str] = []
            pack_to_idx: Dict[str, int] = {}

            def get_pack_idx(pk: str) -> int:
                if pk not in pack_to_idx:
                    pack_to_idx[pk] = len(referenced_packs)
                    referenced_packs.append(pk)
                return pack_to_idx[pk]

            new_chunks_map: Dict[str, bytes] = {}
            new_chunks_order: List[Tuple[str, bytes]] = []
            manifest_files: List[Dict[str, Any]] = []
            sqlite_checks: List[Dict[str, Any]] = []
            total_bytes = 0
            reused_chunks = 0
            new_chunk_refs = 0

            # Placeholder for current pack key (finalized once merkle_root is known)
            CURRENT_PACK_SENTINEL = "__CURRENT_PACK__"

            for rel, ap, mode, mtime_ns, _ in raw_files:
                if rel in sidecar_skip:
                    continue
                is_db = rel in sqlite_rels
                if is_db:
                    read_path, chk = backup_and_check_sqlite(ap, tmp_dir, rel)
                    chunk_sz = int(chk["page_size"]) or 4096
                else:
                    read_path = ap
                    chk = None
                    chunk_sz = DEFAULT_CHUNK_SIZE

                f_hasher = hashlib.sha256()
                f_chunks: List[List[Any]] = []
                f_size = 0
                pages_changed = 0

                with open(read_path, "rb") as f:
                    while True:
                        blk = f.read(chunk_sz)
                        if not blk:
                            break
                        f_size += len(blk)
                        f_hasher.update(blk)
                        ch_sha = hashlib.sha256(blk).hexdigest()
                        if ch_sha in prev_chunk_index:
                            pk, off, rlen, plen = prev_chunk_index[ch_sha]
                            f_chunks.append([ch_sha, get_pack_idx(pk), off, rlen, plen])
                            reused_chunks += 1
                        else:
                            if ch_sha not in new_chunks_map:
                                new_chunks_map[ch_sha] = blk
                                new_chunks_order.append((ch_sha, blk))
                            # Pack idx will be rewritten to cur_idx below
                            f_chunks.append([ch_sha, -1, -1, len(blk), 0])
                            new_chunk_refs += 1
                            if is_db:
                                pages_changed += 1

                if chk is not None:
                    chk["pages_changed"] = pages_changed
                    sqlite_checks.append(chk)

                total_bytes += f_size
                manifest_files.append({
                    "path": rel,
                    "mode": mode,
                    "mtime_ns": mtime_ns,
                    "size": f_size,
                    "sha256": f_hasher.hexdigest(),
                    "sqlite": is_db,
                    "chunks": f_chunks,
                })

            merkle_root = compute_merkle_root(manifest_files)

            # Zero-delta suppression
            if prev_ub is not None and not full and not force and prev_ub.get("merkle_root") == merkle_root:
                return {
                    "skipped": True,
                    "reason": "unchanged",
                    "txg": int(prev_ub["txg"]),
                    "merkle_root": merkle_root,
                    "metrics": self.s3.metrics(),
                }

            cur_pack_key = self.pack_key(gen_id, next_txg, merkle_root)
            cur_idx = get_pack_idx(cur_pack_key)
            for fe in manifest_files:
                for c in fe["chunks"]:
                    if c[1] == -1:
                        c[1] = cur_idx

            manifest = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "txg": next_txg,
                "generation_id": gen_id,
                "merkle_root": merkle_root,
                "referenced_packs": referenced_packs,
                "files": manifest_files,
            }

            ts = timestamp_override or format_rfc3339()

            def build_ub(m_off: int, m_len: int, d_bytes: int) -> Dict[str, Any]:
                ub: Dict[str, Any] = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "txg": next_txg,
                    "epoch": epoch,
                    "timestamp": ts,
                    "parent_txg": parent_txg,
                    "merkle_root": merkle_root,
                    "backend": "cas_pack",
                    "cas_root": {
                        "generation_id": gen_id,
                        "base_txg": base_txg,
                        "pack_key": cur_pack_key,
                        "manifest_offset": m_off,
                        "manifest_length": m_len,
                        "compression": "zlib",
                        "encryption": "aes-256-gcm",
                        "delta_bytes": d_bytes,
                        "new_chunks": len(new_chunks_order),
                        "reused_chunks": reused_chunks,
                        "pack_count": len(referenced_packs),
                        "restored_from_txg": None,
                    },
                    "checkpoint_ref": None,
                    "sqlite_checks": sqlite_checks,
                    "file_count": len(manifest_files),
                    "total_bytes": total_bytes,
                    "tier": tier,
                    "host_id": self.host_id,
                }
                ub["sha256"] = compute_canonical_sha256(ub)
                return ub

            pack_bytes, ub, _ = build_kpack(self.key, new_chunks_order, manifest, build_ub)

            # 1. PUT immutable .kpack (Class A #1)
            st, _, err = self.s3.put(cur_pack_key, pack_bytes, if_none_match="*")
            if st == 412:
                # Identical pack already exists (idempotent retry); continue to CAS ring
                pass
            elif not (200 <= st < 300):
                raise PitrError(f"Failed to PUT pack {cur_pack_key} (HTTP {st}): {err.decode(errors='replace')[:200]}")

            # 2. CAS PUT ring.json (Class A #2)
            entries = list(ring["entries"]) if ring else []
            entries.append(ub)
            max_entries = int(ring.get("max_entries", DEFAULT_MAX_RING_ENTRIES)) if ring else DEFAULT_MAX_RING_ENTRIES
            if len(entries) > max_entries:
                entries = entries[-max_entries:]

            new_ring = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "head_txg": next_txg,
                "head_epoch": epoch,
                "active_generation": gen_id,
                "updated_at": ts,
                "max_entries": max_entries,
                "entries": entries,
            }
            self._put_ring_cas(new_ring, prev_etag)
            return {
                "skipped": False,
                "uberblock": ub,
                "metrics": self.s3.metrics(),
            }
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    # ---- History List & Show ----

    def list_history(
        self,
        tier: Optional[str] = None,
        since: Optional[str] = None,
        limit: Optional[int] = None,
        verify: bool = True,
    ) -> Dict[str, Any]:
        ring, _, warnings = self.read_ring(verify=verify)
        if ring is None:
            return {"dataset": self.dataset, "entries": [], "warnings": warnings, "metrics": self.s3.metrics()}
        entries, e_warns = self._valid_entries(ring) if verify else (list(ring.get("entries", [])), [])
        warnings.extend(e_warns)
        if tier:
            entries = [e for e in entries if e.get("tier") == tier]
        if since:
            if re.fullmatch(r"-?\d+(?:\.\d+)?[smhdw]", since.strip().lower()):
                secs = abs(parse_duration_secs(since))
                cutoff = now_utc() - datetime.timedelta(seconds=secs)
            else:
                cutoff = parse_rfc3339(since)
            entries = [e for e in entries if parse_rfc3339(e["timestamp"]) >= cutoff]
        if limit is not None and limit > 0:
            entries = entries[-limit:]
        return {
            "dataset": self.dataset,
            "head_txg": ring.get("head_txg"),
            "head_epoch": ring.get("head_epoch"),
            "active_generation": ring.get("active_generation"),
            "entries": entries,
            "warnings": warnings,
            "metrics": self.s3.metrics(),
        }

    def show_snapshot(
        self,
        selector: str,
        include_files: bool = False,
        diff_prev: bool = False,
        verify_chunks: bool = False,
    ) -> Dict[str, Any]:
        ring, _, warnings = self.read_ring(verify=True)
        if ring is None:
            raise SelectorError(f"No PITR ring found for {self.dataset}")
        ub, s_warns = self.resolve_selector(ring, selector)
        warnings.extend(s_warns)
        out: Dict[str, Any] = {"uberblock": ub, "warnings": warnings}
        manifest: Optional[Dict[str, Any]] = None
        if include_files or diff_prev or verify_chunks:
            manifest = self.fetch_manifest(ub)
            if include_files:
                out["files"] = [
                    {"path": f["path"], "size": f["size"], "sha256": f["sha256"], "sqlite": f.get("sqlite", False)}
                    for f in manifest["files"]
                ]
        if diff_prev and manifest is not None:
            entries, _ = self._valid_entries(ring)
            prev_ub = next((e for e in entries if int(e["txg"]) == int(ub["parent_txg"])), None)
            if prev_ub is not None:
                prev_m = self.fetch_manifest(prev_ub)
                old_map = {f["path"]: f["sha256"] for f in prev_m["files"]}
                new_map = {f["path"]: f["sha256"] for f in manifest["files"]}
                out["diff_prev"] = {
                    "parent_txg": prev_ub["txg"],
                    "added": sorted(set(new_map) - set(old_map)),
                    "removed": sorted(set(old_map) - set(new_map)),
                    "modified": sorted(p for p in (set(new_map) & set(old_map)) if new_map[p] != old_map[p]),
                }
            else:
                out["diff_prev"] = None
        if verify_chunks and manifest is not None:
            pack_cache: Dict[str, bytes] = {}
            packs = manifest["referenced_packs"]
            verified_chunks = 0
            for fe in manifest["files"]:
                h = hashlib.sha256()
                for ch_sha, p_idx, off, rlen, plen in fe["chunks"]:
                    pk = packs[p_idx]
                    if pk not in pack_cache:
                        st, _, pb = self.s3.get(pk)
                        if not (200 <= st < 300):
                            raise VerificationError(f"Missing pack {pk} (HTTP {st})")
                        pack_cache[pk] = pb
                    raw = read_chunk_from_pack_bytes(self.key, pack_cache[pk], off, ch_sha)
                    h.update(raw)
                    verified_chunks += 1
                if h.hexdigest() != fe["sha256"]:
                    raise VerificationError(f"File hash mismatch on {fe['path']}")
            if compute_merkle_root(manifest["files"]) != ub["merkle_root"]:
                raise VerificationError("Merkle root mismatch during deep verify")
            out["chunk_verify"] = {"ok": True, "chunks_verified": verified_chunks, "packs_fetched": len(pack_cache)}
        out["metrics"] = self.s3.metrics()
        return out

    # ---- Restore (--to or --promote) ----

    def restore(
        self,
        selector: str,
        to_dir: Optional[str] = None,
        promote: bool = False,
        target_dir: Optional[str] = None,
        verify_only: bool = False,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
    ) -> Dict[str, Any]:
        ring, prev_etag, warnings = self.read_ring(verify=True)
        if ring is None:
            raise SelectorError(f"No PITR ring found for {self.dataset}")
        ub, s_warns = self.resolve_selector(ring, selector)
        warnings.extend(s_warns)

        if dry_run:
            return {
                "dry_run": True,
                "target_uberblock": ub,
                "mode": "promote" if promote else ("verify_only" if verify_only else "extract"),
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }

        if promote:
            epoch = self._verify_epoch_lease(expected_epoch)
            self._assert_ring_epoch_monotonic(ring, epoch)
            if not target_dir:
                raise PitrError("--promote requires --target <dir>")
        elif not verify_only and not to_dir:
            raise PitrError("restore requires --to <dir>, --verify-only, or --promote --target <dir>")

        manifest = self.fetch_manifest(ub)
        packs = manifest["referenced_packs"]
        pack_cache: Dict[str, bytes] = {}

        # Stage into temp dir for atomic rename & verification
        if verify_only:
            stage_dir = tempfile.mkdtemp(prefix="keelstate-verify-")
        else:
            dest = os.path.abspath(target_dir if promote else to_dir)  # type: ignore[arg-type]
            os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
            stage_dir = f"{dest}.partial.{os.getpid()}.{int(time.time()*1000)}"
            os.makedirs(stage_dir, exist_ok=True)

        sqlite_verified: List[Dict[str, Any]] = []
        reconstructed_entries: List[Dict[str, Any]] = []
        try:
            for fe in manifest["files"]:
                rel = fe["path"]
                # Prevent path traversal
                norm = os.path.normpath(rel)
                if norm.startswith("..") or os.path.isabs(norm):
                    raise VerificationError(f"Unsafe path in manifest: {rel!r}")
                out_path = os.path.join(stage_dir, norm)
                os.makedirs(os.path.dirname(out_path), exist_ok=True)

                h = hashlib.sha256()
                written = 0
                with open(out_path, "wb") as out_f:
                    for ch_sha, p_idx, off, rlen, plen in fe["chunks"]:
                        pk = packs[p_idx]
                        if pk not in pack_cache:
                            st, _, pb = self.s3.get(pk)
                            if not (200 <= st < 300):
                                raise VerificationError(f"Failed to GET pack {pk} (HTTP {st})")
                            pack_cache[pk] = pb
                        raw = read_chunk_from_pack_bytes(self.key, pack_cache[pk], off, ch_sha)
                        out_f.write(raw)
                        h.update(raw)
                        written += len(raw)

                actual_sha = h.hexdigest()
                if actual_sha != fe["sha256"] or written != int(fe["size"]):
                    raise VerificationError(f"Restored file verification failed for {rel}")
                os.chmod(out_path, int(fe["mode"]) & 0o777)
                if fe.get("mtime_ns"):
                    try:
                        os.utime(out_path, ns=(fe["mtime_ns"], fe["mtime_ns"]))
                    except OSError:
                        pass

                if fe.get("sqlite"):
                    ok, msg = verify_restored_sqlite(out_path)
                    if not ok:
                        raise VerificationError(f"SQLite integrity_check failed on restored {rel}: {msg}")
                    sqlite_verified.append({"path": rel, "integrity_check": msg})

                reconstructed_entries.append({
                    "path": rel,
                    "mode": fe["mode"],
                    "sha256": actual_sha,
                })

            actual_merkle = compute_merkle_root(reconstructed_entries)
            if actual_merkle != ub["merkle_root"]:
                raise VerificationError(
                    f"Merkle root mismatch after restore: got {actual_merkle}, expected {ub['merkle_root']}"
                )

            if verify_only:
                shutil.rmtree(stage_dir, ignore_errors=True)
                return {
                    "verified": True,
                    "txg": ub["txg"],
                    "merkle_root": actual_merkle,
                    "files_verified": len(reconstructed_entries),
                    "sqlite_verified": sqlite_verified,
                    "packs_fetched": len(pack_cache),
                    "warnings": warnings,
                    "metrics": self.s3.metrics(),
                }

            dest = os.path.abspath(target_dir if promote else to_dir)  # type: ignore[arg-type]
            if not promote:
                if os.path.exists(dest):
                    raise PitrError(f"Destination {dest} already exists; refusing to overwrite without --promote")
                os.rename(stage_dir, dest)
                return {
                    "restored": True,
                    "mode": "extract",
                    "to_dir": dest,
                    "txg": ub["txg"],
                    "merkle_root": actual_merkle,
                    "files_restored": len(reconstructed_entries),
                    "sqlite_verified": sqlite_verified,
                    "packs_fetched": len(pack_cache),
                    "warnings": warnings,
                    "metrics": self.s3.metrics(),
                }

            # Forward-promoting restore: swap live dir + commit new forward TXG (0 duplicate chunk uploads!)
            backup_old = f"{dest}.pre-restore.{os.getpid()}.{int(time.time()*1000)}"
            had_old = os.path.exists(dest)
            if had_old:
                os.rename(dest, backup_old)
            try:
                os.rename(stage_dir, dest)
            except Exception:
                if had_old and os.path.exists(backup_old) and not os.path.exists(dest):
                    os.rename(backup_old, dest)
                raise
            if had_old:
                shutil.rmtree(backup_old, ignore_errors=True)

            # Commit forward Uberblock reusing all existing chunks (manifest-only delta pack)
            valid, _ = self._valid_entries(ring)
            head_ub = valid[-1]
            next_txg = int(head_ub["txg"]) + 1
            gen_id = ub["cas_root"]["generation_id"]
            base_txg = int(ub["cas_root"]["base_txg"])
            fwd_pack_key = self.pack_key(gen_id, next_txg, actual_merkle)
            ts = format_rfc3339()

            fwd_manifest = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "txg": next_txg,
                "generation_id": gen_id,
                "merkle_root": actual_merkle,
                "referenced_packs": list(manifest["referenced_packs"]) + [fwd_pack_key],
                "files": manifest["files"],
            }

            def build_fwd_ub(m_off: int, m_len: int, d_bytes: int) -> Dict[str, Any]:
                new_ub: Dict[str, Any] = {
                    "schema_version": SCHEMA_VERSION,
                    "dataset": self.dataset,
                    "txg": next_txg,
                    "epoch": epoch,
                    "timestamp": ts,
                    "parent_txg": int(head_ub["txg"]),
                    "merkle_root": actual_merkle,
                    "backend": "cas_pack",
                    "cas_root": {
                        "generation_id": gen_id,
                        "base_txg": base_txg,
                        "pack_key": fwd_pack_key,
                        "manifest_offset": m_off,
                        "manifest_length": m_len,
                        "compression": "zlib",
                        "encryption": "aes-256-gcm",
                        "delta_bytes": d_bytes,
                        "new_chunks": 0,
                        "reused_chunks": sum(len(f["chunks"]) for f in manifest["files"]),
                        "pack_count": len(fwd_manifest["referenced_packs"]),
                        "restored_from_txg": int(ub["txg"]),
                    },
                    "checkpoint_ref": None,
                    "sqlite_checks": ub.get("sqlite_checks", []),
                    "file_count": len(reconstructed_entries),
                    "total_bytes": ub["total_bytes"],
                    "tier": "hot",
                    "host_id": self.host_id,
                }
                new_ub["sha256"] = compute_canonical_sha256(new_ub)
                return new_ub

            fwd_pack_bytes, fwd_ub, _ = build_kpack(self.key, [], fwd_manifest, build_fwd_ub)
            st, _, err = self.s3.put(fwd_pack_key, fwd_pack_bytes, if_none_match="*")
            if st not in (200, 201, 204, 412):
                raise PitrError(f"Failed to PUT forward-restore pack {fwd_pack_key} (HTTP {st})")

            entries = list(ring["entries"]) + [fwd_ub]
            max_entries = int(ring.get("max_entries", DEFAULT_MAX_RING_ENTRIES))
            if len(entries) > max_entries:
                entries = entries[-max_entries:]
            new_ring = {
                "schema_version": SCHEMA_VERSION,
                "dataset": self.dataset,
                "head_txg": next_txg,
                "head_epoch": epoch,
                "active_generation": gen_id,
                "updated_at": ts,
                "max_entries": max_entries,
                "entries": entries,
            }
            self._put_ring_cas(new_ring, prev_etag)

            return {
                "restored": True,
                "mode": "promote",
                "target_dir": dest,
                "restored_from_txg": ub["txg"],
                "new_head_txg": next_txg,
                "merkle_root": actual_merkle,
                "files_restored": len(reconstructed_entries),
                "sqlite_verified": sqlite_verified,
                "packs_fetched": len(pack_cache),
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }
        except Exception:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise

    # ---- GFS Prune & Fail-Closed 3-Phase Pack GC ----

    def prune(
        self,
        keep_hot: str = "24h",
        keep_daily: int = 14,
        keep_weekly: int = 4,
        grace_secs: float = 3600.0,
        pin_selector: Optional[str] = None,
        dry_run: bool = False,
        expected_epoch: Optional[int] = None,
        now_override: Optional[datetime.datetime] = None,
    ) -> Dict[str, Any]:
        """GFS retention prune + fail-closed 3-phase pack mark-and-sweep GC."""
        epoch = self._verify_epoch_lease(expected_epoch)
        ring, prev_etag, warnings = self.read_ring(verify=True)
        self._assert_ring_epoch_monotonic(ring, epoch)
        if ring is None:
            return {"pruned_txgs": [], "deleted_packs": [], "metrics": self.s3.metrics()}

        valid, e_warns = self._valid_entries(ring)
        warnings.extend(e_warns)
        if not valid:
            return {"pruned_txgs": [], "deleted_packs": [], "warnings": warnings, "metrics": self.s3.metrics()}

        now_dt = now_override or now_utc()
        hot_secs = abs(parse_duration_secs(keep_hot))
        hot_cutoff = now_dt - datetime.timedelta(seconds=hot_secs)

        keep_txgs: Set[int] = {int(valid[-1]["txg"])}  # Always keep head_txg
        if pin_selector:
            pinned, _ = self.resolve_selector(ring, pin_selector)
            keep_txgs.add(int(pinned["txg"]))

        # Hot tier: all snapshots within keep_hot
        for e in valid:
            if parse_rfc3339(e["timestamp"]) >= hot_cutoff:
                keep_txgs.add(int(e["txg"]))

        # Daily buckets: newest snapshot per calendar day (UTC), up to keep_daily
        by_day: Dict[str, Dict[str, Any]] = {}
        for e in valid:
            day_key = parse_rfc3339(e["timestamp"]).strftime("%Y-%m-%d")
            by_day[day_key] = e
        for day_key in sorted(by_day.keys(), reverse=True)[:max(0, keep_daily)]:
            keep_txgs.add(int(by_day[day_key]["txg"]))

        # Weekly buckets: newest snapshot per ISO week, up to keep_weekly
        by_week: Dict[str, Dict[str, Any]] = {}
        for e in valid:
            iso = parse_rfc3339(e["timestamp"]).isocalendar()
            wk_key = f"{iso.year}-W{iso.week:02d}"
            by_week[wk_key] = e
        for wk_key in sorted(by_week.keys(), reverse=True)[:max(0, keep_weekly)]:
            keep_txgs.add(int(by_week[wk_key]["txg"]))

        retained = [e for e in valid if int(e["txg"]) in keep_txgs]
        pruned_txgs = [int(e["txg"]) for e in valid if int(e["txg"]) not in keep_txgs]

        if dry_run:
            return {
                "dry_run": True,
                "retained_txgs": [int(e["txg"]) for e in retained],
                "pruned_txgs": pruned_txgs,
                "warnings": warnings,
                "metrics": self.s3.metrics(),
            }

        # Phase 1: Ring Unlink (CAS If-Match)
        if pruned_txgs:
            new_ring = dict(ring)
            new_ring["entries"] = retained
            new_ring["head_epoch"] = epoch
            new_ring["updated_at"] = format_rfc3339(now_dt)
            self._put_ring_cas(new_ring, prev_etag)

        # Phase 2: Fail-Closed Mark — re-read committed ring and union all referenced_packs
        committed_ring, _, _ = self.read_ring(verify=True)
        if committed_ring is None:
            raise GCAbortError("Committed ring vanished before Phase 2 mark; aborting sweep")
        committed_entries, _ = self._valid_entries(committed_ring)
        live_packs: Set[str] = set()
        for e in committed_entries:
            try:
                m = self.fetch_manifest(e)
            except Exception as exc:
                raise GCAbortError(
                    f"Fail-closed GC abort: cannot fetch/verify manifest for retained TXG {e['txg']}: {exc}"
                ) from exc
            live_packs.add(e["cas_root"]["pack_key"])
            for pk in m.get("referenced_packs", []):
                live_packs.add(pk)

        # Phase 3: Grace-Window Sweep (re-verify epoch lease before any DELETE)
        if self.epoch_store is not None:
            self._verify_epoch_lease(epoch)
        all_packs = self.s3.list_objects_meta(self.packs_prefix())
        deleted_packs: List[str] = []
        skipped_grace: List[str] = []
        for obj in all_packs:
            k = obj["key"]
            if k in live_packs:
                continue
            age = (now_dt - obj["last_modified"]).total_seconds()
            if age < grace_secs:
                skipped_grace.append(k)
                continue
            st = self.s3.delete(k)
            if 200 <= st < 300 or st == 404:
                deleted_packs.append(k)

        return {
            "dry_run": False,
            "retained_txgs": [int(e["txg"]) for e in committed_entries],
            "pruned_txgs": pruned_txgs,
            "live_pack_count": len(live_packs),
            "deleted_packs": deleted_packs,
            "skipped_grace_packs": skipped_grace,
            "warnings": warnings,
            "metrics": self.s3.metrics(),
        }

"""Read-only decoder for stock ZeroFS 2.3.7 / SlateDB 0.18 object formats.

Adapted from the local orphan-sweeper prototype. Unknown or malformed data raises
FormatError; callers must not delete anything after such an error.
"""
from __future__ import annotations

import base64
import ctypes
import ctypes.util
import importlib.metadata
import re
import struct


class FormatError(Exception):
    pass


class UnavailableError(FormatError):
    pass


def _need(cond, message):
    if not cond:
        raise FormatError(message)


def dependencies():
    message = "orphan sweeper requires cryptography>=44; install keelstate[history]"
    try:
        import cryptography
        version = getattr(cryptography, "__version__", None) or importlib.metadata.version("cryptography")
        match = re.match(r"^\s*([0-9]+)", version)
        pre = re.search(r"^\.?[0-9.]*\.?(a|b|rc|dev)[0-9]*", version[match.end():]) if match else None
        if not match or int(match[1]) < 44 or (int(match[1]) == 44 and pre):
            raise UnavailableError(message)
        from cryptography.hazmat.primitives.kdf.argon2 import Argon2id  # noqa: F401
        from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305  # noqa: F401
    except (ImportError, OSError) as exc:
        raise UnavailableError(message) from exc


class Flat:
    """Bounds-checked FlatBuffers reader."""

    def __init__(self, buf: bytes):
        self.b = bytes(buf)

    def check(self, pos: int, size: int):
        _need(pos >= 0 and size >= 0 and pos + size <= len(self.b), "FlatBuffer out of bounds")

    def unpack(self, fmt: str, pos: int):
        self.check(pos, struct.calcsize(fmt))
        return struct.unpack_from(fmt, self.b, pos)[0]

    def root(self, max_field: int):
        t = Table(self, self.unpack("<I", 0))
        t.known(max_field)
        return t


class Table:
    def __init__(self, fb: Flat, pos: int):
        self.fb = fb
        self.pos = pos
        fb.check(pos, 4)
        self.vt = pos - fb.unpack("<i", pos)
        self.vlen = fb.unpack("<H", self.vt)
        self.olen = fb.unpack("<H", self.vt + 2)
        _need(self.vlen >= 4 and self.vlen % 2 == 0 and self.olen >= 4, "invalid FlatBuffer table")
        fb.check(self.vt, self.vlen)
        fb.check(pos, self.olen)

    def known(self, max_field: int):
        # A future schema may add another source of live data. Refuse unknown
        # fields instead of silently deleting segments they could reference.
        for i in range(max_field + 2, self.vlen, 2):
            _need(self.fb.unpack("<H", self.vt + i) == 0, "unsupported FlatBuffer field")

    def at(self, field: int, size: int = 4):
        if field + 2 > self.vlen:
            return None
        off = self.fb.unpack("<H", self.vt + field)
        if off == 0:
            return None
        _need(off + size <= self.olen, "invalid FlatBuffer field offset")
        return self.pos + off

    def num(self, field: int, fmt: str = "<Q", default: int = 0) -> int:
        p = self.at(field, struct.calcsize(fmt))
        return default if p is None else self.fb.unpack(fmt, p)

    def _target(self, p: int) -> int:
        rel = self.fb.unpack("<I", p)
        _need(rel > 0, "invalid FlatBuffer offset")
        t = p + rel
        self.fb.check(t, 4)
        return t

    def table(self, field: int):
        p = self.at(field)
        return None if p is None else Table(self.fb, self._target(p))

    def vector(self, field: int, size: int = 1):
        p = self.at(field)
        if p is None:
            return 0, 0
        t = self._target(p)
        n = self.fb.unpack("<I", t)
        self.fb.check(t + 4, n * size)
        return t + 4, n

    def tables(self, field: int):
        start, n = self.vector(field, 4)
        return [Table(self.fb, self._target(start + 4 * i)) for i in range(n)]

    def data(self, field: int):
        if self.at(field) is None:
            return None
        start, n = self.vector(field, 1)
        return self.fb.b[start:start + n]


CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def _ulid(t: Table, field: int = 4) -> str:
    u = t.table(field)
    _need(u is not None, "missing SST identifier")
    n = (u.num(4) << 64) | u.num(6)
    chars = []
    for _ in range(26):
        chars.append(CROCKFORD[n & 31])
        n >>= 5
    return "".join(reversed(chars))


def parse_manifest(data: bytes) -> dict:
    _need(len(data) >= 6, "truncated manifest")
    version = struct.unpack(">H", data[:2])[0]
    _need(version in (1, 2), f"unsupported manifest version {version}")
    t = Flat(data[2:]).root(34 if version == 1 else 38)
    initialized = t.num(8, "<B")
    _need(initialized in (0, 1), "invalid manifest initialized flag")
    _need(not t.tables(6), "cloned databases with external SSTs are not supported")
    ssts = []
    if version == 2:
        for s in t.tables(20):
            s.known(8)
            ssts.append(_ulid(s))
        known = set(ssts)

        def check_view(v):
            _need(_ulid(v, 6) in known, "manifest view references an unknown SST")

        def check_tree(l0, compacted):
            for v in l0:
                check_view(v)
            for run in compacted:
                for v in run.tables(6):
                    check_view(v)

        check_tree(t.tables(22), t.tables(24))
        for seg in t.tables(36):
            seg.known(10)
            check_tree(seg.tables(8), seg.tables(10))
    else:
        _need(t.data(30) is None, "separate WAL object store is not supported")
        ssts.extend(_ulid(s) for s in t.tables(20))
        for run in t.tables(22):
            ssts.extend(_ulid(s) for s in run.tables(6))
    checkpoints = []
    for cp in t.tables(26 if version == 1 else 28):
        cp.known(16)
        mid = cp.num(6)
        _need(mid > 0, "invalid checkpoint manifest id")
        checkpoints.append(mid)
    replay_after = t.num(14)
    last_wal = t.num(16)
    _need(replay_after <= last_wal, "invalid WAL range in manifest")
    return {
        "version": version,
        "initialized": bool(initialized),
        "writer_epoch": t.num(10),
        "replay_after_wal_id": replay_after,
        "wal_id_last_seen": last_wal,
        "checkpoints": checkpoints,
        "ssts": ssts,
    }


def _rotl(x: int, n: int) -> int:
    return ((x << n) & 0xFFFFFFFF) | (x >> (32 - n))


def hchacha20(key: bytes, nonce: bytes) -> bytes:
    _need(len(key) == 32 and len(nonce) == 16, "invalid HChaCha20 input")
    s = [*struct.unpack("<4I", b"expand 32-byte k"), *struct.unpack("<8I", key),
         *struct.unpack("<4I", nonce)]

    def qr(a, b, c, d):
        s[a] = (s[a] + s[b]) & 0xFFFFFFFF
        s[d] = _rotl(s[d] ^ s[a], 16)
        s[c] = (s[c] + s[d]) & 0xFFFFFFFF
        s[b] = _rotl(s[b] ^ s[c], 12)
        s[a] = (s[a] + s[b]) & 0xFFFFFFFF
        s[d] = _rotl(s[d] ^ s[a], 8)
        s[c] = (s[c] + s[d]) & 0xFFFFFFFF
        s[b] = _rotl(s[b] ^ s[c], 7)

    for _ in range(10):
        qr(0, 4, 8, 12)
        qr(1, 5, 9, 13)
        qr(2, 6, 10, 14)
        qr(3, 7, 11, 15)
        qr(0, 5, 10, 15)
        qr(1, 6, 11, 12)
        qr(2, 7, 8, 13)
        qr(3, 4, 9, 14)
    return struct.pack("<8I", *(s[0:4] + s[12:16]))


def open_sealed(key: bytes, data: bytes, aad: bytes = b"") -> bytes:
    from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

    _need(len(data) >= 40, "encrypted frame too short")
    try:
        return ChaCha20Poly1305(hchacha20(key, data[:16])).decrypt(
            b"\x00" * 4 + data[16:24], data[24:], aad)
    except Exception as exc:
        raise FormatError("decryption failed: wrong password or corrupted data") from exc


def seal(key: bytes, plain: bytes, nonce: bytes, aad: bytes = b"") -> bytes:
    """Inverse of open_sealed; used by local test fixtures."""
    from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

    return nonce + ChaCha20Poly1305(hchacha20(key, nonce[:16])).encrypt(
        b"\x00" * 4 + nonce[16:], plain, aad)


def unwrap_dek(data: bytes, password: str) -> bytes:
    dependencies()
    from cryptography.hazmat.primitives.kdf.argon2 import Argon2id

    try:
        (n,) = struct.unpack_from("<Q", data, 0)
        _need(0 < n <= 256, "invalid key salt")
        salt_s = data[8:8 + n].decode("ascii")
        p = 8 + n
        nonce = data[p:p + 24]
        p += 24
        (w,) = struct.unpack_from("<Q", data, p)
        _need(w == 48, "invalid wrapped key length")
        wrapped = data[p + 8:p + 8 + w]
        p += 8 + w
        (version,) = struct.unpack_from("<I", data, p)
        _need(p + 4 == len(data) and version == 1 and len(nonce) == 24, "unsupported zerofs.key")
        salt = base64.b64decode(salt_s + "=" * (-len(salt_s) % 4), validate=True)
    except FormatError:
        raise
    except Exception as exc:
        raise FormatError("malformed zerofs.key") from exc
    kdf = Argon2id(salt=salt, length=32, iterations=3, lanes=4, memory_cost=65536)
    dek = open_sealed(kdf.derive(password.encode()), nonce + wrapped)
    _need(len(dek) == 32, "invalid data key length")
    return dek


def subkey(dek: bytes, info: bytes) -> bytes:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=info).derive(dek)


MAX_PLAIN = 256 * 1024 * 1024


def _lz4(src: bytes, size: int) -> bytes:
    out = bytearray()
    p = 0

    def extra(n):
        nonlocal p
        if n == 15:
            while True:
                _need(p < len(src), "truncated LZ4 length")
                c = src[p]
                p += 1
                n += c
                _need(n <= size, "invalid LZ4 length")
                if c != 255:
                    break
        return n

    while p < len(src):
        token = src[p]
        p += 1
        lit = extra(token >> 4)
        _need(p + lit <= len(src) and len(out) + lit <= size, "invalid LZ4 literals")
        out += src[p:p + lit]
        p += lit
        if p == len(src):
            break
        _need(p + 2 <= len(src), "truncated LZ4 offset")
        off = src[p] | (src[p + 1] << 8)
        p += 2
        _need(0 < off <= len(out), "invalid LZ4 offset")
        match = extra(token & 15) + 4
        _need(len(out) + match <= size, "invalid LZ4 match")
        while match:
            count = min(match, off)
            out += out[len(out) - off:len(out) - off + count]
            match -= count
    return bytes(out)


def _zstd(src: bytes, size: int) -> bytes:
    try:
        from compression import zstd  # Python 3.14+
    except ImportError:
        zstd = None
    if zstd is not None:
        d = zstd.ZstdDecompressor()
        out = d.decompress(src, max_length=size + 1)
        _need(d.eof and not d.unused_data, "invalid Zstandard frame")
        return out
    try:
        import zstandard
    except ImportError:
        zstandard = None
    if zstandard is not None:
        d = zstandard.ZstdDecompressor().decompressobj()
        out = d.decompress(src)
        _need(d.eof and not d.unused_data, "invalid Zstandard frame")
        return out
    names = [ctypes.util.find_library("zstd"), "libzstd.so.1"]
    for name in names:
        if not name:
            continue
        try:
            lib = ctypes.CDLL(name)
        except OSError:
            continue
        lib.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t,
                                       ctypes.c_void_p, ctypes.c_size_t]
        lib.ZSTD_decompress.restype = ctypes.c_size_t
        lib.ZSTD_isError.argtypes = [ctypes.c_size_t]
        lib.ZSTD_isError.restype = ctypes.c_uint
        dst = ctypes.create_string_buffer(max(size, 1))
        n = lib.ZSTD_decompress(dst, max(size, 1), src, len(src))
        _need(not lib.ZSTD_isError(n), "invalid Zstandard frame")
        return dst.raw[:n]
    raise UnavailableError("Zstandard decoder unavailable: install libzstd or the zstandard Python package")


def decode_codec(key: bytes, data: bytes, aad: bytes = b"") -> bytes:
    plain = open_sealed(key, data, aad)
    _need(len(plain) >= 4, "compressed frame too short")
    size = struct.unpack_from("<I", plain, 0)[0]
    _need(size <= MAX_PLAIN, "decompressed frame too large")
    try:
        if plain[4:8] == b"\x28\xb5\x2f\xfd":
            out = _zstd(plain[4:], size)
        else:
            out = _lz4(plain[4:], size)
    except FormatError:
        raise
    except Exception as exc:
        raise FormatError("cannot decompress ZeroFS frame") from exc
    _need(len(out) == size, "decompressed frame length mismatch")
    return out


def _crc32c_table():
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ (0x82F63B78 if c & 1 else 0)
        table.append(c)
    return table


_CRC = None


def crc32c(data: bytes) -> int:
    global _CRC
    if _CRC is None:
        _CRC = _crc32c_table()
    c = 0xFFFFFFFF
    for b in data:
        c = _CRC[(c ^ b) & 255] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


EXTENT = b"extent\xfe"
SEGCOUNT = b"meta\x09"


def read_sst(data: bytes, key: bytes, *, wal: bool = False) -> set:
    """Return a conservative set of segment references in every retained row.

    Older row versions are included too. A true orphan was never committed, so
    retaining any segment ever mentioned by reachable metadata cannot hide it.
    """
    if wal and len(data) == 0:
        return set()  # SlateDB WAL fence marker
    _need(len(data) > 10, "truncated SST")
    meta_off, version = struct.unpack(">QH", data[-10:])
    _need(version == 2, f"unsupported SST version {version}")
    _need(meta_off < len(data) - 10, "invalid SST metadata offset")
    t = Flat(data[meta_off:-10]).root(24)
    index_off, index_len = t.num(6), t.num(8)
    _need(index_off + index_len <= meta_off, "invalid SST index range")

    def decode(off, end):
        _need(0 <= off < end <= meta_off and end - off >= 4, "invalid SST block range")
        return decode_codec(key, data[off:end - 4])

    idx = Flat(decode(index_off, index_off + index_len)).root(4)
    metas = idx.tables(4)
    refs = set()
    boundaries = [index_off, meta_off]
    for off_f, len_f in ((10, 12), (20, 22)):
        if t.num(len_f):
            boundaries.append(t.num(off_f))
    previous_end = 0
    for i, m in enumerate(metas):
        m.known(8)
        off = m.num(4)
        encoded = m.num(8, "<I")
        if i + 1 < len(metas):
            limit = metas[i + 1].num(4)
        else:
            later = [x for x in boundaries if x > off]
            _need(later, "invalid SST block end")
            limit = min(later)
        end = off + encoded if encoded else limit
        _need(previous_end <= off < end <= min(limit, index_off), "overlapping or invalid SST blocks")
        previous_end = end
        block = decode(off, end)
        for k, flags, value in _rows(block):
            collect(refs, k, flags, value)
    return refs


def _rows(block: bytes):
    _need(len(block) >= 2, "truncated SST block")
    restarts = struct.unpack_from(">H", block, len(block) - 2)[0]
    end = len(block) - 2 - 2 * restarts
    _need(end >= 0, "invalid SST restart table")
    p = 0

    def take(n):
        nonlocal p
        _need(n >= 0 and p + n <= end, "truncated SST row")
        value = block[p:p + n]
        p += n
        return value

    def varint():
        v = 0
        for shift in range(0, 70, 7):
            c = take(1)[0]
            v |= (c & 127) << shift
            if not c & 128:
                return v
        raise FormatError("invalid SST varint")

    prev = b""
    first = True
    while p < end:
        shared, unshared, vlen = varint(), varint(), varint()
        _need(shared <= len(prev) and (not first or shared == 0), "invalid SST key prefix")
        first = False
        k = prev[:shared] + take(unshared)
        value = take(vlen)
        take(8)  # sequence number
        flags = take(1)[0]
        _need(flags & ~0x0F == 0, "unsupported SST row flags")
        if flags & 2:
            take(8)
        if flags & 4:
            take(8)
        prev = k
        yield k, flags, value


def collect(refs: set, key: bytes, flags: int, value: bytes):
    if key.startswith(EXTENT) or key.startswith(SEGCOUNT):
        _need(not flags & 8, "unsupported merge operation on segment metadata")
        if flags & 1:
            return
        if key.startswith(EXTENT):
            _need(len(key) == 23 and len(value) == 32, "malformed extent pointer")
            refs.add(struct.unpack_from("<QQ", value, 0))
        else:
            _need(len(key) == 21 and len(value) in (8, 16), "malformed segment counter")
            refs.add(struct.unpack_from(">QQ", key, 5))
        return
    if key.startswith(b"meta") and len(key) >= 5 and key[4] in range(1, 9):
        return
    raise FormatError("unsupported ZeroFS metadata key")


def verify_segment_tail(directory: bytes, footer: bytes, size: int, sid: tuple, key: bytes):
    f = footer
    _need(len(f) == 64, "segment too short")
    _need(f[:4] == b"ZSEG", "missing segment footer")
    version, count = struct.unpack_from("<II", f, 4)
    dir_off = struct.unpack_from("<Q", f, 12)[0]
    dir_len = struct.unpack_from("<I", f, 20)[0]
    epoch, counter = struct.unpack_from("<QQ", f, 24)
    total = struct.unpack_from("<Q", f, 48)[0]
    crc, reserved = struct.unpack_from("<II", f, 56)
    _need(version == 1 and reserved == 0, "unsupported segment format")
    _need((epoch, counter) == tuple(sid) and total == size, "segment footer does not match object")
    _need(dir_off + dir_len + 64 == size and len(directory) == dir_len, "invalid segment directory range")
    _need(crc32c(directory + f[:56]) == crc, "segment directory checksum mismatch")
    aad = b"D" + struct.pack("<QQI", epoch, counter, count)
    plain = decode_codec(key, directory, aad)
    _need(len(plain) == count * 28, "invalid segment directory")


def verify_segment(data: bytes, sid: tuple, key: bytes):
    _need(len(data) >= 64, "segment too short")
    footer = data[-64:]
    dir_off = struct.unpack_from("<Q", footer, 12)[0]
    _need(dir_off <= len(data) - 64, "invalid segment directory range")
    verify_segment_tail(data[dir_off:-64], footer, len(data), sid, key)

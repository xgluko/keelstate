#!/usr/bin/env python3
"""Standalone, read-only per-dataset ZFS dedup/reflink advisor (rules 3.0)."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import math
import os
import random
import re
import resource
import stat
import sys
import tempfile
import time
from collections import Counter, deque

PROFILE_SCHEMA = "keelstate.zfs.profile.v1"
RESULT_SCHEMA = "keelstate.zfs.dedup-advisor.v1"
SECTOR = 4096
# OpenZFS stores compressed blocks of at most 112 bytes inside the block pointer.
EMBEDDED_MAX = 112
DDT_DISK = 589
DDT_CORE = 320
RAM_FRACTION = 0.05
MEMORY_CAP = 1_500_000_000


class AdvisorError(Exception):
    """An error whose message never contains private input."""


class StopScan(Exception):
    pass


def rup(n):
    return ((n + SECTOR - 1) // SECTOR) * SECTOR


class Compressor:
    def __init__(self):
        self.lib = None
        self.ctx = None
        self.native = None
        for name in ("libzstd.so.1", "libzstd.so", "libzstd.dylib"):
            try:
                self.lib = ctypes.CDLL(name)
                break
            except OSError:
                pass
        if self.lib is not None:
            z = self.lib
            z.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
            z.ZSTD_compressBound.restype = ctypes.c_size_t
            z.ZSTD_createCCtx.argtypes = []
            z.ZSTD_createCCtx.restype = ctypes.c_void_p
            z.ZSTD_freeCCtx.argtypes = [ctypes.c_void_p]
            z.ZSTD_freeCCtx.restype = ctypes.c_size_t
            z.ZSTD_compressCCtx.argtypes = [
                ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t,
                ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int,
            ]
            z.ZSTD_compressCCtx.restype = ctypes.c_size_t
            z.ZSTD_isError.argtypes = [ctypes.c_size_t]
            z.ZSTD_isError.restype = ctypes.c_uint
            self.ctx = z.ZSTD_createCCtx()
            if not self.ctx:
                raise AdvisorError("could not initialize zstd")
            self.buf = None
            self.capacity = 0
        else:
            try:
                from compression import zstd
                self.native = zstd
            except ImportError:
                try:
                    import zstandard
                    self.native = zstandard.ZstdCompressor(level=3)
                except ImportError:
                    raise AdvisorError("zstd-3 compression is unavailable; install libzstd") from None

    def disk(self, block):
        n = len(block)
        if self.lib is not None:
            bound = self.lib.ZSTD_compressBound(n)
            if bound > self.capacity:
                self.buf = ctypes.create_string_buffer(bound)
                self.capacity = bound
            raw = int(self.lib.ZSTD_compressCCtx(
                self.ctx, self.buf, self.capacity, block, n, 3))
            if self.lib.ZSTD_isError(raw):
                raise AdvisorError("zstd compression failed")
        elif hasattr(self.native, "compress"):
            raw = len(self.native.compress(block))
        else:
            raise AdvisorError("zstd compression is unavailable")
        # Embedded compressed data allocates no separate block and is neither
        # deduplicated nor shared by block cloning.
        if raw > 0 and raw < n and raw <= EMBEDDED_MAX:
            return 0
        du = rup(n)
        d = rup(min(raw, n))
        if d >= du or min(raw, n) > int(n * 0.875):
            return du
        return d

    def close(self):
        if self.lib is not None and self.ctx:
            self.lib.ZSTD_freeCCtx(self.ctx)
            self.ctx = None


class Budget:
    def __init__(self, seconds, max_read=0):
        self.start = time.monotonic()
        self.seconds = seconds
        # Leave time to aggregate and serialize the result.
        self.deadline = self.start + seconds - min(1.0, seconds * 0.1)
        self.max_read = max_read
        self.read_bytes = 0
        self.stop = None

    def check(self):
        if self.stop:
            raise StopScan(self.stop)
        if time.monotonic() >= self.deadline:
            self.stop = "time_limit"
            raise StopScan(self.stop)

    def elapsed(self):
        return time.monotonic() - self.start


def open_ro(path, flags=0, dir_fd=None):
    base = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | flags
    noatime = getattr(os, "O_NOATIME", 0)
    try:
        return os.open(path, base | noatime, dir_fd=dir_fd)
    except PermissionError as e:
        import errno
        if noatime and e.errno == errno.EPERM:
            return os.open(path, base, dir_fd=dir_fd)
        raise


def parse_size(value):
    if isinstance(value, int):
        n = value
    else:
        m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([KMGT]?)(?:I?B)?\s*", str(value), re.I)
        if not m:
            raise argparse.ArgumentTypeError("invalid size")
        n = float(m.group(1)) * (1024 ** " KMGT".index(m.group(2).upper()) if m.group(2) else 1)
        n = int(n)
    if n < 0:
        raise argparse.ArgumentTypeError("size must be non-negative")
    return n


def threshold(rs):
    if rs < 32768:
        return 1.10
    if rs < 131072:
        return 1.08
    return 1.05


def host_ram():
    try:
        return int(os.sysconf("SC_PHYS_PAGES")) * int(os.sysconf("SC_PAGE_SIZE"))
    except (ValueError, OSError):
        return 0


def parse_version(s):
    m = re.match(r"^(?:zfs-)?(\d+)\.(\d+)(?:\.(\d+))?", str(s))
    if not m:
        raise AdvisorError("invalid OpenZFS version")
    return tuple(int(x or 0) for x in m.groups())


class Dataset:
    def __init__(self, index, sources, sample_rate, mode):
        self.index = index
        self.id = f"dataset-{index + 1:04d}"
        self.sources = sources
        self.files = []
        self.logical = 0
        self.block_count = 0
        self.blocks = {}
        self.file_hashes = {}
        self.mode = "full" if mode == "full" else "hybrid"
        self.p = 1.0 if mode == "full" else sample_rate
        self.file_p = 1.0
        self.warnings = Counter()
        self.incomplete = False
        self.nonzero_seen = 0
        self.zero_seen = 0
        self.files_done = 0
        self.bytes_done = 0
        self.read_bytes = 0
        self.compressions = 0
        self.inodes = set()


class Scanner:
    def __init__(self, datasets, opts, budget=None):
        self.datasets = datasets
        self.o = opts
        self.budget = budget or Budget(opts.time_limit, opts.max_read_bytes)
        self.rng = random.Random(opts.seed)
        self.seed = str(opts.seed).encode("ascii")
        self.salt_b = int.from_bytes(hashlib.blake2b(self.seed + b"b", digest_size=8).digest(), "little")
        self.salt_f = int.from_bytes(hashlib.blake2b(self.seed + b"f", digest_size=8).digest(), "little")
        self.zero = bytes(opts.recordsize)
        self.entries = 0
        self.inventory_complete = False
        self.seen_entries = 0
        self.compressor = Compressor()

    def priority(self, h, domain=b"b"):
        x = int.from_bytes(h[:8], "little")
        salt = self.salt_b if domain == b"b" else self.salt_f
        x = (x + salt) & 0xFFFFFFFFFFFFFFFF
        x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        x ^= x >> 31
        return x / 18446744073709551616.0

    def mark_incomplete(self, ds, reason):
        ds.incomplete = True
        ds.warnings[reason] += 1

    def issue(self, ds, reason):
        self.mark_incomplete(ds, reason)

    def count_entry(self, ds):
        self.seen_entries += 1
        if self.seen_entries > self.o.max_inventory:
            self.budget.stop = "inventory_limit"
            raise StopScan("inventory_limit")
        if self.seen_entries % 64 == 0:
            self.budget.check()

    def filter_file(self, ds, name, size, filt):
        if not filt:
            return True
        if name in filt["names"]:
            ds.warnings["filtered"] += 1
            return False
        if os.path.splitext(name)[1].lower() in filt["exts"]:
            ds.warnings["filtered"] += 1
            return False
        if size > filt["max"]:
            ds.warnings["filtered"] += 1
            return False
        return True

    def add_file(self, ds, path, st, filt, seen):
        if not self.filter_file(ds, os.path.basename(path), st.st_size, filt):
            return
        if path in seen:
            return
        seen.add(path)
        if st.st_nlink > 1 and not self.o.count_hardlinks:
            key = (st.st_dev, st.st_ino)
            if key in ds.inodes:
                ds.warnings["hardlinks_skipped"] += 1
                return
            ds.inodes.add(key)
        ds.files.append((path, st.st_size, st.st_dev, st.st_ino))
        ds.logical += st.st_size
        rs = self.o.recordsize
        ds.block_count += (st.st_size + rs - 1) // rs

    def inventory(self):
        try:
            for ds in self.datasets:
                seen = set()
                for source, filt in ds.sources:
                    self.budget.check()
                    path = os.path.abspath(source)
                    try:
                        st = os.lstat(path)
                    except OSError:
                        if filt is not None:
                            ds.warnings["missing_source"] += 1
                        else:
                            self.issue(ds, "unreadable_source")
                        continue
                    if stat.S_ISLNK(st.st_mode):
                        if filt is not None:
                            ds.warnings["symlink_skipped"] += 1
                            continue
                        try:
                            path = os.path.realpath(path)
                            st = os.stat(path)
                        except OSError:
                            self.issue(ds, "unreadable_source")
                            continue
                    if stat.S_ISREG(st.st_mode):
                        self.count_entry(ds)
                        self.add_file(ds, path, st, filt, seen)
                    elif stat.S_ISDIR(st.st_mode):
                        self.walk(ds, path, st.st_dev, filt, seen)
                    else:
                        ds.warnings["special_skipped"] += 1
                ds.inodes.clear()
                self.rng.shuffle(ds.files)
            self.inventory_complete = True
        except StopScan as e:
            for ds in self.datasets:
                self.issue(ds, str(e))

    def walk(self, ds, root, dev, filt, seen):
        stack = [root]
        while stack:
            self.budget.check()
            dp = stack.pop()
            fd = None
            try:
                fd = open_ro(dp, os.O_DIRECTORY | os.O_NOFOLLOW)
                with os.scandir(fd) as it:
                    for ent in it:
                        self.count_entry(ds)
                        fp = os.path.join(dp, ent.name)
                        try:
                            st = ent.stat(follow_symlinks=False)
                        except OSError:
                            self.issue(ds, "metadata_error")
                            continue
                        if stat.S_ISLNK(st.st_mode):
                            ds.warnings["symlink_skipped"] += 1
                        elif stat.S_ISDIR(st.st_mode):
                            if filt and ent.name in filt["dirs"]:
                                ds.warnings["filtered"] += 1
                            elif self.o.one_file_system and st.st_dev != dev:
                                ds.warnings["filesystem_skipped"] += 1
                            else:
                                stack.append(fp)
                        elif stat.S_ISREG(st.st_mode):
                            self.add_file(ds, fp, st, filt, seen)
                        else:
                            ds.warnings["special_skipped"] += 1
            except OSError:
                self.issue(ds, "directory_error")
            finally:
                if fd is not None:
                    os.close(fd)

    def compress(self, ds, block):
        ds.compressions += 1
        return self.compressor.disk(block)

    def enforce_entries(self):
        if self.entries < self.o.max_entries:
            return
        before = self.entries
        # Repeatedly halve retained content samples across all datasets.
        for _ in range(64):
            target = max(1, int(self.o.max_entries * 0.75))
            largest = max(
                self.datasets,
                key=lambda d: len(d.blocks) + len(d.file_hashes),
            )
            d = largest
            if len(d.blocks) >= len(d.file_hashes) and d.blocks:
                newp = min(d.p, 1.0) / 2.0 if d.mode == "content" or d.p >= 1.0 else d.p
                d.mode = "content"
                d.p = newp
                keep = {}
                for h, v in d.blocks.items():
                    if self.priority(h) < newp and v[1] >= 0:
                        keep[h] = v
                d.blocks = keep
            elif d.file_hashes:
                d.file_p /= 2.0
                d.file_hashes = {
                    h: v for h, v in d.file_hashes.items()
                    if self.priority(h, b"f") < d.file_p
                }
            self.entries = sum(len(x.blocks) + len(x.file_hashes) for x in self.datasets)
            if self.entries <= target:
                return
            self.budget.check()
        if self.entries >= before:
            self.budget.stop = "memory_limit"
            raise StopScan("memory_limit")

    def open_file(self, path, size, dev, ino):
        fd = open_ro(path, os.O_NOFOLLOW | os.O_NONBLOCK)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_dev != dev or st.st_ino != ino:
            os.close(fd)
            raise OSError("file changed")
        return fd, st

    def read_block(self, ds, fd, offset, length):
        self.budget.check()
        if self.budget.max_read and self.budget.read_bytes + length > self.budget.max_read:
            self.budget.stop = "read_limit"
            raise StopScan("read_limit")
        chunks = []
        got = 0
        while got < length:
            b = os.pread(fd, length - got, offset + got)
            if not b:
                break
            chunks.append(b)
            got += len(b)
        self.budget.read_bytes += got
        ds.read_bytes += got
        if got != length:
            raise OSError("short read")
        data = chunks[0] if len(chunks) == 1 else b"".join(chunks)
        return data

    @staticmethod
    def zfs_block(data, size, rs):
        if size >= rs and len(data) < rs:
            return data + b"\0" * (rs - len(data))
        return data

    @staticmethod
    def is_zero(data):
        return data == bytes(len(data))

    def reread_compressed(self, ds, fd, size):
        total = 0
        rs = self.o.recordsize
        for off in range(0, size, rs):
            data = self.read_block(ds, fd, off, min(rs, size - off))
            block = self.zfs_block(data, size, rs)
            if not self.is_zero(block):
                total += self.compress(ds, block)
        return total

    def process_file(self, ds, item):
        path, size, dev, ino = item
        if size == 0:
            ds.files_done += 1
            return
        fd = None
        try:
            self.budget.check()
            fd, before = self.open_file(path, size, dev, ino)
            if before.st_size != size:
                raise OSError("file changed")
            rs = self.o.recordsize
            single = size <= rs
            fh = None if single else hashlib.blake2b(digest_size=16)
            compressed_sum = 0
            sampled_sum = 0
            unknown = False
            initial_state = (ds.mode, ds.p)

            for off in range(0, size, rs):
                data = self.read_block(ds, fd, off, min(rs, size - off))
                if fh is not None:
                    fh.update(data)
                block = self.zfs_block(data, size, rs)
                zero = self.zero if len(block) == rs else self.zero[:len(block)]
                if block == zero:
                    ds.zero_seen += 1
                    if single:
                        single_hash = b"\x00" * 16
                    continue
                ds.nonzero_seen += 1
                h = hashlib.blake2b(block, digest_size=16).digest()
                if single:
                    single_hash = h
                e = ds.blocks.get(h)
                if e is not None:
                    e[0] += 1
                    if e[1] < 0:
                        e[1] = self.compress(ds, block)
                    compressed_sum += e[1]
                    if ds.mode == "content":
                        sampled_sum += e[1]
                    continue
                if ds.mode == "content":
                    selected = self.priority(h) < ds.p
                    if not selected:
                        unknown = True
                        continue
                else:
                    selected = ds.p >= 1.0 or self.priority(h) < ds.p
                if self.entries >= self.o.max_entries:
                    self.enforce_entries()
                # Thinning may change the mode of this dataset.
                if ds.mode == "content":
                    selected = self.priority(h) < ds.p
                    if not selected:
                        unknown = True
                        continue
                cd = self.compress(ds, block) if selected else -1
                ds.blocks[h] = [1, cd]
                self.entries += 1
                if cd < 0:
                    unknown = True
                else:
                    compressed_sum += cd
                    if ds.mode == "content":
                        sampled_sum += cd

            digest = single_hash if single else fh.digest()
            key = digest + size.to_bytes(8, "little")
            if ds.file_p >= 1.0 or self.priority(key, b"f") < ds.file_p:
                f = ds.file_hashes.get(key)
                if f is None:
                    if self.entries >= self.o.max_entries:
                        self.enforce_entries()
                    if ds.file_p >= 1.0 or self.priority(key, b"f") < ds.file_p:
                        ds.file_hashes[key] = [1, -1]
                        self.entries += 1
                else:
                    if f[1] < 0:
                        if ds.mode == "content" and initial_state == (ds.mode, ds.p):
                            # Use Horvitz-Thompson scaling for every duplicate file.
                            # Treating fully retained files as exact would bias small files downward.
                            f[1] = sampled_sum / ds.p
                        elif not unknown and ds.mode != "content":
                            f[1] = compressed_sum
                        else:
                            f[1] = self.reread_compressed(ds, fd, size)
                    f[0] += 1

            after = os.fstat(fd)
            if (after.st_size != before.st_size or
                    after.st_mtime_ns != before.st_mtime_ns or
                    after.st_ctime_ns != before.st_ctime_ns):
                self.issue(ds, "file_changed")
            ds.files_done += 1
            ds.bytes_done += size
        except OSError:
            self.issue(ds, "read_error_or_changed_file")
        finally:
            if fd is not None:
                os.close(fd)

    def run(self):
        try:
            self.inventory()
            if not self.inventory_complete:
                return self.results()
            # Auto mode: small datasets are cheapest and most accurate when scanned fully.
            if self.o.mode == "auto":
                # Small datasets are scanned fully even when the combined input is large.
                budget_entries = self.o.max_entries // 2
                for d in self.datasets:
                    cost = d.block_count + len(d.files)
                    if cost <= self.o.full_below and cost <= budget_entries:
                        d.mode = "full"
                        d.p = 1.0
                        budget_entries -= cost
            elif self.o.mode == "content":
                for d in self.datasets:
                    if d.p < 1.0:
                        d.mode = "content"
                    else:
                        d.mode = "full"

            iterators = deque((d, iter(d.files)) for d in self.datasets)
            try:
                while iterators:
                    d, it = iterators.popleft()
                    try:
                        item = next(it)
                    except StopIteration:
                        continue
                    self.budget.check()
                    self.process_file(d, item)
                    iterators.append((d, it))
            except StopScan as e:
                for d in self.datasets:
                    if d.files_done < len(d.files):
                        self.issue(d, str(e))
            return self.results()
        finally:
            self.compressor.close()

    def estimate(self, ds):
        total = unique = count = 0.0
        reflink = 0.0
        for n, cd in ds.file_hashes.values():
            if n > 1:
                reflink += (n - 1) * max(0, cd)
        reflink /= ds.file_p

        variance_se = None
        if ds.mode in ("full", "hybrid"):
            singleton_sum = 0.0
            singleton_var = 0.0
            dup_total = dup_unique = 0.0
            for h, (n, cd) in ds.blocks.items():
                if cd == 0:
                    continue
                count += 1
                if n > 1:
                    dup_total += n * cd
                    dup_unique += cd
                elif cd >= 0:
                    singleton_sum += cd / ds.p
                    singleton_var += cd * cd * (1.0 - ds.p) / (ds.p * ds.p)
            total = dup_total + singleton_sum
            unique = dup_unique + singleton_sum
            if unique > 0:
                saved = dup_total - dup_unique
                variance_se = saved / (unique * unique) * math.sqrt(singleton_var)
        else:
            sampled_occurrences = sum(n for n, _ in ds.blocks.values())
            scale = (ds.nonzero_seen / sampled_occurrences) if sampled_occurrences else 0.0
            raw_total = raw_unique = 0.0
            k = 0
            for n, cd in ds.blocks.values():
                raw_total += n * cd
                raw_unique += cd
                if cd != 0:
                    k += 1
            count = k / ds.p
            total = raw_total * scale
            unique = raw_unique * scale
            if raw_unique > 0 and k > 1:
                r = raw_total / raw_unique
                residual = sum((n * cd - r * cd) ** 2 for n, cd in ds.blocks.values())
                variance_se = math.sqrt(max(0.0, residual) * (1.0 - ds.p)) / raw_unique

        saved = max(0.0, total - unique)
        # Content sampling estimates dedup and reflink independently.
        # Preserve the physical relationship between the two estimates.
        if ds.mode != "content":
            reflink = min(reflink, saved)
        ratio = total / unique if unique > 0 else 1.0
        return {
            "total": total,
            "unique": unique,
            "saved": saved,
            "count": count,
            "reflink": reflink,
            "se": variance_se,
        }

    def results(self):
        out = []
        for ds in self.datasets:
            out.append(self.result(ds))
        return out

    def result(self, ds):
        o = self.o
        e = self.estimate(ds)
        th = threshold(o.recordsize)
        complete = self.inventory_complete and not ds.incomplete and ds.files_done == len(ds.files)
        measured = complete and e["total"] > 0
        net = e["saved"] - e["count"] * DDT_DISK
        core = e["count"] * DDT_CORE
        ratio = e["total"] / e["unique"] if e["unique"] > 0 else 1.0
        decision = dedup_rules_decision(
            measured=measured, ratio=ratio, saved=e["saved"], count=e["count"], recordsize=o.recordsize,
            host_ram=o.host_ram, openzfs_version=o.openzfs_version, fast_dedup=o.fast_dedup,
            min_saved_bytes=o.min_saved_bytes,
            incomplete_reason="not_fully_measured" if not complete else "no_nonzero_data")
        reasons = decision["reasons"]
        rules_dedup = decision["dedup"]
        min_saved = o.min_saved_bytes

        reflink_saved = e["reflink"]
        remaining = max(0.0, e["total"] - reflink_saved)
        reflink_ratio = e["total"] / remaining if remaining > 0 else 1.0
        reflink_supported = (
            o.block_cloning and parse_version(o.openzfs_version) >= (2, 2, 0)
        )
        reflink_useful = (
            measured and reflink_supported and reflink_saved > 0 and reflink_ratio >= th
        )
        reflink_below_min = reflink_useful and reflink_saved < min_saved
        if reflink_below_min:
            reflink_useful = False

        recommendation = "off"
        if o.replicated:
            # Reflink clones do not survive send/recv. Prefer blake3 when it passes,
            # because a replica keeps that saving if dedup=blake3 is set on receive
            # or inherited from the parent.
            if rules_dedup == "blake3":
                recommendation = "blake3"
            elif reflink_useful and o.reflink_writer:
                recommendation = "reflink"
                reasons.append("reflink_does_not_survive_replication")
        else:
            if reflink_useful and o.reflink_writer:
                if rules_dedup != "blake3" or reflink_saved >= net:
                    recommendation = "reflink"
            if recommendation == "off" and rules_dedup == "blake3":
                recommendation = "blake3"
        if recommendation == "off" and measured and (
            reflink_below_min or "net_saving_below_minimum" in reasons
        ):
            reasons.append("below_min_saved_bytes")

        props = {"dedup": "blake3" if recommendation == "blake3" else "off"}
        if measured:
            props.update({"compression": "zstd-3", "recordsize": size_label(o.recordsize)})

        se = e["se"]
        uncertain = bool(
            measured and se is not None and se > 0 and abs(ratio - th) <= 1.96 * se
        )
        quota = None
        if recommendation == "blake3":
            quota_bytes = math.ceil(max(1, e["count"]) * DDT_DISK * 1.25 / 1048576) * 1048576
            quota = int(quota_bytes)

        analysis = {
            "dataset": ds.id,
            "rules_schema": "3.0",
            "complete": complete,
            "measured": measured,
            "recommendation": recommendation,
            "rules_dedup": rules_dedup,
            "reasons": reasons,
            "near_threshold": uncertain,
            "recordsize": o.recordsize,
            "threshold": th,
            "min_saved_bytes": min_saved,
            "estimated": {
                "compressed_bytes": round(e["total"]),
                "unique_compressed_bytes": round(e["unique"]),
                "unique_nonzero_blocks": round(e["count"]),
                "marginal_dedup_ratio": round(ratio, 6),
                "dedup_saved_bytes": round(e["saved"]),
                "dedup_net_saved_bytes": round(net),
                "ddt_core_bytes": round(core),
                "ddt_ram_limit_bytes": round(RAM_FRACTION * o.host_ram),
                "reflink_saved_bytes": round(reflink_saved),
                "marginal_reflink_ratio": round(reflink_ratio, 6),
                "dedup_ratio_standard_error": round(se, 6) if se is not None else None,
            },
            "scan": {
                "method": ds.mode,
                "content_probability": ds.p,
                "file_probability": ds.file_p,
                "files": len(ds.files),
                "files_completed": ds.files_done,
                "logical_bytes": ds.logical,
                "read_bytes": ds.read_bytes,
                "nonzero_blocks": ds.nonzero_seen,
                "zero_blocks": ds.zero_seen,
                "compressions": ds.compressions,
                "warnings": dict(sorted(ds.warnings.items())),
            },
            "writer": {
                "action": "reflink_identical_files" if recommendation == "reflink" else "normal_write",
                "scope": "within_dataset",
                "reflink_available_to_writer": bool(o.reflink_writer),
                "reflink_supported": bool(reflink_supported),
                "reflink_beneficial": bool(reflink_useful),
            },
            "pool_requirements": (
                {"dedup_table_quota_bytes": quota, "fast_dedup": True}
                if recommendation == "blake3" else {}
            ),
        }
        profile = {
            "schema": PROFILE_SCHEMA,
            "profile_id": f"dedup-advisor-{ds.id}",
            "source": "dedup-advisor",
            "dataset_props": props,
            "arc": {"runtime": {}, "load_time": {}},
            "skipped": {},
        }
        return {"dataset": ds.id, "profile": profile, "analysis": analysis}


DEFAULT_MIN_SAVED_BYTES = 1048576


def dedup_rules_decision(*, measured, ratio, saved, count, recordsize, host_ram, openzfs_version,
                        fast_dedup=True, min_saved_bytes=DEFAULT_MIN_SAVED_BYTES, incomplete_reason="not_fully_measured"):
    """Dedup rules schema 3.0 decision for one dataset (shared by the advisor and zfs-tune).

    measured: the dataset was fully measured and has nonzero data.
    ratio: within-dataset post-compression marginal dedup ratio R.
    saved: compressed bytes saved by dedup (total - unique).
    count: unique nonzero blocks (DDT entries).
    Returns dedup ("blake3"/"off"), reasons, threshold, net saved bytes and DDT core bytes.
    """
    th = threshold(recordsize)
    net = saved - count * DDT_DISK
    core = count * DDT_CORE
    reasons = []
    if not measured:
        reasons.append(incomplete_reason)
    if measured:
        if ratio < th:
            reasons.append("ratio_below_threshold")
        if net <= 0:
            reasons.append("net_saving_not_positive")
        if host_ram <= 0 or core > RAM_FRACTION * host_ram:
            reasons.append("ddt_ram_limit")
        if parse_version(openzfs_version) < (2, 3, 0) or not fast_dedup:
            reasons.append("fast_dedup_unavailable")
    rules_dedup = "blake3" if measured and not reasons else "off"
    if rules_dedup == "blake3" and net < min_saved_bytes:
        rules_dedup = "off"
        reasons.append("net_saving_below_minimum")
    return {"dedup": rules_dedup, "reasons": reasons, "threshold": th, "net": net, "core": core}


def size_label(n):
    if n >= 1048576 and n % 1048576 == 0:
        return f"{n // 1048576}M"
    if n >= 1024 and n % 1024 == 0:
        return f"{n // 1024}K"
    return str(n)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes supplied arguments, which may be private paths.
        self.print_usage(sys.stderr)
        self.exit(2, "dedup_advisor: invalid arguments; use --help for usage\n")


def probability(s):
    try:
        x = float(s)
    except ValueError:
        raise argparse.ArgumentTypeError("invalid probability") from None
    if not math.isfinite(x) or not 0 < x <= 1:
        raise argparse.ArgumentTypeError("probability must be in (0, 1]")
    return x


def build_parser():
    p = Parser(description="Read-only advisor for per-dataset ZFS deduplication and reflinks.")
    p.add_argument("roots", nargs="*", help="each directory is one dataset")
    p.add_argument("--split-subdirs", action="store_true",
                   help="treat each immediate subdirectory as a separate dataset")
    p.add_argument("--manifest", help="read a tier-1-style manifest with datasets and filter_rules")
    p.add_argument("--recordsize", type=parse_size, default=131072)
    p.add_argument("--mode", choices=["auto", "hybrid", "content", "full"], default="auto",
                   help="auto scans small inputs fully and otherwise samples compression")
    p.add_argument("--sample-rate", type=probability, default=0.25)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--time-limit", type=float, default=120.0, help="seconds for the whole scan")
    p.add_argument("--max-read-bytes", type=parse_size, default=0, help="0 means no separate read limit")
    p.add_argument("--max-entries", type=int, default=600000)
    p.add_argument("--max-inventory", type=int, default=200000)
    p.add_argument("--full-below", type=int, default=20000,
                   help="auto mode performs a full scan below this number of blocks plus files")
    p.add_argument("--host-ram", type=parse_size, default=None)
    p.add_argument("--min-saved-bytes", type=parse_size, default=1048576,
                   help="minimum absolute saving for reflink or net blake3; smaller savings stay off")
    p.add_argument("--openzfs-version", default="2.4.5")
    p.add_argument("--no-fast-dedup", dest="fast_dedup", action="store_false")
    p.add_argument("--no-block-cloning", dest="block_cloning", action="store_false")
    p.add_argument("--replicated", action="store_true",
                   help="dataset is replicated with zfs send/recv; prefer the method that survives replication")
    p.add_argument("--independent-writes", dest="reflink_writer", action="store_false",
                   help="writer cannot replace independent writes with reflinks")
    p.add_argument("--count-hardlinks", action="store_true",
                   help="count each hard-link path separately (for legacy comparisons)")
    p.add_argument("--one-file-system", action="store_true")
    p.add_argument("--output", help="write JSON to a new file outside scanned inputs")
    p.add_argument("--profiles-dir", help="write one compatible profile per dataset into a new directory")
    p.add_argument("--profile-only", action="store_true",
                   help="emit only a profile; requires exactly one dataset")
    p.add_argument("--force", action="store_true", help="allow replacing an existing output file or profiles")
    return p


def load_manifest(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            m = json.load(f)
        fr = m.get("filter_rules") or {}
        filt = {
            "dirs": set(fr.get("excluded_dirs", [])),
            "exts": {x.lower() for x in fr.get("excluded_exts", [])},
            "names": set(fr.get("excluded_names", [])),
            "max": fr.get("max_single_file_bytes", 2**63 - 1),
        }
        groups = []
        base = os.path.dirname(os.path.abspath(path))
        for d in m["datasets"]:
            src = [s["path"] for s in d.get("sources") or []]
            src += [s["source"] for s in d.get("sqlite_dbs") or []]
            groups.append([(s if os.path.isabs(s) else os.path.join(base, s), filt) for s in src])
        return groups
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise AdvisorError("could not read manifest") from None


def make_groups(o):
    if bool(o.roots) == bool(o.manifest):
        raise AdvisorError("provide either root directories or --manifest")
    if o.manifest:
        if o.split_subdirs:
            raise AdvisorError("--split-subdirs cannot be combined with --manifest")
        groups = load_manifest(o.manifest)
    elif not o.split_subdirs:
        groups = [[(r, None)] for r in o.roots]
    else:
        groups = []
        for r in o.roots:
            root = os.path.abspath(r)
            fd = None
            try:
                fd = open_ro(os.path.realpath(root), os.O_DIRECTORY | os.O_NOFOLLOW)
                children = []
                direct = []
                with os.scandir(fd) as it:
                    for i, ent in enumerate(it):
                        if i >= o.max_inventory:
                            raise AdvisorError("too many entries while splitting directory")
                        if ent.is_symlink():
                            continue
                        if ent.is_dir(follow_symlinks=False):
                            children.append(os.path.join(root, ent.name))
                        elif ent.is_file(follow_symlinks=False):
                            direct.append(os.path.join(root, ent.name))
                if direct:
                    groups.append([(x, None) for x in sorted(direct)])
                groups.extend([[(x, None)] for x in sorted(children)])
            except OSError:
                raise AdvisorError("could not split input directory") from None
            finally:
                if fd is not None:
                    os.close(fd)
    if not groups:
        raise AdvisorError("no datasets found")
    if len(groups) > 10000:
        raise AdvisorError("too many datasets")
    return groups


def inside(path, root):
    try:
        return os.path.commonpath([os.path.realpath(path), os.path.realpath(root)]) == os.path.realpath(root)
    except ValueError:
        return False


def check_output(path, groups, o):
    for root in o.roots:
        if inside(path, root):
            raise AdvisorError("output must be outside scanned inputs")
    for g in groups:
        for src, _ in g:
            if inside(path, src):
                raise AdvisorError("output must be outside scanned inputs")
    if o.manifest and os.path.realpath(path) == os.path.realpath(o.manifest):
        raise AdvisorError("output must not overwrite the manifest")


def write_json(path, obj, force=False):
    data = json.dumps(obj, indent=2, ensure_ascii=True) + "\n"
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(prefix=".dedup-advisor-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(data)
        if force:
            os.replace(tmp, path)
        else:
            try:
                os.link(tmp, path)
            except FileExistsError:
                raise AdvisorError("output already exists; use --force to replace it") from None
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def least_busy_cpu(cpus):
    cpus = sorted(cpus)
    if len(cpus) == 1:
        return cpus[0]

    def snapshot():
        result = {}
        with open("/proc/stat", "r", encoding="ascii") as f:
            for line in f:
                parts = line.split()
                if parts and parts[0].startswith("cpu") and parts[0][3:].isdigit():
                    cpu = int(parts[0][3:])
                    if cpu in cpus_set:
                        values = [int(x) for x in parts[1:9]]
                        result[cpu] = (sum(values), values[3] + values[4])
        return result

    cpus_set = set(cpus)
    try:
        before = snapshot()
        time.sleep(0.05)
        after = snapshot()
    except (OSError, ValueError, IndexError):
        return cpus[0]

    def idle(cpu):
        if cpu not in before or cpu not in after:
            return -1.0
        total = after[cpu][0] - before[cpu][0]
        free = after[cpu][1] - before[cpu][1]
        return free / total if total > 0 else 0.0

    return max(cpus, key=idle)


def apply_limits():
    try:
        cpus = os.sched_getaffinity(0)
        if cpus:
            os.sched_setaffinity(0, {least_busy_cpu(cpus)})
    except (AttributeError, OSError):
        raise AdvisorError("could not restrict execution to one CPU") from None
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    limits = [MEMORY_CAP]
    if soft != resource.RLIM_INFINITY:
        limits.append(soft)
    if hard != resource.RLIM_INFINITY:
        limits.append(hard)
    cap = min(limits)
    resource.setrlimit(resource.RLIMIT_AS, (cap, hard))


def validate(o):
    rs = o.recordsize
    if rs < 512 or rs > 16 * 1024 * 1024 or rs & (rs - 1):
        raise AdvisorError("recordsize must be a power of two between 512 and 16M")
    if not math.isfinite(o.time_limit) or o.time_limit <= 0:
        raise AdvisorError("time limit must be positive")
    if not 100 <= o.max_entries <= 600000:
        raise AdvisorError("--max-entries must be between 100 and 600000")
    if not 1 <= o.max_inventory <= 200000:
        raise AdvisorError("--max-inventory must be between 1 and 200000")
    if o.full_below < 0:
        raise AdvisorError("--full-below must be non-negative")
    parse_version(o.openzfs_version)
    if o.host_ram is None:
        o.host_ram = host_ram()


def main(argv=None):
    o = build_parser().parse_args(argv)
    try:
        validate(o)
        apply_limits()
        start = time.monotonic()
        groups = make_groups(o)
        if o.output:
            check_output(o.output, groups, o)
            if os.path.lexists(o.output) and not o.force:
                raise AdvisorError("output already exists; use --force to replace it")
        if o.profiles_dir:
            check_output(o.profiles_dir, groups, o)
            if os.path.lexists(o.profiles_dir):
                if not o.force:
                    raise AdvisorError("profiles directory already exists")
                if os.path.islink(o.profiles_dir) or not os.path.isdir(o.profiles_dir):
                    raise AdvisorError("profiles directory is not a safe directory")
        datasets = [
            Dataset(i, g, o.sample_rate, o.mode)
            for i, g in enumerate(groups)
        ]
        if o.profile_only and len(datasets) != 1:
            raise AdvisorError("--profile-only requires exactly one dataset")
        budget = Budget(o.time_limit, o.max_read_bytes)
        remaining_setup = time.monotonic() - start
        budget.start = start
        budget.deadline -= remaining_setup
        scanner = Scanner(datasets, o, budget)
        results = scanner.run()
        usage = resource.getrusage(resource.RUSAGE_SELF)
        doc = {
            "schema": RESULT_SCHEMA,
            "rules_schema": "3.0",
            "target_openzfs": o.openzfs_version,
            "datasets": results,
            "run": {
                "elapsed_seconds": round(time.monotonic() - start, 3),
                "read_bytes": budget.read_bytes,
                "peak_rss_kib": usage.ru_maxrss,
                "stop_reason": budget.stop,
            },
        }
        if o.profiles_dir:
            os.makedirs(o.profiles_dir, mode=0o700, exist_ok=o.force)
            for r in results:
                dest = os.path.join(o.profiles_dir, r["dataset"] + ".json")
                check_output(dest, groups, o)
                write_json(dest, r["profile"], o.force)
        payload = results[0]["profile"] if o.profile_only else doc
        if o.output:
            write_json(o.output, payload, o.force)
        else:
            json.dump(payload, sys.stdout, indent=2, ensure_ascii=True)
            sys.stdout.write("\n")
        return 3 if any(not r["analysis"]["complete"] for r in results) else 0
    except AdvisorError as e:
        print(f"dedup_advisor: {e}", file=sys.stderr)
        return 2
    except (OSError, MemoryError):
        print("dedup_advisor: I/O or memory error", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("dedup_advisor: interrupted", file=sys.stderr)
        return 130
    except Exception:
        # Do not expose tracebacks: they can contain private paths or input values.
        print("dedup_advisor: internal error", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

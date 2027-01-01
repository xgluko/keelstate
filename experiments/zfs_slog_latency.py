#!/usr/bin/env python3
"""Measure a short, serial write+fsync burst on a mounted scratch ZFS dataset."""
import argparse
import math
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
import time


def measure(directory, count):
    durations = []
    with tempfile.NamedTemporaryFile(dir=directory, buffering=0) as f:
        for _ in range(count):
            block = os.urandom(4096)
            start = time.monotonic_ns()
            if f.write(block) != len(block):
                raise OSError("short write")
            os.fsync(f.fileno())
            durations.append((time.monotonic_ns() - start) / 1e6)
    return durations


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset")
    parser.add_argument("--count", type=int, default=50)
    args = parser.parse_args()
    if not 1 <= args.count <= 10000:
        parser.error("count must be between 1 and 10000")
    if "/" not in args.dataset or args.dataset.startswith("-"):
        parser.error("specify a child dataset")
    props = subprocess.check_output(
        ["zfs", "get", "-Hp", "-o", "property,value", "mountpoint,mounted,sync", args.dataset],
        text=True,
    )
    values = dict(row.split("\t", 1) for row in props.splitlines())
    directory = Path(values["mountpoint"])
    if values["mounted"] != "yes" or not directory.is_absolute() or not directory.is_mount():
        parser.error("expected a mounted ZFS dataset")
    if values["sync"] == "disabled":
        parser.error("sync is disabled")
    samples = measure(directory, args.count)
    print("ms", *samples)
    print(f"n={len(samples)} mean={statistics.mean(samples):.3f} "
          f"median={statistics.median(samples):.3f} "
          f"p95={sorted(samples)[math.ceil(0.95 * len(samples)) - 1]:.3f} ms")

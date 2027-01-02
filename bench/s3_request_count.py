#!/usr/bin/env python3
"""Count S3 requests per Keelstate operation against a local rclone S3 server.

Local only: starts `rclone serve s3` on 127.0.0.1, wraps s3_epoch.S3Client.request
with a counter and runs representative PITR / epoch operations. ZeroFS data-path
traffic (Rust) is not counted here.

Usage: python3 bench/s3_request_count.py [--files N] [--datasets N] [--json OUT]
"""
import argparse
import collections
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import pitr_lib  # noqa: E402
import s3_epoch  # noqa: E402

ACCESS_KEY = "local-count-access"
SECRET_KEY = "local-count-secret"
MASTER_KEY = "local-count-master-key"

# Cloudflare R2 list prices (USD). Storage price changed to 0.0185 GB-month.
PRICE_STORAGE_GB_MONTH = 0.0185
PRICE_CLASS_A_PER_M = 4.50
PRICE_CLASS_B_PER_M = 0.36


def classify(method, key, query):
    if method == "GET" and query and "list-type" in query:
        return "A", "LIST " + _shape(query.get("prefix", ""))
    if method in ("PUT", "POST"):
        return "A", "PUT " + _shape(key)
    if method == "DELETE":
        return "free", "DELETE " + _shape(key)
    return "B", method + " " + _shape(key)


def _shape(key):
    parts = []
    for seg in str(key).strip("/").split("/"):
        seg = re.sub(r"[0-9a-f]{8,}", "*", seg)
        seg = re.sub(r"\d{3,}", "#", seg)
        parts.append(seg)
    return "/".join(parts[-3:])


class Counter:
    def __init__(self):
        self.ops = collections.Counter()
        self.cls = collections.Counter()

    def reset(self):
        self.ops.clear()
        self.cls.clear()

    def snapshot(self):
        return {"total": sum(self.ops.values()), "class": dict(self.cls), "ops": dict(self.ops.most_common())}


COUNTER = Counter()
_orig_request = s3_epoch.S3Client.request


def _counting_request(self, method, key, *args, **kwargs):
    q = kwargs.get("query")
    c, label = classify(method, key, q)
    COUNTER.ops[label] += 1
    COUNTER.cls[c] += 1
    return _orig_request(self, method, key, *args, **kwargs)


s3_epoch.S3Client.request = _counting_request


def monthly_cost(class_a, class_b, stored_gb):
    """Estimate monthly R2 cost in USD (no free tier)."""
    return {
        "class_a_usd": class_a / 1e6 * PRICE_CLASS_A_PER_M,
        "class_b_usd": class_b / 1e6 * PRICE_CLASS_B_PER_M,
        "storage_usd": stored_gb * PRICE_STORAGE_GB_MONTH,
        "total_usd": class_a / 1e6 * PRICE_CLASS_A_PER_M + class_b / 1e6 * PRICE_CLASS_B_PER_M
        + stored_gb * PRICE_STORAGE_GB_MONTH,
    }


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Owner:
    def __init__(self, store, dataset):
        self.store, self.dataset = store, dataset

    def get_owner(self, dataset):
        return self.store.get_owner(dataset)


def write_tree(root, n, seed):
    root.mkdir(parents=True, exist_ok=True)
    for i in range(n):
        d = root / f"d{i % 8}"
        d.mkdir(exist_ok=True)
        (d / f"f{i}.txt").write_text(f"{seed}-{i}-" + "x" * (200 + i % 50))


def run(args):
    rclone = os.environ.get("RCLONE") or shutil.which("rclone") or "rclone"
    tmp = tempfile.mkdtemp(prefix="ks-s3count-")
    (Path(tmp) / "s3" / "bucket").mkdir(parents=True)
    port = _free_port()
    proc = subprocess.Popen([rclone, "serve", "s3", str(Path(tmp) / "s3"), "--addr", f"127.0.0.1:{port}",
                             "--auth-key", f"{ACCESS_KEY},{SECRET_KEY}", "--quiet"],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    res = {}
    try:
        client = s3_epoch.S3Client(f"http://127.0.0.1:{port}", "bucket", ACCESS_KEY, SECRET_KEY,
                                   region="us-east-1", timeout=5.0)
        deadline = time.monotonic() + 10
        while True:
            try:
                if client.request("GET", "probe")[0] == 404:
                    break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)
        estore = s3_epoch.EpochStore(client, base_prefix="ks")
        s3 = pitr_lib.MeteredS3(client)

        def measure(name, fn):
            COUNTER.reset()
            out = fn()
            res[name] = COUNTER.snapshot()
            return out

        ds = "ds0"
        rec, _ = measure("promote (first owner)", lambda: estore.promote_epoch(ds, "host-a"))
        epoch = int(rec["epoch"])
        store = pitr_lib.PitrStore(s3, "ks", ds, MASTER_KEY, "host-a", Owner(estore, ds))
        src = Path(tmp) / "src"
        write_tree(src, args.files, "v1")
        measure("snapshot full", lambda: store.snapshot(str(src), expected_epoch=epoch, full=True))
        measure("snapshot unchanged (idle)", lambda: store.snapshot(str(src), expected_epoch=epoch))
        (src / "d0" / "f0.txt").write_text("changed")
        measure("snapshot 1 file changed", lambda: store.snapshot(str(src), expected_epoch=epoch))
        def flush_ack():
            # grailctl flush: fence check before the ZeroFS flush, then the owner.json ack.
            cur = estore.get_owner(ds)
            try:
                return estore.record_flush(ds, "host-a", epoch, initial_owner=cur)
            except TypeError:  # older EpochStore without initial_owner
                return estore.record_flush(ds, "host-a", epoch)
        measure("flush ack (fence GET + record_flush)", flush_ack)
        measure("get_owner (idle fence check)", lambda: estore.get_owner(ds))
        measure("list_history", lambda: store.list_history())
        measure("restore verify_only", lambda: store.restore("latest", verify_only=True))
        measure("restore to dir", lambda: store.restore("latest", to_dir=str(Path(tmp) / "r1")))
        rec2, _ = measure("promote (takeover)", lambda: estore.promote_epoch(ds, "host-b", expect_epoch=epoch))

        def fleet():
            for i in range(1, args.datasets + 1):
                d = f"fleet{i}"
                r, _ = estore.promote_epoch(d, "host-a")
                st = pitr_lib.PitrStore(s3, "ks", d, MASTER_KEY, "host-a", Owner(estore, d))
                s = Path(tmp) / d
                write_tree(s, max(4, args.files // 4), d)
                st.snapshot(str(s), expected_epoch=int(r["epoch"]), full=True)
                st.snapshot(str(s), expected_epoch=int(r["epoch"]))
                cur = estore.get_owner(d)
                try:
                    estore.record_flush(d, "host-a", int(r["epoch"]), initial_owner=cur)
                except TypeError:
                    estore.record_flush(d, "host-a", int(r["epoch"]))
        measure(f"fleet x{args.datasets} (promote+full+idle snap+flush)", fleet)
        stored = sum(p.stat().st_size for p in (Path(tmp) / "s3").rglob("*") if p.is_file())
        res["_stored_bytes"] = stored
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmp, ignore_errors=True)
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--files", type=int, default=40)
    ap.add_argument("--datasets", type=int, default=5)
    ap.add_argument("--json")
    ap.add_argument("--estimate", nargs=3, type=float, metavar=("CLASS_A", "CLASS_B", "GB"),
                    help="only print a monthly cost estimate for given monthly counts and stored GB")
    a = ap.parse_args()
    if a.estimate:
        print(json.dumps(monthly_cost(*a.estimate), indent=2))
        return
    res = run(a)
    for k, v in res.items():
        if k.startswith("_"):
            continue
        print(f"{k:55s} total={v['total']:4d} {v['class']}")
        for op, n in v["ops"].items():
            print(f"      {n:4d}  {op}")
    if a.json:
        Path(a.json).write_text(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()

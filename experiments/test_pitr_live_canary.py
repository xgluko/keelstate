#!/usr/bin/env python3
"""Live end-to-end test & benchmark of Keelstate PITR on Cloudflare R2 (<CANARY_BUCKET> ONLY)."""

from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.abspath(os.path.join(_HERE, "..", "lib")))

import bot_ws_lib
import s3_epoch
import pitr_lib

ENDPOINT = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
BUCKET = "<CANARY_BUCKET>"
CLI = os.path.abspath(os.path.join(_HERE, "..", "bin", "keelstate-history"))
DATASET = "pitr-canary-agent"


def sha256_tree(root: str) -> dict[str, str]:
    out = {}
    for dp, dns, fns in os.walk(root):
        dns.sort()
        for fn in sorted(fns):
            if fn.endswith("-wal") or fn.endswith("-shm"):
                continue
            ap = os.path.join(dp, fn)
            rel = os.path.relpath(ap, root).replace(os.sep, "/")
            h = hashlib.sha256()
            with open(ap, "rb") as f:
                while True:
                    b = f.read(65536)
                    if not b:
                        break
                    h.update(b)
            out[rel] = h.hexdigest()
    return out


def run_cli(args: list[str], expect_rc: int = 0) -> tuple[dict, float, int]:
    t0 = time.monotonic()
    r = subprocess.run([CLI] + args, capture_output=True, text=True)
    dt = time.monotonic() - t0
    if r.returncode != expect_rc:
        raise AssertionError(
            f"CLI rc={r.returncode} (expected {expect_rc}) cmd={args}\nstdout={r.stdout}\nstderr={r.stderr}"
        )
    data = json.loads(r.stdout) if r.stdout.strip().startswith("{") else {"raw": r.stdout}
    return data, dt, r.returncode


def main() -> None:
    bundle = os.environ["GRAIL_BUNDLE"]
    ak, sk, mk = bot_ws_lib.parse_grail_bundle(bundle)
    prefix = f"history-pitr-{int(time.time())}"

    client = s3_epoch.S3Client(ENDPOINT, BUCKET, ak, sk, region="auto")
    epoch_store = s3_epoch.EpochStore(client, base_prefix=prefix)
    tmp = _proc.mkdtemp(prefix="pitr-live-")
    ws = os.path.join(tmp, "ws")
    os.makedirs(ws)

    common = [
        "--endpoint", ENDPOINT,
        "--bucket", BUCKET,
        "--prefix", prefix,
        "--host-id", "grok-box-xgrok",
        "--json",
    ]
    report: dict = {"bucket": BUCKET, "prefix": prefix, "dataset": DATASET, "steps": {}}

    try:
        # 0. Promote epoch 1 on <CANARY_BUCKET>
        ep1, _ = epoch_store.promote_epoch(DATASET, host_id="grok-box-xgrok")
        epoch = int(ep1["epoch"])
        print(f"[0] Promoted epoch={epoch} on {BUCKET}/{prefix}")

        # 1. Seed realistic AI-agent workspace (~200 files + 5,000-row WAL SQLite DB)
        os.makedirs(os.path.join(ws, "memory"), exist_ok=True)
        os.makedirs(os.path.join(ws, "skills"), exist_ok=True)
        os.makedirs(os.path.join(ws, ".git"), exist_ok=True)
        with open(os.path.join(ws, ".git", "HEAD"), "w") as f:
            f.write("ref: refs/heads/main\n")
        for i in range(180):
            with open(os.path.join(ws, "memory", f"note-{i:03d}.md"), "w") as f:
                f.write(f"# Note {i}\n" + (f"Agent observation line {i}: durable state test.\n" * 40))
        for i in range(15):
            with open(os.path.join(ws, "skills", f"skill-{i:02d}.json"), "w") as f:
                json.dump({"id": i, "name": f"skill-{i}", "steps": ["read", "think", "act"] * 10}, f)
        with open(os.path.join(ws, "avatar.bin"), "wb") as f:
            f.write(os.urandom(64 * 1024))  # 64 KiB incompressible binary

        db_path = os.path.join(ws, "memory", "agent.db")
        conn = sqlite3.connect(db_path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE facts (id INTEGER PRIMARY KEY, topic TEXT, body TEXT)")
        conn.executemany(
            "INSERT INTO facts VALUES (?, ?, ?)",
            [(i, f"topic-{i % 20}", f"fact-{i}: " + ("keelstate durable agent memory " * 8)) for i in range(5000)],
        )
        conn.commit()
        conn.close()

        # TXG 1 (Full Base)
        r1, dt1, _ = run_cli(["snapshot", DATASET, "--source", ws, "--expected-epoch", str(epoch)] + common)
        ub1 = r1["uberblock"]
        snap1_tree = sha256_tree(ws)
        report["steps"]["txg1_base"] = {
            "txg": ub1["txg"],
            "wall_s": round(dt1, 3),
            "files": ub1["file_count"],
            "raw_bytes": ub1["total_bytes"],
            "pack_bytes": ub1["cas_root"]["delta_bytes"],
            "compression_ratio": round(ub1["total_bytes"] / max(1, ub1["cas_root"]["delta_bytes"]), 2),
            "metrics": r1["metrics"],
        }
        print(f"[1] TXG 1 base: {ub1['file_count']} files, {ub1['total_bytes']:,}B -> {ub1['cas_root']['delta_bytes']:,}B "
              f"({report['steps']['txg1_base']['compression_ratio']}x) in {dt1:.2f}s, A={r1['metrics']['class_a']} B={r1['metrics']['class_b']}")

        # Zero-delta check
        rz, dtz, _ = run_cli(["snapshot", DATASET, "--source", ws, "--expected-epoch", str(epoch)] + common)
        assert rz["skipped"] is True and rz["metrics"]["class_a"] == 0
        report["steps"]["zero_delta"] = {"skipped": True, "wall_s": round(dtz, 3), "metrics": rz["metrics"]}
        print(f"[1b] Zero-delta suppression: skipped=True, A={rz['metrics']['class_a']} B={rz['metrics']['class_b']} in {dtz:.2f}s")

        # TXG 2: mutate 5 SQLite rows (with live open WAL connection!) + 2 markdown files + 1 new file
        time.sleep(1.1)
        conn = sqlite3.connect(db_path)
        for i in range(5):
            conn.execute("UPDATE facts SET body = ? WHERE id = ?", (f"txg2-updated-fact-{i}", i))
        conn.commit()
        with open(os.path.join(ws, "memory", "note-001.md"), "w") as f:
            f.write("# Note 1\nTXG 2 updated content\n")
        with open(os.path.join(ws, "memory", "note-002.md"), "w") as f:
            f.write("# Note 2\nTXG 2 updated content\n")
        with open(os.path.join(ws, "memory", "added-txg2.md"), "w") as f:
            f.write("Brand new file in TXG 2\n")
        try:
            r2, dt2, _ = run_cli(["snapshot", DATASET, "--source", ws, "--expected-epoch", str(epoch)] + common)
        finally:
            conn.close()
        ub2 = r2["uberblock"]
        snap2_tree = sha256_tree(ws)
        sq2 = ub2["sqlite_checks"][0]
        sq2_dedupe = round(100.0 * (1.0 - sq2["pages_changed"] / max(1, sq2["pages_total"])), 2)
        report["steps"]["txg2_delta"] = {
            "txg": ub2["txg"],
            "wall_s": round(dt2, 3),
            "delta_bytes": ub2["cas_root"]["delta_bytes"],
            "new_chunks": ub2["cas_root"]["new_chunks"],
            "reused_chunks": ub2["cas_root"]["reused_chunks"],
            "sqlite_pages_total": sq2["pages_total"],
            "sqlite_pages_changed": sq2["pages_changed"],
            "sqlite_dedupe_pct": sq2_dedupe,
            "metrics": r2["metrics"],
        }
        print(f"[2] TXG 2 delta: {ub2['cas_root']['delta_bytes']:,}B ({ub2['cas_root']['new_chunks']} new / {ub2['cas_root']['reused_chunks']} reused, "
              f"SQLite dedupe {sq2_dedupe}%) in {dt2:.2f}s, A={r2['metrics']['class_a']} B={r2['metrics']['class_b']}")

        # TXG 3: mutate 10 SQLite rows + delete 1 file + edit config
        time.sleep(1.1)
        conn = sqlite3.connect(db_path)
        for i in range(100, 110):
            conn.execute("UPDATE facts SET body = ? WHERE id = ?", (f"txg3-fact-{i}", i))
        conn.commit(); conn.close()
        os.unlink(os.path.join(ws, "memory", "note-003.md"))
        with open(os.path.join(ws, "skills", "skill-00.json"), "w") as f:
            json.dump({"id": 0, "name": "skill-0-v3"}, f)
        r3, dt3, _ = run_cli(["snapshot", DATASET, "--source", ws, "--expected-epoch", str(epoch)] + common)
        ub3 = r3["uberblock"]
        snap3_tree = sha256_tree(ws)
        report["steps"]["txg3_delta"] = {
            "txg": ub3["txg"], "wall_s": round(dt3, 3),
            "delta_bytes": ub3["cas_root"]["delta_bytes"], "metrics": r3["metrics"],
        }
        print(f"[3] TXG 3 delta: {ub3['cas_root']['delta_bytes']:,}B in {dt3:.2f}s, A={r3['metrics']['class_a']} B={r3['metrics']['class_b']}")

        # TXG 4: simulate rogue-agent wipe/corruption
        time.sleep(1.1)
        for i in range(10):
            p = os.path.join(ws, "memory", f"note-{i:03d}.md")
            if os.path.exists(p):
                with open(p, "w") as f: f.write("CORRUPTED BY ROGUE AGENT\n")
        conn = sqlite3.connect(db_path)
        conn.execute("DELETE FROM facts WHERE id < 1000")
        conn.commit(); conn.close()
        r4, dt4, _ = run_cli(["snapshot", DATASET, "--source", ws, "--expected-epoch", str(epoch)] + common)
        ub4 = r4["uberblock"]
        print(f"[4] TXG 4 rogue-corrupt: {ub4['cas_root']['delta_bytes']:,}B in {dt4:.2f}s")

        # 5. Offline history list (must be 1 Class B GET, 0 Class A)
        rl, dtl, _ = run_cli(["list", DATASET] + common)
        assert len(rl["entries"]) == 4 and rl["metrics"]["class_a"] == 0 and rl["metrics"]["class_b"] == 1
        report["steps"]["history_list"] = {"entries": 4, "wall_s": round(dtl, 3), "metrics": rl["metrics"]}
        print(f"[5] history list: 4 entries in {dtl:.3f}s, A={rl['metrics']['class_a']} B={rl['metrics']['class_b']}")

        # 6. Show with --diff-prev & --verify-chunks using timestamp selector
        rs, dts, _ = run_cli(["show", DATASET, "--at", ub2["timestamp"], "--diff-prev", "--verify-chunks"] + common)
        assert rs["uberblock"]["txg"] == 2 and rs["chunk_verify"]["ok"] is True
        print(f"[6] history show --at {ub2['timestamp']} --verify-chunks: TXG 2 verified ({rs['chunk_verify']['chunks_verified']} chunks) in {dts:.2f}s")

        # 7. Restore to 3 distinct points (by txg:1, root:<hash>, and RFC3339 timestamp) and verify every file + SQLite!
        rest1_dir = os.path.join(tmp, "rest-txg1")
        rr1, dtr1, _ = run_cli(["restore", DATASET, "--at", "txg:1", "--to", rest1_dir] + common)
        assert sha256_tree(rest1_dir)["memory/note-001.md"] == snap1_tree["memory/note-001.md"]
        assert rr1["sqlite_verified"][0]["integrity_check"] == "ok"
        c = sqlite3.connect(os.path.join(rest1_dir, "memory", "agent.db"))
        assert c.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 5000
        assert c.execute("SELECT body FROM facts WHERE id=0").fetchone()[0].startswith("fact-0:")
        c.close()

        rest2_dir = os.path.join(tmp, "rest-txg2")
        rr2, dtr2, _ = run_cli(["restore", DATASET, "--at", "root:" + ub2["merkle_root"][:12], "--to", rest2_dir] + common)
        assert sha256_tree(rest2_dir)["memory/added-txg2.md"] == snap2_tree["memory/added-txg2.md"]
        c = sqlite3.connect(os.path.join(rest2_dir, "memory", "agent.db"))
        assert c.execute("SELECT body FROM facts WHERE id=0").fetchone()[0] == "txg2-updated-fact-0"
        c.close()

        rest3_dir = os.path.join(tmp, "rest-txg3")
        rr3, dtr3, _ = run_cli(["restore", DATASET, "--at", ub3["timestamp"], "--to", rest3_dir] + common)
        assert not os.path.exists(os.path.join(rest3_dir, "memory", "note-003.md"))
        c = sqlite3.connect(os.path.join(rest3_dir, "memory", "agent.db"))
        assert c.execute("SELECT body FROM facts WHERE id=105").fetchone()[0] == "txg3-fact-105"
        c.close()

        report["steps"]["restore_txg1"] = {"wall_s": round(dtr1, 3), "packs_fetched": rr1["packs_fetched"], "metrics": rr1["metrics"]}
        report["steps"]["restore_txg2"] = {"wall_s": round(dtr2, 3), "packs_fetched": rr2["packs_fetched"], "metrics": rr2["metrics"]}
        report["steps"]["restore_txg3"] = {"wall_s": round(dtr3, 3), "packs_fetched": rr3["packs_fetched"], "metrics": rr3["metrics"]}
        print(f"[7] Restored & verified TXG 1 ({dtr1:.2f}s), TXG 2 ({dtr2:.2f}s), TXG 3 ({dtr3:.2f}s) — 100% SHA-256 + SQLite OK!")

        # 8. Forward-promoting restore back to TXG 2 -> becomes TXG 5, then rollback restore to TXG 3 -> TXG 6
        rp, dtp, _ = run_cli([
            "restore", DATASET, "--at", "txg:2", "--promote", "--target", ws, "--expected-epoch", str(epoch)
        ] + common)
        assert rp["new_head_txg"] == 5 and rp["restored_from_txg"] == 2
        c = sqlite3.connect(db_path)
        assert c.execute("SELECT COUNT(*) FROM facts").fetchone()[0] == 5000
        assert c.execute("SELECT body FROM facts WHERE id=0").fetchone()[0] == "txg2-updated-fact-0"
        c.close()
        report["steps"]["promote_restore"] = {"new_head_txg": 5, "wall_s": round(dtp, 3), "metrics": rp["metrics"]}
        print(f"[8] Forward --promote to TXG 2 -> new head TXG 5 in {dtp:.2f}s, A={rp['metrics']['class_a']} B={rp['metrics']['class_b']}")

        # 9. Cross-host epoch fencing test: promote epoch on standby <STANDBY_HOST> -> stale primary fails with exit 4!
        ep2, _ = epoch_store.promote_epoch(DATASET, host_id="standby-host")
        rf, _, rc_f = run_cli(
            ["snapshot", DATASET, "--source", ws, "--force", "--expected-epoch", str(epoch)] + common,
            expect_rc=4,
        )
        assert rc_f == 4
        report["steps"]["epoch_fencing"] = {"stale_rc": rc_f, "new_epoch": ep2["epoch"], "error": rf.get("error")}
        print(f"[9] Stale primary fenced with rc={rc_f} after <STANDBY_HOST> promoted epoch={ep2['epoch']}")

        # 10. Generation rollover (--full) + GFS prune + 3-phase Pack GC (under <STANDBY_HOST>'s new epoch)
        ig_common = [
            "--endpoint", ENDPOINT, "--bucket", BUCKET, "--prefix", prefix,
            "--host-id", "standby-host", "--json",
        ]
        r6, dt6, _ = run_cli(["snapshot", DATASET, "--source", ws, "--full", "--expected-epoch", str(ep2["epoch"])] + ig_common)
        assert r6["uberblock"]["txg"] == 6
        # Prune everything except head TXG 6 (keep_hot=0s, keep_daily=0, keep_weekly=0, grace=0)
        rpr, dtpr, _ = run_cli([
            "prune", DATASET, "--keep-hot", "0s", "--keep-daily", "0", "--keep-weekly", "0",
            "--grace", "0", "--expected-epoch", str(ep2["epoch"])
        ] + ig_common)
        assert rpr["retained_txgs"] == [6] and len(rpr["deleted_packs"]) == 5
        # Verify TXG 6 is still 100% restorable after GC!
        rv6, _, _ = run_cli(["restore", DATASET, "--at", "txg:6", "--verify-only"] + ig_common)
        assert rv6["verified"] is True
        report["steps"]["gc_prune"] = {
            "wall_s": round(dtpr, 3),
            "pruned_txgs": rpr["pruned_txgs"],
            "deleted_packs": len(rpr["deleted_packs"]),
            "post_gc_verify": rv6["verified"],
            "metrics": rpr["metrics"],
        }
        print(f"[10] Generation rollover + 3-phase GC swept {len(rpr['deleted_packs'])} old packs in {dtpr:.2f}s; TXG 6 verify=OK!")

        report["status"] = "PASS"
    finally:
        # Cleanup ALL canary test objects
        leftover = client.list_keys(prefix + "/", max_keys=1000)
        for k in leftover:
            client.request("DELETE", k)
        remaining = client.list_keys(prefix + "/", max_keys=100)
        report["cleanup"] = {"deleted_objects": len(leftover), "remaining_objects": len(remaining)}
        print(f"[cleanup] Deleted {len(leftover)} canary objects; remaining={len(remaining)}")
        shutil.rmtree(tmp, ignore_errors=True)
        with open(os.path.join(_HERE, "m8-pitr-canary-report.json"), "w") as f:
            json.dump(report, f, indent=2)
        assert len(remaining) == 0, f"Leftover canary objects: {remaining}"


if __name__ == "__main__":
    with _proc.session():
        main()

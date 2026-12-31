#!/usr/bin/env python3
"""Retention/GC tests for the optional SQLite lane. Local rclone S3 by default; --live uses <CANARY_BUCKET> only."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "lib"))
sys.path.insert(0, os.path.join(WT, "experiments"))
import s3_epoch
import sqlite_lane as sl
import sqlite_lane_gc as gc

PASSWORD = "sqlite-gc-test-password-123"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="Run against <CANARY_BUCKET> under a unique rpo-gc-* prefix")
    args = ap.parse_args()
    td = _proc.mkdtemp(prefix="grail-sqlite-gc-")
    s3 = None
    proxy = None
    live = None
    report = {"ok": False, "mode": "live" if args.live else "local", "tests": {}}
    try:
        if args.live:
            import live_rpo_r2 as live
            ak, sk, endpoint = live.load_r2_creds()
            prefix = "rpo-gc-" + time.strftime("%Y%m%d-%H%M%S", time.gmtime())
            proxy = live.R2CountingProxy(ak, sk, endpoint, live.BUCKET)
            bucket = live.BUCKET
            ep = f"http://127.0.0.1:{proxy.http_port}"
            use_ak, use_sk = "proxy-ak", "proxy-sk"
            report.update(bucket=bucket, prefix=prefix)
        else:
            from test_rpo_and_sqlite_lane import start_local_s3
            s3, ep = start_local_s3(os.path.join(td, "s3data"))
            prefix, bucket, use_ak, use_sk = "gc-test", "testbucket", "pocak", "pocsk"

        client = s3_epoch.S3Client(ep, bucket, use_ak, use_sk)
        store = s3_epoch.EpochStore(client, prefix)
        reg = os.path.join(td, "reg")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        env.update({
            "GRAIL_HOST_ID": "host-a", "GRAIL_R2_CONFIG": "none", "GRAIL_REGISTRY_DIR": reg,
            "GRAIL_RUNTIME_DIR": os.path.join(td, "run"), "GRAIL_R2_ENDPOINT": ep,
            "GRAIL_R2_BUCKET": bucket, "GRAIL_R2_PREFIX": prefix, "GRAIL_R2_REGION": "auto",
            "GRAIL_ALLOW_HTTP": "true", "AWS_ACCESS_KEY_ID": use_ak,
            "AWS_SECRET_ACCESS_KEY": use_sk, "ZEROFS_PASSWORD": PASSWORD,
        })
        from test_rpo_and_sqlite_lane import run_ctl

        db = os.path.join(td, "app.db")
        conn = sqlite3.connect(db)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA wal_autocheckpoint=0")
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        conn.commit()
        ds = "gcbot"
        lp = gc.lane_prefix(store, ds, "app.db")

        def ctl(action, *extra, host="host-a", epoch=1, expect=0, e=None):
            cmd = ["sqlite-lane", "--enable-sqlite-lane", "--dataset", ds, "--action", action]
            if epoch is not None:
                cmd += ["--epoch", str(epoch)]
            cmd += (["--init"] if action == "sync-once" else []) + list(extra) + ["--json"]
            rc, out, err = run_ctl(cmd, e if e is not None else dict(env, GRAIL_HOST_ID=host))
            assert rc == expect, (cmd, rc, out, err)
            return out

        def keys():
            return gc.list_all_keys(client, lp)

        def generations():
            return sorted({tuple(k[len(lp):].split("/")[:2]) for k in keys() if gc.LANE_KEY_RE.fullmatch(k[len(lp):])},
                          key=lambda x: (int(x[0].split("-")[1]), int(x[1].split("-")[1])))

        def gens():
            return [f"{a}/{b}" for a, b in generations()]

        seq = [0]
        def new_generation(host="host-a", epoch=1, auto=False):
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            seq[0] += 1
            conn.execute("INSERT INTO t VALUES (?, ?)", (seq[0], f"row-{seq[0]}"))
            conn.commit()
            extra = [] if auto else ["--no-auto-gc"]
            return ctl("sync-once", "--db", db, *extra, host=host, epoch=epoch)

        def test(name, fn):
            detail = fn()
            report["tests"][name] = {"status": "PASS", "detail": detail}
            print(f"[PASS] {name}: {detail}", flush=True)

        def fails(fn, reason=None):
            try:
                fn()
            except sl.SqliteLaneError as e:
                assert reason is None or e.reason == reason, (e.reason, str(e))
                return e
            raise AssertionError("expected SqliteLaneError")

        for _ in range(5):
            new_generation()
        original_first = generations()[0]
        assert len(generations()) == 5, gens()

        def orphan_and_isolation():
            # Residual WAL fragments of an interrupted earlier GC, plus unrelated objects.
            orphan = lp + "epoch-1/gen-000000/wal-00000000-00000001.z"
            unknown = lp + "README"
            other = gc.lane_prefix(store, ds, "other.db") + "epoch-1/gen-000001/base.db.z"
            other_ds = gc.lane_prefix(store, "other-ds", "app.db") + "epoch-1/gen-000001/base.db.z"
            for k in (orphan, unknown, other, other_ds):
                st, _, _ = client.request("PUT", k, body=b"x")
                assert st in (200, 201), st
            return orphan, unknown, other, other_ds

        orphan, unknown, other, other_ds = orphan_and_isolation()

        def no_owner():
            # sync-once --init created the owner record; remove it to test the missing-owner refusal.
            st, _, _ = client.request("DELETE", store.owner_key(ds))
            assert st in (200, 202, 204), st
            before = keys()
            out = ctl("gc", "--db-id", "app.db", expect=4)
            assert out["reason"] == "no_owner_record", out
            assert keys() == before
            return "missing owner record -> rc=4, nothing deleted"
        test("GC-01", no_owner)

        owner, _ = store.promote_epoch(ds, "host-a")
        assert int(owner["epoch"]) == 1

        def dry_run():
            before = keys()
            out = ctl("gc", "--db-id", "app.db", "--dry-run")
            assert out["keep_previous"] == 2 and out["dry_run"]
            assert out["deleted_objects"] == 0 and keys() == before
            assert len(out["candidate_generations"]) == 3, out
            return f"default N=2; dry run listed {len(out['candidate_generations'])} candidate generations, deleted 0"
        test("GC-02", dry_run)

        def default_gc():
            s0 = proxy.snapshot() if proxy else None
            out = ctl("gc", "--db-id", "app.db")
            assert out["deleted_objects"] == out["candidate_objects"] > 0, out
            assert gens() == [f"epoch-1/gen-{i:06d}" for i in (3, 4, 5)], gens()
            assert orphan not in keys()
            assert unknown in keys()
            assert gc.list_all_keys(client, other) == [other]
            assert gc.list_all_keys(client, other_ds) == [other_ds]
            again = ctl("gc", "--db-id", "app.db")
            assert again["deleted_objects"] == 0
            if proxy:
                report["default_gc_and_repeat_ops"] = proxy.delta(s0)
            return f"deleted {out['deleted_objects']} objects; kept generations 3,4,5; other DB/dataset and unknown object untouched; repeat deleted 0"
        test("GC-03", default_gc)

        def configured():
            cfg_path = os.path.join(td, "cfg.json")
            with open(cfg_path, "w") as f:
                json.dump({"sqlite_lane": {"enabled": True, "keep_previous": 1}}, f)
            out = ctl("gc", "--db-id", "app.db", "--dry-run", "--config", cfg_path)
            assert out["keep_previous"] == 1, out
            out = ctl("gc", "--db-id", "app.db", "--dry-run", e=dict(env, GRAIL_SQLITE_LANE_KEEP_PREVIOUS="0"))
            assert out["keep_previous"] == 0, out
            before = keys()
            ctl("gc", "--db-id", "app.db", "--keep-previous", "-1", expect=2)
            assert keys() == before
            out = ctl("gc", "--db-id", "app.db", "--keep-previous", "1")
            assert gens() == ["epoch-1/gen-000004", "epoch-1/gen-000005"], gens()
            return "config N=1, env N=0, negative N rejected; CLI N=1 kept generations 4,5"
        test("GC-04", configured)

        def head_corruption():
            head = lp + "epoch-1/gen-000005/base.db.z"
            st, _, saved = client.request("GET", head)
            assert st == 200
            client.request("PUT", head, body=b"corrupt")
            try:
                before = keys()
                fails(lambda: gc.gc_sqlite_lane(store, ds, "app.db", "host-a", 1, keep_previous=0, password=PASSWORD))
                assert keys() == before
            finally:
                client.request("PUT", head, body=saved)
            return "corrupt latest base -> GC refused, fallback generations preserved"
        test("GC-05", head_corruption)

        def new_epoch():
            rec, _ = store.promote_epoch(ds, "host-b")
            assert int(rec["epoch"]) == 2
            # New owner has not written yet: the newest previous generation is still needed by restore.
            out = ctl("gc", "--db-id", "app.db", "--keep-previous", "0", host="host-b", epoch=2)
            assert gens() == ["epoch-1/gen-000005"], gens()
            restored = os.path.join(td, "restore.db")
            r = sl.restore_sqlite_lane(store, ds, "app.db", restored, password=PASSWORD)
            assert r["epoch"] == 1 and r["generation"] == 5
            # Automatic GC after the new owner's first base snapshot.
            r = new_generation(host="host-b", epoch=2, auto=True)
            assert r["gc"]["ok"], r
            assert gens() == ["epoch-1/gen-000005", "epoch-2/gen-000001"], gens()
            r = new_generation(host="host-b", epoch=2, auto=True)
            r = new_generation(host="host-b", epoch=2, auto=True)
            assert gens() == [f"epoch-2/gen-{i:06d}" for i in (1, 2, 3)], gens()
            return "new epoch before first write kept previous epoch's latest; automatic GC then removed old epoch objects"
        test("GC-06", new_epoch)

        def deposed():
            before = keys()
            # Stale explicit epoch, another host with the new epoch, and implicit local state.
            out = ctl("gc", "--db-id", "app.db", "--keep-previous", "0", host="host-a", epoch=1, expect=4)
            assert out["reason"] == "fenced", out
            ctl("gc", "--db-id", "app.db", "--keep-previous", "0", host="host-a", epoch=2, expect=4)
            ctl("gc", "--db-id", "app.db", "--keep-previous", "0", host="host-b", epoch=1, expect=4)
            stale_reg = os.path.join(td, "stale-reg")
            os.makedirs(os.path.join(stale_reg, "sqlite_lane", ds), exist_ok=True)
            with open(os.path.join(stale_reg, "sqlite_lane", ds, "app.db.json"), "w") as f:
                json.dump({"epoch": 1, "db_id": "app.db", "generation": 5}, f)
            ctl("gc", "--db-id", "app.db", "--keep-previous", "0", host="host-a", epoch=None,
                e=dict(env, GRAIL_HOST_ID="host-a", GRAIL_REGISTRY_DIR=stale_reg), expect=4)
            empty_reg = os.path.join(td, "empty-reg")
            ctl("gc", "--db-id", "app.db", host="host-a", epoch=None,
                e=dict(env, GRAIL_HOST_ID="host-a", GRAIL_REGISTRY_DIR=empty_reg), expect=4)
            assert keys() == before
            return "deposed host (explicit and local-state epochs), wrong host, stale epoch -> no deletions; unknown epoch refused"
        test("GC-07", deposed)

        def mid_gc_takeover():
            # Simulate takeover after the first DELETE; every later delete must stop.
            real_request = client.request
            deletes = []
            state = {"taken": False}

            def wrapped(method, key="", *a, **kw):
                res = real_request(method, key, *a, **kw)
                if method == "DELETE":
                    deletes.append(key)
                    if not state["taken"]:
                        state["taken"] = True
                        client.request = real_request
                        try:
                            store.promote_epoch(ds, "host-c")
                        finally:
                            client.request = wrapped
                return res

            client.request = wrapped
            try:
                fails(lambda: gc.gc_sqlite_lane(store, ds, "app.db", "host-b", 2, keep_previous=0, password=PASSWORD), "fenced")
            finally:
                client.request = real_request
            assert len(deletes) == 1, deletes
            assert lp + "epoch-2/gen-000003/base.db.z" in keys()
            out = gc.gc_sqlite_lane(store, ds, "app.db", "host-c", 3, keep_previous=0, password=PASSWORD)
            assert gens() == ["epoch-2/gen-000003"], gens()
            restored = os.path.join(td, "restore-final.db")
            r = ctl("restore", "--db-id", "app.db", "--out", restored, host="host-c", epoch=None)
            c = sqlite3.connect(restored)
            try:
                rows = c.execute("SELECT id, v FROM t ORDER BY id").fetchall()
                integrity = c.execute("PRAGMA integrity_check").fetchone()[0]
            finally:
                c.close()
            expected = [(i, f"row-{i}") for i in range(1, seq[0] + 1)]
            assert rows == expected and integrity == "ok", (rows, expected, integrity)
            return f"takeover after 1st of several deletes stopped GC; new owner collected leftovers ({out['deleted_objects']} objects); restored {len(rows)}/{len(expected)} rows, integrity=ok"
        test("GC-08", mid_gc_takeover)

        def lost_state():
            sh = sl.SqliteLaneShipper(store, ds, "host-c", db, 2, db_id="app.db", password=PASSWORD)
            # Use the current owner's existing epoch by creating an initial generation, then lose state.
            sh = sl.SqliteLaneShipper(store, ds, "host-c", db, 3, db_id="app.db", password=PASSWORD)
            first = sh.sync_once()
            sh2 = sl.SqliteLaneShipper(store, ds, "host-c", db, 3, db_id="app.db", password=PASSWORD)
            second = sh2.sync_once()
            assert second["generation"] == first["generation"] + 1, (first, second)
            gc.gc_sqlite_lane(store, ds, "app.db", "host-c", 3, keep_previous=0, password=PASSWORD)
            assert gens() == [f"epoch-3/gen-{second['generation']:06d}"], gens()
            return "lost local state allocated a newer generation instead of overwriting; N=0 kept the current generation"
        test("GC-09", lost_state)

        if not args.live:
            def pagination():
                class Fake:
                    def __init__(self): self.calls = 0
                    def request(self, method, key="", body=b"", query=None, extra_headers=None):
                        self.calls += 1
                        if not (query or {}).get("continuation-token"):
                            xml = '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Contents><Key>p/a</Key></Contents><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken></ListBucketResult>'
                        else:
                            xml = '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Contents><Key>p/b</Key></Contents><IsTruncated>false</IsTruncated></ListBucketResult>'
                        return 200, None, xml.encode()
                assert gc.list_all_keys(Fake(), "p/") == ["p/a", "p/b"]
                class Bad(Fake):
                    def request(self, *a, **kw):
                        return 200, None, b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"
                fails(lambda: gc.list_all_keys(Bad(), "p/"))
                return "paginated listing collected all keys; incomplete pagination failed closed"
            test("GC-10", pagination)

        conn.close()
        report["ok"] = True
        if proxy:
            report["total_r2_ops"] = proxy.snapshot()
    finally:
        if proxy is not None and live is not None:
            proxy.close()
            deleted = live.cleanup_prefix(endpoint, live.BUCKET, prefix + "/", ak, sk)
            st, body = live.r2_raw_req("GET", endpoint, live.BUCKET, "", f"list-type=2&prefix={quote(prefix + '/', safe='')}", b"", ak, sk)
            rem = None
            if st == 200:
                rem = sum(1 for e in ET.fromstring(body).iter() if e.tag.rsplit("}", 1)[-1] == "Key")
            report["cleanup"] = {"deleted_objects": deleted, "remaining_objects": rem, "list_status": st}
            if rem != 0:
                report["ok"] = False
            print(f"Cleanup: {report['cleanup']}", flush=True)
            with open(os.path.join(WT, "experiments", "rpo-sqlite-gc-r2-report.json"), "w") as f:
                json.dump(report, f, indent=2)
        if s3 is not None:
            s3.terminate()
            try:
                s3.wait(timeout=5)
            except Exception:
                s3.kill()
                s3.wait()
        shutil.rmtree(td, ignore_errors=True)
    print(f"ALL {len(report['tests'])} GC TESTS PASSED" if report["ok"] else "GC TESTS FAILED")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

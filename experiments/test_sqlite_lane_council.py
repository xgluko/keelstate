
#!/usr/bin/env python3
"""Regression tests for the milestone-8 council findings R-01..R-04, R-06 and R-07 (SQLite lane).

Local rclone S3 by default. --live runs the R-01/R-02 scenarios against <CANARY_BUCKET> only,
under a unique rpo2-<timestamp>/ prefix, and removes everything under it afterwards.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.join(WT, "lib"))
sys.path.insert(0, os.path.join(WT, "experiments"))
import s3_epoch
import sqlite_lane_gc as gc

PASSWORD = "council-test-password-123"


def run_ctl(args, env, timeout=90):
    p = subprocess.run([sys.executable, GRAILCTL, *args], env=env, capture_output=True, text=True, timeout=timeout)
    out = json.loads(p.stdout) if p.stdout.strip() else {}
    return p.returncode, out, p.stderr


def make_db(path, rows):
    c = sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA wal_autocheckpoint=0")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    for i, v in rows:
        c.execute("INSERT INTO t VALUES (?, ?)", (i, v))
    c.commit()
    return c


def read_rows(path):
    c = sqlite3.connect(path)
    try:
        return c.execute("SELECT id, v FROM t ORDER BY id").fetchall()
    finally:
        c.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    args = ap.parse_args()
    td = _proc.mkdtemp(prefix="grail-sqlite-council-")
    s3 = None
    proxy = None
    live = None
    report = {"ok": False, "mode": "live" if args.live else "local", "tests": {}}
    try:
        if args.live:
            import live_rpo_r2 as live
            ak, sk, endpoint = live.load_r2_creds()
            prefix = "rpo2-" + time.strftime("%Y%m%d-%H%M%S", time.gmtime())
            proxy = live.R2CountingProxy(ak, sk, endpoint, live.BUCKET)
            bucket, use_ak, use_sk = live.BUCKET, "proxy-ak", "proxy-sk"
            ep = f"http://127.0.0.1:{proxy.http_port}"
            report.update(bucket=bucket, prefix=prefix)
        else:
            from test_rpo_and_sqlite_lane import start_local_s3
            s3, ep = start_local_s3(os.path.join(td, "s3data"))
            prefix, bucket, use_ak, use_sk = "council", "testbucket", "pocak", "pocsk"

        client = s3_epoch.S3Client(ep, bucket, use_ak, use_sk)
        store = s3_epoch.EpochStore(client, prefix)

        def env_for(host, reg=None, **extra):
            e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
            e.update({
                "GRAIL_HOST_ID": host, "GRAIL_R2_CONFIG": "none",
                "GRAIL_REGISTRY_DIR": reg or os.path.join(td, "reg-" + host),
                "GRAIL_RUNTIME_DIR": os.path.join(td, "run"), "GRAIL_R2_ENDPOINT": ep,
                "GRAIL_R2_BUCKET": bucket, "GRAIL_R2_PREFIX": prefix, "GRAIL_R2_REGION": "auto",
                "GRAIL_ALLOW_HTTP": "true", "AWS_ACCESS_KEY_ID": use_ak,
                "AWS_SECRET_ACCESS_KEY": use_sk, "ZEROFS_PASSWORD": PASSWORD,
            })
            e.update(extra)
            return e

        def lane(ds, action, *extra, host="host-a", env=None):
            cmd = ["sqlite-lane", "--enable-sqlite-lane", "--dataset", ds, "--action", action, *extra, "--json"]
            return run_ctl(cmd, env or env_for(host))

        def lane_keys(ds, db_id):
            return gc.list_all_keys(client, gc.lane_prefix(store, ds, db_id))

        def test(name, fn):
            detail = fn()
            report["tests"][name] = {"status": "PASS", "detail": detail}
            print(f"[PASS] {name}: {detail}", flush=True)

        def r01():
            ds = "r01"
            # host-a owned epoch 1 and shipped a database, then lost local state.
            db_a = os.path.join(td, "r01-a.db")
            ca = make_db(db_a, [(1, "A-OLD")])
            rc, out, err = lane(ds, "sync-once", "--db", db_a, "--init", host="host-a")
            assert rc == 0, (rc, out, err)
            ca.close()
            # host-b takes over (epoch 2) and ships fresh data.
            rec, _ = store.promote_epoch(ds, "host-b")
            assert int(rec["epoch"]) == 2
            db_b = os.path.join(td, "r01-b.db")
            cb = make_db(db_b, [(1, "B-LIVE")])
            rc, out, err = lane(ds, "sync-once", "--db", db_b, host="host-b")
            assert rc == 0 and out["epoch"] == 2, (rc, out, err)
            cb.execute("INSERT INTO t VALUES (2, 'B-LIVE-2')")
            cb.commit()
            rc, out, err = lane(ds, "sync-once", "--db", db_b, host="host-b")
            assert rc == 0, (rc, out, err)
            cb.close()

            # Council scenario: stale host-a, no --epoch, no local state, stale DB copy.
            stale_reg = os.path.join(td, "r01-stale-reg")
            before = lane_keys(ds, "r01-a.db")
            rc, out, err = lane(ds, "sync-once", "--db", db_a, env=env_for("host-a", stale_reg))
            assert rc == 4 and out.get("reason") == "fenced", (rc, out, err)
            assert lane_keys(ds, "r01-a.db") == before, "stale writer uploaded objects"
            rc, out, err = lane(ds, "watch", "--db", db_a, "--max-cycles", "1", env=env_for("host-a", stale_reg))
            assert rc == 4, (rc, out, err)
            assert lane_keys(ds, "r01-a.db") == before
            restored = os.path.join(td, "r01-restored.db")
            rc, out, err = lane(ds, "restore", "--db-id", "r01-b.db", "--out", restored, host="host-b")
            assert rc == 0, (rc, out, err)
            assert read_rows(restored) == [(1, "B-LIVE"), (2, "B-LIVE-2")], read_rows(restored)
            epochs = sorted({k.split("/")[-3] for k in before})
            return (f"stale host-a without state: sync-once and watch rc=4 fenced, no objects written; "
                    f"restore kept B-LIVE rows; keys before={len(before)} epochs={epochs}")
        test("R-01", r01)

        def r01_init():
            ds = "r01init"
            db = os.path.join(td, "init.db")
            make_db(db, [(1, "x")]).close()
            rc, out, err = lane(ds, "sync-once", "--db", db, host="host-a")
            assert rc == 4 and out.get("reason") == "no_owner_record", (rc, out, err)
            assert store.get_owner(ds)[0] is None
            assert lane_keys(ds, "init.db") == []
            rc, out, err = lane(ds, "sync-once", "--db", db, "--epoch", "3", "--init", host="host-a")
            assert rc == 4, (rc, out, err)
            assert store.get_owner(ds)[0] is None
            rc, out, err = lane(ds, "sync-once", "--db", db, "--init", host="host-a")
            assert rc == 0 and out["epoch"] == 1, (rc, out, err)
            owner, _ = store.get_owner(ds)
            assert owner["owner"] == "host-a" and int(owner["epoch"]) == 1, owner
            # Another host cannot --init over an existing owner.
            rc, out, err = lane(ds, "sync-once", "--db", db, "--init", host="host-b",
                               env=env_for("host-b", os.path.join(td, "init-b")))
            assert rc == 4 and out.get("reason") == "fenced", (rc, out, err)
            # Confirmed owner without local epoch may continue without --epoch.
            rc, out, err = lane(ds, "sync-once", "--db", db, env=env_for("host-a", os.path.join(td, "init-fresh")))
            assert rc == 0 and out["epoch"] == 1, (rc, out, err)
            return "no owner and no --init -> rc=4 no_owner_record, nothing written, no epoch invented; --init creates epoch 1 for this host; other host --init rc=4"
        test("R-01-init", r01_init)

        def r02():
            ds = "r02"
            db = os.path.join(td, "r02.db")
            c = make_db(db, [(1, "one")])
            reg = os.path.join(td, "r02-reg")
            rc, out, err = lane(ds, "sync-once", "--db", db, "--init", env=env_for("host-a", reg))
            assert rc == 0, (rc, out, err)
            state = os.path.join(reg, "workspaces", ds, "state.json")
            os.makedirs(os.path.dirname(state), exist_ok=True)
            with open(state, "w") as f:
                json.dump({"epoch": 1}, f)
            rec, _ = store.promote_epoch(ds, "host-b")
            assert int(rec["epoch"]) == 2
            before = lane_keys(ds, "r02.db")
            # No new commits: previously returned rc=0 noop.
            rc, out, err = lane(ds, "sync-once", "--db", db, env=env_for("host-a", reg))
            assert rc == 4 and out.get("reason") == "fenced", (rc, out, err)
            c.execute("INSERT INTO t VALUES (2, 'two')")
            c.commit()
            rc, out, err = lane(ds, "sync-once", "--db", db, env=env_for("host-a", reg))
            assert rc == 4, (rc, out, err)
            rc, out, err = lane(ds, "watch", "--db", db, "--max-cycles", "2", "--interval-secs", "0.2",
                               env=env_for("host-a", reg))
            assert rc == 4, (rc, out, err)
            assert lane_keys(ds, "r02.db") == before
            c.close()
            return "deposed host with stale state.json epoch 1: sync-once (noop and dirty) and watch rc=4, nothing written"
        test("R-02", r02)

        if args.live:
            report["ok"] = all(t["status"] == "PASS" for t in report["tests"].values())
            return 0 if report["ok"] else 1

        def r03():
            ds = "r03"
            real_dir = os.path.join(td, "real")
            link_dir = os.path.join(td, "links")
            os.makedirs(real_dir)
            os.makedirs(link_dir)
            real = os.path.join(real_dir, "app.db")
            c = make_db(real, [(1, "one")])
            link = os.path.join(link_dir, "app.db")
            os.symlink(real, link)
            rc, out, err = lane(ds, "sync-once", "--db", link, "--init", "--db-id", "app.db")
            assert rc == 0, (rc, out, err)
            c.execute("INSERT INTO t VALUES (2, 'two')")
            c.commit()
            assert os.path.exists(real + "-wal") and not os.path.lexists(link + "-wal")
            rc, out, err = lane(ds, "sync-once", "--db", link, "--db-id", "app.db")
            assert rc == 0 and out["action"] == "wal_delta" and out["frames_shipped"] >= 1, (rc, out, err)
            restored = os.path.join(td, "r03-restored.db")
            rc, out, err = lane(ds, "restore", "--db-id", "app.db", "--out", restored)
            assert rc == 0 and read_rows(restored) == [(1, "one"), (2, "two")], (rc, out, read_rows(restored))
            # Default db_id derives from the real file name, same as the direct path.
            rc, out, err = lane(ds, "status", "--db", link)
            assert rc == 0 and out["db_id"] == "app.db", out
            # A symlink whose name differs from its target keeps the logical db_id.
            alias = os.path.join(link_dir, "alias.db")
            os.symlink(real, alias)
            rc, out, err = lane(ds, "status", "--db", alias)
            assert rc == 0 and out["db_id"] == "alias.db", out
            c.close()
            return "symlinked DB ships wal_delta for commits in the real -wal; restore has both rows"
        test("R-03", r03)

        def r04():
            ds = "r04"
            db = os.path.join(td, "r04.db")
            c = make_db(db, [(1, "g1")])
            reg = os.path.join(td, "r04-reg")
            e = env_for("host-a", reg)
            rc, out, err = lane(ds, "sync-once", "--db", db, "--init", "--no-auto-gc", env=e)
            assert rc == 0 and out["generation"] == 1, (rc, out, err)
            state_file = os.path.join(reg, "sqlite_lane", ds, "r04.db.json")
            with open(state_file) as f:
                gen1_state = json.load(f)
            for g in range(2, 7):
                c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                c.execute("INSERT INTO t VALUES (?, ?)", (g, f"g{g}"))
                c.commit()
                rc, out, err = lane(ds, "sync-once", "--db", db, "--no-auto-gc", env=e)
                assert rc == 0 and out["generation"] == g, (g, rc, out, err)
            rc, out, err = lane(ds, "gc", "--db-id", "r04.db", env=e)
            assert rc == 0, (rc, out, err)
            # Rewind local lane state to generation 1.
            with open(state_file, "w") as f:
                json.dump(gen1_state, f)
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            c.execute("INSERT INTO t VALUES (7, 'LIVE-NEW')")
            c.commit()
            rc, out, err = lane(ds, "sync-once", "--db", db, "--no-auto-gc", env=e)
            assert rc == 0 and out["generation"] == 7, (rc, out, err)
            restored = os.path.join(td, "r04-restored.db")
            rc, out, err = lane(ds, "restore", "--db-id", "r04.db", "--out", restored, env=e)
            rows = read_rows(restored)
            assert rc == 0 and out["generation"] == 7 and rows[-1] == (7, "LIVE-NEW"), (rc, out, rows)

            # Same rewind, but the next sync is an incremental WAL delta rather than a checkpoint.
            with open(state_file) as f:
                cur = json.load(f)
            c.execute("INSERT INTO t VALUES (8, 'LIVE-DELTA')")
            c.commit()
            rewound = dict(cur, generation=1)
            with open(state_file, "w") as f:
                json.dump(rewound, f)
            rc, out, err = lane(ds, "sync-once", "--db", db, "--no-auto-gc", env=e)
            assert rc == 0 and out["generation"] == 8 and out["action"] in ("base_snapshot", "base_and_wal"), (rc, out, err)
            rc, out, err = lane(ds, "restore", "--db-id", "r04.db", "--out", restored, env=e)
            rows = read_rows(restored)
            assert rc == 0 and rows[-1] == (8, "LIVE-DELTA"), (rc, out, rows)
            c.close()
            return "state rewound to generation 1 after generations 1..6: next base became generation 7; rewound delta became generation 8; restore returned LIVE-NEW and LIVE-DELTA"
        test("R-04", r04)

        def r06():
            ds = "r06"
            db = os.path.join(td, "r06.db")
            make_db(db, [(1, "one")]).close()
            for bad in ("0", "-1"):
                rc, out, err = lane(ds, "watch", "--db", db, "--max-cycles", "1", "--verify-owner-every", bad, "--init")
                assert rc == 2 and out.get("reason") == "invalid_args", (bad, rc, out, err)
            rc, out, err = lane(ds, "watch", "--db", db, "--max-cycles", "1", "--verify-owner-secs", "0", "--init")
            assert rc == 2, (rc, out, err)
            assert store.get_owner(ds)[0] is None

            # Transient S3 failure during watch must not end it.
            rc, out, err = lane(ds, "sync-once", "--db", db, "--init")
            assert rc == 0, (rc, out, err)
            import threading
            from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
            hits = {"n": 0}

            class Flaky(BaseHTTPRequestHandler):
                def _proxy(self):
                    hits["n"] += 1
                    if 3 <= hits["n"] <= 8:
                        self.send_response(503)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    length = int(self.headers.get("Content-Length") or 0)
                    body = self.rfile.read(length) if length else None
                    import urllib.request, urllib.error
                    req = urllib.request.Request(ep + self.path, data=body, method=self.command,
                                                 headers={k: v for k, v in self.headers.items() if k.lower() not in ("accept-encoding", "connection")})
                    try:
                        resp = urllib.request.urlopen(req, timeout=20)
                        status, data, hdrs = resp.status, resp.read(), resp.headers
                    except urllib.error.HTTPError as ex:
                        status, data, hdrs = ex.code, ex.read(), ex.headers
                    self.send_response(status)
                    for k, v in hdrs.items():
                        if k.lower() in ("etag", "content-type"):
                            self.send_header(k, v)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)

                do_GET = do_PUT = do_DELETE = do_HEAD = do_POST = _proxy

                def log_message(self, *a):
                    pass

            srv = ThreadingHTTPServer(("127.0.0.1", 0), Flaky)
            th = threading.Thread(target=srv.serve_forever, daemon=True)
            th.start()
            try:
                port = srv.server_address[1]
                e = env_for("host-a", os.path.join(td, "r06-reg"), GRAIL_R2_ENDPOINT=f"http://127.0.0.1:{port}")
                rc, out, err = lane(ds, "watch", "--db", db, "--max-cycles", "4", "--interval-secs", "0.3",
                                    "--verify-owner-secs", "0.2", env=e)
            finally:
                srv.shutdown()
            assert rc == 0 and out["cycles"] == 4 and out["transient_errors"] >= 1, (rc, out, err)
            return f"--verify-owner-every 0/-1 and --verify-owner-secs 0 rejected rc=2; watch survived injected S3 503s (transient_errors={out['transient_errors']}, cycles=4)"
        test("R-06", r06)

        def r07():
            cfg = os.path.join(td, "cfg.json")
            base = ["sqlite-lane", "--dataset", "r07", "--action", "status", "--db", "/tmp/x.db", "--json"]
            with open(cfg, "w") as f:
                json.dump({"sqlite_lane": {"enabled": True, "interval_secs": 2.5},
                           "datasets": [{"id": "r07", "sqlite_lane": {"enabled": False}}]}, f)
            rc, out, err = run_ctl(base + ["--config", cfg], env_for("host-a"))
            assert rc == 2 and out.get("reason") == "sqlite_lane_disabled", (rc, out, err)
            with open(cfg, "w") as f:
                json.dump({"sqlite_lane": {"enabled": True, "interval_secs": "2.5"}}, f)
            rc, out, err = run_ctl(base + ["--config", cfg], env_for("host-a"))
            assert rc == 0, (rc, out, err)
            rc, out, err = run_ctl(base + ["--config", cfg], env_for("host-a", GRAIL_SQLITE_LANE_ENABLED="false"))
            assert rc == 2 and out.get("reason") == "sqlite_lane_disabled", (rc, out, err)
            rc, out, err = run_ctl(["cadence", "--dataset", "r07", "--config", cfg, "--json"], env_for("host-a"))
            assert rc in (0, 7), (rc, out, err)
            with open(cfg, "w") as f:
                json.dump({"sqlite_lane": {"enabled": False}}, f)
            rc, out, err = run_ctl(base + ["--config", cfg, "--enable-sqlite-lane"], env_for("host-a"))
            assert rc == 0, (rc, out, err)
            with open(cfg, "w") as f:
                json.dump({"sqlite_lane": {"enabled": True, "interval_secs": "abc"}}, f)
            rc, out, err = run_ctl(base + ["--config", cfg], env_for("host-a"))
            assert rc == 2 and out.get("reason") == "invalid_config", (rc, out, err)
            return "dataset enabled=false and env false override global true; CLI flag enables; interval_secs 2.5 and '2.5' accepted; invalid value rc=2"
        test("R-07", r07)

        report["ok"] = all(t["status"] == "PASS" for t in report["tests"].values())
        return 0 if report["ok"] else 1
    except Exception as e:
        report["error"] = repr(e)
        raise
    finally:
        if proxy is not None and live is not None:
            proxy.close()
            deleted = live.cleanup_prefix(endpoint, live.BUCKET, prefix + "/", ak, sk)
            st, body = live.r2_raw_req("GET", endpoint, live.BUCKET, "", f"list-type=2&prefix={quote(prefix + '/', safe='')}", b"", ak, sk)
            rem = None
            if st == 200:
                rem = sum(1 for el in ET.fromstring(body).iter() if el.tag.rsplit("}", 1)[-1] == "Key")
            report["cleanup"] = {"deleted_objects": deleted, "remaining_objects": rem, "list_status": st}
            report["total_r2_ops"] = proxy.snapshot()
            if rem != 0:
                report["ok"] = False
            print(f"Cleanup: {report['cleanup']}", flush=True)
            with open(os.path.join(WT, "experiments", "rpo2-council-r2-report.json"), "w") as f:
                json.dump(report, f, indent=2)
        if s3 is not None:
            s3.terminate()
            try:
                s3.wait(timeout=5)
            except Exception:
                s3.kill()
                s3.wait()
        shutil.rmtree(td, ignore_errors=True)
        n = len(report["tests"])
        print(f"ALL {n} COUNCIL TESTS PASSED" if report["ok"] else f"COUNCIL TESTS FAILED {report.get('error', '')}", flush=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

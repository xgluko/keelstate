#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) benchmark for the optional near-real-time SQLite WAL lane.

Measures:
  1. Sustained write rate (1 tx/s, 1 KB payload) over N windows of 60 s at 5 s sync interval -> exact Class A/hr, Class B/hr, bytes/PUT.
  2. Idle 60 s window (no writes) -> measure Class A and owner-check Class B requests.
  3. n=5 live SIGKILL crash-durability & RPO trials on R2 (writer at 4 tx/s, shipper at 5 s interval,
     randomized kill timing across the 5 s cycle) -> exact RPO (s), restore latency (ms), PRAGMA integrity_check == ok.

Safety: <CANARY_BUCKET> ONLY, prefix rpo3-<ts>/, full cleanup in finally.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import argparse
import datetime
import json
import os
import random
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(WT, "bin", "grailctl")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from live_rpo_r2 import R2CountingProxy, cleanup_prefix, load_r2_creds, r2_raw_req, BUCKET

N_SIGKILL = 5
SYNC_INTERVAL = 5.0
SUSTAINED_SECS = 60.0
IDLE_SECS = 60.0


def run_ctl(args, env, timeout=60):
    p = subprocess.run([sys.executable, GRAILCTL, *args], env=env, capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError(f"grailctl {args} failed rc={p.returncode}: {p.stdout} {p.stderr}")
    return json.loads(p.stdout)


def make_env(proxy_port, prefix, reg, run_d):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    e.update({
        "GRAIL_HOST_ID": "rpo-sqlite-bench",
        "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": reg,
        "GRAIL_RUNTIME_DIR": run_d,
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": BUCKET,
        "GRAIL_R2_REGION": "auto",
        "GRAIL_R2_PREFIX": prefix,
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "proxy-ak",
        "AWS_SECRET_ACCESS_KEY": "proxy-sk",
        "ZEROFS_PASSWORD": "rpo-sqlite-bench-password-2026",
    })
    return e


SCRIPT_PROCS = []


def stop_all():
    for p in SCRIPT_PROCS:
        if p.poll() is None:
            p.kill()
        try:
            p.wait(timeout=5)
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser(description="Live <CANARY_BUCKET> benchmark of the SQLite lane")
    ap.add_argument("--windows", type=int, default=3, help="Number of sustained write windows (default 3)")
    ap.add_argument("--window-secs", type=float, default=SUSTAINED_SECS)
    ap.add_argument("--idle-secs", type=float, default=IDLE_SECS)
    ap.add_argument("--out", default=os.path.join(WT, "experiments", "rpo3-sqlite-lane-r2-report.json"))
    args = ap.parse_args()
    if args.windows < 1 or args.window_secs <= 0 or args.idle_secs <= 0:
        ap.error("windows, window-secs and idle-secs must be positive")
    if BUCKET != "<CANARY_BUCKET>":
        raise SystemExit("refusing to run outside <CANARY_BUCKET>")

    ak, sk, endpoint = load_r2_creds()
    ts = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    prefix = f"rpo3-{ts}"
    tmpdir = _proc.mkdtemp(prefix="grail-sqlite-r2-")
    proxy = R2CountingProxy(ak, sk, endpoint, BUCKET)
    git = subprocess.run(["git", "-C", WT, "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    report = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "bucket": BUCKET,
        "prefix": prefix,
        "commit": git.stdout.strip(),
        "sync_interval_secs": SYNC_INTERVAL,
        "ok": False,
    }
    log_path = os.path.join(tmpdir, "shipper.log")
    log = open(log_path, "w")

    def start(cmd_or_code, **kw):
        p = _proc.spawn(cmd_or_code, **kw)
        SCRIPT_PROCS.append(p)
        return p

    try:
        reg = os.path.join(tmpdir, "reg")
        run_d = os.path.join(tmpdir, "run")
        os.makedirs(reg, exist_ok=True)
        os.makedirs(run_d, exist_ok=True)
        env = make_env(proxy.http_port, prefix, reg, run_d)

        db_cost = os.path.join(tmpdir, "agent_memory.db")
        c = sqlite3.connect(db_cost)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA wal_autocheckpoint=0")
        c.execute("CREATE TABLE turns(id INTEGER PRIMARY KEY, ts REAL, body TEXT)")
        c.execute("INSERT INTO turns VALUES (0, ?, ?)", (time.time(), "seed-" + "a" * 512))
        c.commit()
        c.close()

        # Initial base snapshot and explicit creation of the first owner record (counted separately).
        s_init = proxy.snapshot()
        init_res = run_ctl(
            ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "cost-bot", "--action", "sync-once",
             "--db", db_cost, "--init", "--json"],
            env,
        )
        init_delta = proxy.delta(s_init)

        writer_code = f"""
import sqlite3, time
c = sqlite3.connect({db_cost!r}, timeout=10.0)
c.execute('PRAGMA journal_mode=WAL')
c.execute('PRAGMA wal_autocheckpoint=0')
seq = 0
while True:
    seq += 1
    c.execute('INSERT INTO turns VALUES (?, ?, ?)', (seq, time.time(), 'msg-' + ('x' * 1024)))
    c.commit()
    time.sleep(1.0)
"""

        def watch_cmd(ds, db, init=False):
            cmd = [
                sys.executable, GRAILCTL, "sqlite-lane", "--enable-sqlite-lane",
                "--dataset", ds, "--action", "watch", "--db", db,
                "--epoch", "1", "--interval-secs", str(SYNC_INTERVAL),
                "--verify-owner-secs", "60", "--json",
            ]
            if init:
                cmd.append("--init")
            return cmd

        s_start = proxy.snapshot()
        sh_proc = start(watch_cmd("cost-bot", db_cost), env=env, stdout=log, stderr=log)
        # Let the watcher start and settle before measuring.
        time.sleep(SYNC_INTERVAL + 1.0)
        startup_delta = proxy.delta(s_start)
        if sh_proc.poll() is not None:
            raise RuntimeError("shipper exited during startup: " + open(log_path).read())

        windows = []
        c = sqlite3.connect(db_cost)
        w_proc = start([sys.executable, "-c", writer_code])
        for w in range(args.windows):
            s0 = proxy.snapshot()
            n0 = c.execute("SELECT COUNT(*) FROM turns").fetchone()[0]
            t0 = time.monotonic()
            time.sleep(args.window_secs)
            elapsed = time.monotonic() - t0
            delta = proxy.delta(s0)
            n1 = c.execute("SELECT COUNT(*) FROM turns").fetchone()[0]
            if sh_proc.poll() is not None or w_proc.poll() is not None:
                raise RuntimeError("shipper or writer exited during sustained window: " + open(log_path).read())
            win = {
                "window": w + 1,
                "duration_secs": round(elapsed, 2),
                "transactions": n1 - n0,
                "delta": delta,
                "class_a_per_hour": round(delta["class_a"] * 3600.0 / elapsed, 1),
                "class_b_per_hour": round(delta["class_b"] * 3600.0 / elapsed, 1),
            }
            windows.append(win)
            print(f"[sustained window {w+1}/{args.windows}] {elapsed:.1f}s tx={n1-n0} "
                  f"A={delta['class_a']} (put={delta['put']}, list={delta['list']}) B={delta['class_b']} "
                  f"-> {win['class_a_per_hour']} A/hr, {win['class_b_per_hour']} B/hr", flush=True)
        w_proc.terminate()
        w_proc.wait(timeout=5)

        time.sleep(SYNC_INTERVAL + 2.0)  # let last dirty frame ship
        s_idle = proxy.snapshot()
        t_idle = time.monotonic()
        time.sleep(args.idle_secs)
        idle_elapsed = time.monotonic() - t_idle
        idle_delta = proxy.delta(s_idle)
        if sh_proc.poll() is not None:
            raise RuntimeError("shipper exited during idle window: " + open(log_path).read())
        sh_proc.send_signal(signal.SIGINT)
        try:
            sh_proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sh_proc.kill()
            sh_proc.wait()
        c.close()

        total_secs = sum(w["duration_secs"] for w in windows)
        total_a = sum(w["delta"]["class_a"] for w in windows)
        total_b = sum(w["delta"]["class_b"] for w in windows)
        total_put = sum(w["delta"]["put"] for w in windows)
        total_list = sum(w["delta"]["list"] for w in windows)
        total_up = sum(w["delta"]["bytes_up"] for w in windows)
        a_hr = round(total_a * 3600.0 / total_secs, 1)
        b_hr = round(total_b * 3600.0 / total_secs, 1)
        report["sustained_write"] = {
            "write_rate_tx_per_sec": 1.0,
            "n_windows": len(windows),
            "duration_secs": round(total_secs, 2),
            "init_delta": init_delta,
            "init_epoch": init_res.get("epoch"),
            "watch_startup_delta": startup_delta,
            "windows": windows,
            "total_class_a": total_a,
            "total_class_b": total_b,
            "total_put": total_put,
            "total_list": total_list,
            "class_a_per_hour": a_hr,
            "class_b_per_hour": b_hr,
            "avg_bytes_per_put": round(total_up / max(1, total_put), 1),
        }
        report["idle"] = {
            "n_windows": 1,
            "duration_secs": round(idle_elapsed, 2),
            "delta": idle_delta,
            "class_a_per_hour": round(idle_delta["class_a"] * 3600.0 / idle_elapsed, 1),
            "class_b_per_hour": round(idle_delta["class_b"] * 3600.0 / idle_elapsed, 1),
        }
        hours = 3 * 8 * 30
        report["monthly_3db_8h"] = {
            "db_hours": hours,
            "assumption": "3 databases, each active with continuous 1 tx/s writes for 8 h/day, 30 days",
            "class_a": round(a_hr * hours),
            "class_b": round(b_hr * hours),
            "class_a_free_tier": 1_000_000,
            "class_b_free_tier": 10_000_000,
            "class_a_fraction_of_free": round(a_hr * hours / 1_000_000, 4),
            "class_b_fraction_of_free": round(b_hr * hours / 10_000_000, 4),
            "class_a_fraction_of_half_free": round(a_hr * hours / 500_000, 4),
        }
        print(f"[total] A={a_hr}/hr B={b_hr}/hr; [idle {idle_elapsed:.0f}s] A={idle_delta['class_a']} B={idle_delta['class_b']}", flush=True)

        rng = random.Random(20261231)
        trials = []
        for i in range(N_SIGKILL):
            ds = f"sigkill-{i}"
            db_i = os.path.join(tmpdir, f"crash_{i}.db")
            cc = sqlite3.connect(db_i)
            cc.execute("PRAGMA journal_mode=WAL")
            cc.execute("PRAGMA wal_autocheckpoint=0")
            cc.execute("CREATE TABLE ev(seq INTEGER PRIMARY KEY, ts REAL, pad TEXT)")
            cc.commit()
            cc.close()

            w_code = f"""
import sqlite3, time
c = sqlite3.connect({db_i!r}, timeout=10.0)
c.execute('PRAGMA journal_mode=WAL')
c.execute('PRAGMA wal_autocheckpoint=0')
seq = 0
while True:
    seq += 1
    c.execute('INSERT INTO ev VALUES (?, ?, ?)', (seq, time.time(), 'p' * 256))
    c.commit()
    time.sleep(0.25)
"""
            wp = start([sys.executable, "-c", w_code])
            sp = start(watch_cmd(ds, db_i, init=True), env=env, stdout=log, stderr=log)
            delay = round(rng.uniform(7.5, 12.5), 2)
            time.sleep(delay)
            exited = [name for name, p in (("writer", wp), ("shipper", sp)) if p.poll() is not None]
            for p in (wp, sp):
                if p.poll() is None:
                    os.kill(p.pid, signal.SIGKILL)
            wp.wait()
            sp.wait()
            if exited:
                raise RuntimeError(f"trial {i}: {exited} exited before SIGKILL: " + open(log_path).read())

            lc = sqlite3.connect(db_i)
            local_seq, local_ts = lc.execute("SELECT MAX(seq), MAX(ts) FROM ev").fetchone()
            lc.close()

            out_db = os.path.join(tmpdir, f"restored_{i}.db")
            s_rest = proxy.snapshot()
            rest = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", ds, "--action", "restore",
                 "--db-id", f"crash_{i}.db", "--out", out_db, "--json"],
                env,
            )
            rest_delta = proxy.delta(s_rest)
            rc_c = sqlite3.connect(out_db)
            r_seq, r_ts = rc_c.execute("SELECT MAX(seq), MAX(ts) FROM ev").fetchone()
            restored_count = rc_c.execute("SELECT COUNT(*) FROM ev").fetchone()[0]
            integrity = rc_c.execute("PRAGMA integrity_check").fetchone()[0]
            rc_c.close()
            rpo = max(0.0, round(local_ts - r_ts, 3))
            trials.append({
                "trial": i,
                "kill_delay_secs": delay,
                "local_seq": local_seq,
                "restored_seq": r_seq,
                "restored_count": restored_count,
                "rows_lost": local_seq - r_seq,
                "rpo_secs": rpo,
                "restore_ms": rest["elapsed_ms"],
                "integrity": integrity,
                "wal_segments_applied": rest.get("wal_segments_applied"),
                "restore_ops": {"class_a": rest_delta["class_a"], "class_b": rest_delta["class_b"]},
            })
            print(f"[SIGKILL trial {i+1}/{N_SIGKILL}] delay={delay}s local={local_seq} restored={r_seq} "
                  f"RPO={rpo}s integrity={integrity}", flush=True)

        rpos = [t["rpo_secs"] for t in trials]
        report["sigkill_trials"] = {
            "n": len(trials),
            "all_integrity_ok": all(t["integrity"] == "ok" for t in trials),
            "rpo_secs_values": rpos,
            "rpo_secs_mean": round(statistics.mean(rpos), 3),
            "rpo_secs_median": round(statistics.median(rpos), 3),
            "rpo_secs_max": max(rpos),
            "restore_ms_median": round(statistics.median([t["restore_ms"] for t in trials]), 1),
            "trials": trials,
        }
        report["ok"] = report["sigkill_trials"]["all_integrity_ok"]
    except Exception as e:
        report["error"] = repr(e)
        raise
    finally:
        stop_all()
        report["total_proxy_counts"] = proxy.snapshot()
        proxy.close()
        deleted = cleanup_prefix(endpoint, BUCKET, prefix + "/", ak, sk)
        st, body = r2_raw_req("GET", endpoint, BUCKET, "", f"list-type=2&prefix={quote(prefix + '/', safe='')}", b"", ak, sk)
        rem = None
        if st == 200:
            rem = sum(1 for el in ET.fromstring(body).iter() if el.tag.rsplit("}", 1)[-1] == "Key")
        report["cleanup"] = {"deleted_objects": deleted, "remaining_objects": rem, "list_status": st}
        if rem != 0:
            report["ok"] = False
        log.close()
        shutil.rmtree(tmpdir, ignore_errors=True)
        with open(args.out, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Cleanup: deleted={deleted}, remaining={rem}. Report -> {args.out}", flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

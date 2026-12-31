#!/usr/bin/env python3
"""Regression & unit/integration tests for Milestone 8 Item 1:
  - RPO sync-cadence policy & graduated admission/budget guard (RPO-01..RPO-06)
  - Optional near-real-time SQLite WAL-shipping lane (SQL-01..SQL-07)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(WT, "bin", "grailctl")
RCLONE = shutil.which("rclone") or "rclone"
sys.path.insert(0, os.path.join(WT, "lib"))

import rpo_policy
import s3_epoch
import sqlite_lane


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def start_local_s3(root_dir: str):
    port = free_port()
    os.makedirs(os.path.join(root_dir, "testbucket"), exist_ok=True)
    p = _proc.spawn(
        [RCLONE, "serve", "s3", root_dir, "--addr", f"127.0.0.1:{port}", "--auth-key", "pocak,pocsk"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.1)
    return p, f"http://127.0.0.1:{port}"


def run_ctl(args, env=None):
    e = dict(os.environ if env is None else env)
    p = subprocess.run([sys.executable, GRAILCTL, *args], env=e, capture_output=True, text=True, timeout=60)
    out = {}
    if p.stdout.strip():
        out = json.loads(p.stdout)
    return p.returncode, out, p.stderr


def run_tests():
    results = {}

    def record(name, fn):
        t0 = time.monotonic()
        try:
            detail = fn()
            results[name] = {"status": "PASS", "ms": round((time.monotonic() - t0) * 1000, 1), "detail": detail}
            print(f"[PASS] {name}: {detail}")
        except Exception as e:
            results[name] = {"status": "FAIL", "ms": round((time.monotonic() - t0) * 1000, 1), "error": str(e)}
            print(f"[FAIL] {name}: {e}")
            raise

    # --- RPO-01: Defaults & configurability ---
    def t_rpo_01():
        p = rpo_policy.resolve_rpo_config({})
        assert p["priority_interval_secs"] == 30, p
        assert p["class_a_target"] == 500_000, p
        assert p["class_b_target"] == 5_000_000, p
        p2 = rpo_policy.resolve_rpo_config({"rpo": {"priority_interval_secs": 45, "headroom_factor": 2.5}})
        assert p2["priority_interval_secs"] == 45
        assert p2["class_a_target"] == 400_000
        # Bounds clamping
        p3 = rpo_policy.resolve_rpo_config({"rpo": {"priority_interval_secs": 2, "min_interval_secs": 10}})
        assert p3["priority_interval_secs"] == 10
        return "default=30s, target=500k A / 5M B, clamping ok"

    record("RPO-01", t_rpo_01)

    # --- RPO-02: Graduated threshold tiers ---
    def t_rpo_02():
        pol = rpo_policy.resolve_rpo_config({})
        # Late in month (day 28) so pacing doesn't dominate threshold tests
        now = datetime.datetime(2026, 12, 28, 12, 0, tzinfo=datetime.timezone.utc)
        c_norm = rpo_policy.compute_effective_cadence(100_000, 500_000, pol, is_priority=True, now_utc=now)
        c_guard = rpo_policy.compute_effective_cadence(550_000, 500_000, pol, is_priority=True, now_utc=now)
        c_throt = rpo_policy.compute_effective_cadence(750_000, 500_000, pol, is_priority=True, now_utc=now)
        c_cons = rpo_policy.compute_effective_cadence(870_000, 500_000, pol, is_priority=True, now_utc=now)
        c_pause = rpo_policy.compute_effective_cadence(950_000, 500_000, pol, is_priority=True, now_utc=now)
        assert c_norm["admitted"] and c_norm["tier"] == "normal" and c_norm["effective_interval_secs"] == 30, c_norm
        assert c_guard["admitted"] and c_guard["tier"] == "guarded" and c_guard["effective_interval_secs"] >= 60, c_guard
        assert c_throt["admitted"] and c_throt["tier"] == "throttled" and c_throt["effective_interval_secs"] >= 300, c_throt
        assert c_cons["admitted"] and c_cons["tier"] == "conserve" and c_cons["effective_interval_secs"] >= 1800, c_cons
        assert (not c_pause["admitted"]) and c_pause["tier"] == "paused_hard_limit" and c_pause["effective_interval_secs"] is None, c_pause
        return f"intervals: 30 -> {c_guard['effective_interval_secs']} -> {c_throt['effective_interval_secs']} -> {c_cons['effective_interval_secs']} -> paused"

    record("RPO-02", t_rpo_02)

    # --- RPO-03: Burn-rate pacing auto-lengthens instead of failing ---
    def t_rpo_03():
        pol = rpo_policy.resolve_rpo_config({})
        # Day 5 of 31 with 200k Class A already used -> projects ~1.24M (> 500k target)
        now = datetime.datetime(2026, 12, 6, 0, 0, tzinfo=datetime.timezone.utc)
        c = rpo_policy.compute_effective_cadence(200_000, 100_000, pol, is_priority=True, now_utc=now)
        assert c["admitted"], c
        assert c["tier"] == "paced", c
        assert c["effective_interval_secs"] > 30, c
        assert c["projected_month_class_a"] > 500_000, c
        return f"day5 used=200k proj={c['projected_month_class_a']} -> auto-paced to {c['effective_interval_secs']}s (admitted=True)"

    record("RPO-03", t_rpo_03)

    # --- RPO-04: Class B pressure also triggers graduated guard ---
    def t_rpo_04():
        pol = rpo_policy.resolve_rpo_config({})
        now = datetime.datetime(2026, 12, 28, 12, 0, tzinfo=datetime.timezone.utc)
        c_b_guard = rpo_policy.compute_effective_cadence(50_000, 6_000_000, pol, is_priority=True, now_utc=now)
        c_b_pause = rpo_policy.compute_effective_cadence(50_000, 9_600_000, pol, is_priority=True, now_utc=now)
        assert c_b_guard["admitted"] and c_b_guard["tier"] == "guarded" and c_b_guard["effective_interval_secs"] >= 60
        assert not c_b_pause["admitted"] and c_b_pause["tier"] == "paused_hard_limit"
        return f"Class B 6M -> {c_b_guard['effective_interval_secs']}s; 9.6M -> paused"

    record("RPO-04", t_rpo_04)

    # --- RPO-05: grailctl cadence CLI (0 S3 ops, no creds needed) ---
    def t_rpo_05():
        td = _proc.mkdtemp(prefix="grail-rpo-cli-")
        try:
            env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
            env["GRAIL_R2_CONFIG"] = "none"
            env["GRAIL_REGISTRY_DIR"] = td
            rc, out, err = run_ctl(["cadence", "--priority", "--fleet-class-a", "120000", "--json"], env)
            assert rc == 0 and out["ok"] and out["cadence"]["admitted"], (rc, out, err)
            rc2, out2, _ = run_ctl(["cadence", "--priority", "--fleet-class-a", "960000", "--json"], env)
            assert rc2 == 7 and (not out2["cadence"]["admitted"]), (rc2, out2)
            return f"rc=0 (int={out['cadence']['effective_interval_secs']}s), hard_limit rc=7"
        finally:
            shutil.rmtree(td, ignore_errors=True)

    record("RPO-05", t_rpo_05)

    # --- RPO-06: Scenario math helper ---
    def t_rpo_06():
        i_3x8 = rpo_policy.minimum_safe_interval_secs(3, 8.0, 4.8, 26_775)
        i_5x4 = rpo_policy.minimum_safe_interval_secs(5, 4.0, 4.8, 26_775)
        assert 20 <= i_3x8 <= 30, i_3x8
        assert 18 <= i_5x4 <= 26, i_5x4
        return f"min safe interval: 3x8h={i_3x8}s, 5x4h={i_5x4}s"

    record("RPO-06", t_rpo_06)

    # --- Local S3 tests for SQLite lane ---
    tmpdir = _proc.mkdtemp(prefix="grail-sqlite-lane-test-")
    s3_proc, s3_ep = start_local_s3(os.path.join(tmpdir, "s3data"))
    try:
        base_env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        base_env.update({
            "GRAIL_HOST_ID": "host-a",
            "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(tmpdir, "reg"),
            "GRAIL_RUNTIME_DIR": os.path.join(tmpdir, "run"),
            "GRAIL_R2_ENDPOINT": s3_ep,
            "GRAIL_R2_BUCKET": "testbucket",
            "GRAIL_R2_PREFIX": "testprefix",
            "GRAIL_R2_REGION": "auto",
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "pocak",
            "AWS_SECRET_ACCESS_KEY": "pocsk",
            "ZEROFS_PASSWORD": "super-secret-volume-password-123",
        })

        # --- SQL-01: Disabled by default ---
        def t_sql_01():
            rc, out, _ = run_ctl(["sqlite-lane", "--dataset", "bot1", "--action", "status", "--db", "/tmp/x.db", "--json"], base_env)
            assert rc == 2 and out.get("reason") == "sqlite_lane_disabled", (rc, out)
            return "disabled by default (rc=2 sqlite_lane_disabled)"

        record("SQL-01", t_sql_01)

        # --- SQL-02 & SQL-03: Incremental 1-PUT WAL shipping + AES-256-GCM encryption + restore ---
        def t_sql_02_03():
            db_path = os.path.join(tmpdir, "agent.db")
            conn = sqlite3.connect(db_path)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            conn.execute("CREATE TABLE mem(id INTEGER PRIMARY KEY, secret_note TEXT)")
            conn.execute("INSERT INTO mem VALUES (1, 'CONFIDENTIAL_TOKEN_ALPHA')")
            conn.commit()

            # Initial sync (base + initial WAL)
            rc, out0, err = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot1", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"],
                base_env,
            )
            assert rc == 0 and out0["ok"] and out0["encrypted"], (rc, out0, err)

            # Clean sync -> 0 PUTs!
            rc, out_noop, _ = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot1", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"],
                base_env,
            )
            assert rc == 0 and out_noop["puts"] == 0 and out_noop["action"] == "noop", out_noop

            # 5 incremental commits -> strictly 1 PUT each!
            for i in range(2, 7):
                conn.execute("INSERT INTO mem VALUES (?, ?)", (i, f"CONFIDENTIAL_ROW_{i}"))
                conn.commit()
                rc, out_i, err = run_ctl(
                    ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot1", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"],
                    base_env,
                )
                assert rc == 0 and out_i["puts"] == 1 and out_i["action"] == "wal_delta", (i, rc, out_i, err)
            conn.close()

            # Verify raw S3 object is encrypted (no plaintext leak!)
            s3_root = os.path.join(tmpdir, "s3data", "testbucket", "testprefix", "_grail_sqlite", "bot1", "agent.db", "epoch-1", "gen-000001")
            raw_base = open(os.path.join(s3_root, "base.db.z"), "rb").read()
            assert raw_base.startswith(b"KSWE1"), raw_base[:10]
            assert b"CONFIDENTIAL_TOKEN_ALPHA" not in raw_base and b"SQLite format 3" not in raw_base

            # Wrong password must fail with rc=3
            bad_env = dict(base_env, ZEROFS_PASSWORD="wrong-password")
            rc_bad, out_bad, err_bad = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot1", "--action", "restore", "--db-id", "agent.db", "--out", os.path.join(tmpdir, "bad.db"), "--json"],
                bad_env,
            )
            assert rc_bad == 3 and (out_bad or {}).get("reason") == "decryption_failed", (rc_bad, out_bad, err_bad)

            # Correct password restores all 6 rows with integrity_check == ok
            out_db = os.path.join(tmpdir, "restored.db")
            rc_r, out_r, err_r = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot1", "--action", "restore", "--db-id", "agent.db", "--out", out_db, "--json"],
                base_env,
            )
            assert rc_r == 0 and out_r["ok"] and out_r["integrity"] == "ok", (rc_r, out_r, err_r)
            rc_conn = sqlite3.connect(out_db)
            rows = rc_conn.execute("SELECT id, secret_note FROM mem ORDER BY id").fetchall()
            rc_conn.close()
            assert len(rows) == 6 and rows[-1] == (6, "CONFIDENTIAL_ROW_6"), rows
            return f"5x wal_delta=1 PUT each, noop=0 PUT, AES-GCM verified, restored {len(rows)}/6 rows"

        record("SQL-02+03", t_sql_02_03)

        # --- SQL-04: SIGKILL crash durability & RPO measurement ---
        def t_sql_04():
            db_path = os.path.join(tmpdir, "crash.db")
            c = sqlite3.connect(db_path)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA wal_autocheckpoint=0")
            c.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, ts REAL)")
            c.commit()
            c.close()

            writer_code = f"""
import sqlite3, time
c = sqlite3.connect({db_path!r}, timeout=10.0)
c.execute('PRAGMA journal_mode=WAL')
c.execute('PRAGMA wal_autocheckpoint=0')
seq = 0
while True:
    seq += 1
    c.execute('INSERT INTO events VALUES (?, ?)', (seq, time.time()))
    c.commit()
    time.sleep(0.2)
"""
            writer = _proc.spawn([sys.executable, "-c", writer_code])
            shipper = _proc.spawn(
                [
                    sys.executable, GRAILCTL, "sqlite-lane", "--enable-sqlite-lane",
                    "--dataset", "bot-crash", "--action", "watch", "--db", db_path,
                    "--epoch", "1", "--init", "--interval-secs", "1.5", "--json",
                ],
                env=base_env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(5.5)
            # Simultaneous SIGKILL to both writer and shipper!
            kill_ts = time.time()
            os.kill(writer.pid, signal.SIGKILL)
            os.kill(shipper.pid, signal.SIGKILL)
            writer.wait()
            shipper.wait()

            # Read local last committed ts (recovering local WAL)
            lc = sqlite3.connect(db_path)
            local_max_seq, local_max_ts = lc.execute("SELECT MAX(seq), MAX(ts) FROM events").fetchone()
            lc.close()

            # Restore from S3
            restored_db = os.path.join(tmpdir, "crash_restored.db")
            rc_r, out_r, err_r = run_ctl(
                ["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-crash", "--action", "restore", "--db-id", "crash.db", "--out", restored_db, "--json"],
                base_env,
            )
            assert rc_r == 0 and out_r["integrity"] == "ok", (rc_r, out_r, err_r)
            rc_c = sqlite3.connect(restored_db)
            r_max_seq, r_max_ts = rc_c.execute("SELECT MAX(seq), MAX(ts) FROM events").fetchone()
            rc_c.close()
            rpo_secs = max(0.0, round(local_max_ts - r_max_ts, 3))
            assert r_max_seq > 0 and rpo_secs <= 3.5, (local_max_seq, r_max_seq, rpo_secs)
            return f"SIGKILL local_seq={local_max_seq} restored_seq={r_max_seq} RPO={rpo_secs}s integrity=ok"

        record("SQL-04", t_sql_04)

        # --- SQL-05: WAL checkpoint & generation rollover ---
        def t_sql_05():
            db_path = os.path.join(tmpdir, "ckpt.db")
            c = sqlite3.connect(db_path)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("CREATE TABLE k(id INTEGER PRIMARY KEY, v TEXT)")
            c.execute("INSERT INTO k VALUES (1, 'before_ckpt')")
            c.commit()
            rc, o1, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ckpt", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"], base_env)
            assert rc == 0 and o1["generation"] == 1
            # Force TRUNCATE checkpoint so WAL resets (new salt/checkpoint_seq)
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            c.execute("INSERT INTO k VALUES (2, 'after_ckpt')")
            c.commit()
            c.close()
            rc, o2, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ckpt", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"], base_env)
            assert rc == 0 and o2["generation"] == 2, o2
            out_db = os.path.join(tmpdir, "ckpt_restored.db")
            rc_r, out_r, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ckpt", "--action", "restore", "--db-id", "ckpt.db", "--out", out_db, "--json"], base_env)
            assert rc_r == 0 and out_r["generation"] == 2 and out_r["integrity"] == "ok", out_r
            cc = sqlite3.connect(out_db)
            rows = cc.execute("SELECT * FROM k ORDER BY id").fetchall()
            cc.close()
            assert rows == [(1, "before_ckpt"), (2, "after_ckpt")], rows
            return "gen 1 -> gen 2 rollover + full restore ok"

        record("SQL-05", t_sql_05)

        # --- SQL-06: Epoch fencing ---
        def t_sql_06():
            cli = s3_epoch.S3Client(s3_ep, "testbucket", "pocak", "pocsk")
            store = s3_epoch.EpochStore(cli, "testprefix")
            store.promote_epoch("bot-fence", "host-a")  # epoch 1
            db_path = os.path.join(tmpdir, "fence.db")
            c = sqlite3.connect(db_path)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("CREATE TABLE f(x INT)")
            c.execute("INSERT INTO f VALUES (1)")
            c.commit()
            c.close()
            rc, o1, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-fence", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--verify-owner", "--json"], base_env)
            assert rc == 0 and o1["ok"]
            # Host B takes over -> epoch 2
            store.promote_epoch("bot-fence", "host-b")
            rc2, o2, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-fence", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--verify-owner", "--json"], base_env)
            assert rc2 == 4 and o2.get("reason") == "fenced", (rc2, o2)
            return "fenced old writer rc=4 after host-b takeover"

        record("SQL-06", t_sql_06)

        # --- SQL-07: Torn WAL frame safety ---
        def t_sql_07():
            db_path = os.path.join(tmpdir, "torn.db")
            c = sqlite3.connect(db_path)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA wal_autocheckpoint=0")
            c.execute("CREATE TABLE t(x INT)")
            c.execute("INSERT INTO t VALUES (10)")
            c.commit()
            try:
                hdr1, cnt1, _ = sqlite_lane.scan_committed_wal_frames(db_path + "-wal")
                assert hdr1 is not None and cnt1 >= 1
                # Copy -wal to a separate file and append half-written torn frame
                torn_wal = db_path + ".torn-wal"
                shutil.copy2(db_path + "-wal", torn_wal)
                with open(torn_wal, "ab") as wf:
                    wf.write(b"\xde\xad\xbe\xef" * 100)
                hdr2, cnt2, _ = sqlite_lane.scan_committed_wal_frames(torn_wal)
                assert cnt2 == cnt1, (cnt1, cnt2)
            finally:
                c.close()
            return f"ignored torn tail safely (committed frames stayed {cnt2})"

        record("SQL-07", t_sql_07)

        # --- SQL-08: Overlapping WAL retry segment after shipper crash before state save ---
        def t_sql_08():
            db_path = os.path.join(tmpdir, "overlap.db")
            c = sqlite3.connect(db_path)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA wal_autocheckpoint=0")
            c.execute("CREATE TABLE o(id INTEGER PRIMARY KEY, v TEXT)")
            c.execute("INSERT INTO o VALUES (1, 'a')")
            c.commit()
            rc, o1, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ov", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"], base_env)
            assert rc == 0
            # Save a stale copy of shipper state before second upload
            st_file = os.path.join(tmpdir, "reg", "sqlite_lane", "bot-ov", "overlap.db.json")
            stale_st = open(st_file, "r").read()
            c.execute("INSERT INTO o VALUES (2, 'b')")
            c.commit()
            rc, o2, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ov", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"], base_env)
            assert rc == 0 and o2["puts"] == 1
            # Simulate crash that lost local state update, plus another commit -> overlapping segment uploaded!
            with open(st_file, "w") as sf:
                sf.write(stale_st)
            c.execute("INSERT INTO o VALUES (3, 'c')")
            c.commit()
            c.close()
            rc, o3, _ = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ov", "--action", "sync-once", "--db", db_path, "--epoch", "1", "--init", "--json"], base_env)
            assert rc == 0 and o3["puts"] == 1
            out_db = os.path.join(tmpdir, "overlap_restored.db")
            rc_r, out_r, err_r = run_ctl(["sqlite-lane", "--enable-sqlite-lane", "--dataset", "bot-ov", "--action", "restore", "--db-id", "overlap.db", "--out", out_db, "--json"], base_env)
            assert rc_r == 0 and out_r["integrity"] == "ok", (rc_r, out_r, err_r)
            cc = sqlite3.connect(out_db)
            rows = cc.execute("SELECT * FROM o ORDER BY id").fetchall()
            cc.close()
            assert rows == [(1, "a"), (2, "b"), (3, "c")], rows
            return "deduplicated overlapping WAL retry segments -> 3/3 rows integrity=ok"

        record("SQL-08", t_sql_08)

    finally:
        s3_proc.terminate()
        try:
            s3_proc.wait(timeout=5)
        except Exception:
            s3_proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)

    out_path = os.path.join(WT, "experiments", "rpo-local-test-report.json")
    with open(out_path, "w") as f:
        json.dump({"ok": True, "tests": results}, f, indent=2)
    print(f"ALL {len(results)} TESTS PASSED -> {out_path}")


if __name__ == "__main__":
    with _proc.session():
        run_tests()

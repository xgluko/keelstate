#!/usr/bin/env python3
"""
Metering accuracy + 10-minute idle traffic + realistic light workload benchmark.
Compares zerofs otrace (r2_usage.json) against wan-s3-proxy HTTP ground truth.
Strictly scoped to its own temp directory; never touches live R2 or other processes.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import argparse
import json
import os
import pty
import select
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(ROOT, "bin", "grailctl")
ZEROFS = os.path.join(ROOT, "bin", "zerofs")
WAN_PROXY = os.path.join(ROOT, "bin", "wan-s3-proxy")
RCLONE = shutil.which("rclone") or "rclone"

sys.path.insert(0, os.path.join(ROOT, "lib"))
import bot_ws_lib as lib
import r2_usage


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def wait_port(port: int, timeout: float = 10.0) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"Port {port} did not open in {timeout}s")


def proxy_stats(stats_port: int) -> dict:
    with urllib.request.urlopen(f"http://127.0.0.1:{stats_port}/__stats", timeout=5) as r:
        return json.loads(r.read().decode())


def proxy_reset(stats_port: int) -> None:
    with urllib.request.urlopen(f"http://127.0.0.1:{stats_port}/__reset", timeout=5) as r:
        r.read()


def run_grailctl(args: list, env: dict, timeout: float = 60.0):
    r = subprocess.run([GRAILCTL] + args, env=env, capture_output=True, text=True, timeout=timeout)
    parsed = json.loads(r.stdout) if r.stdout.strip() else None
    return r.returncode, parsed, r.stderr


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--idle-secs", type=int, default=610, help="Idle measurement duration after settling (>=600s)")
    ap.add_argument("--settle-secs", type=int, default=120, help="Settling observation window before idle")
    ap.add_argument("--workload-secs", type=int, default=120, help="Light bot workload duration")
    ap.add_argument("--report", default=os.path.join(ROOT, "experiments", "metering-idle-report.json"))
    args = ap.parse_args()

    wd = _proc.mkdtemp(prefix="grail-idle-bench-")
    s3_dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3_dir, "benchbkt"), exist_ok=True)
    rclone_port = free_port()
    proxy_port = free_port()
    stats_port = free_port()
    ak, sk, pw = "benchak1234", "benchsk1234", "bench-zerofs-pass-12345"

    rclog = open(os.path.join(wd, "rclone.log"), "w")
    pxlog = open(os.path.join(wd, "proxy.log"), "w")
    rc_proc = _proc.spawn(
        [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{rclone_port}", "--auth-key", f"{ak},{sk}"],
        stdout=rclog, stderr=subprocess.STDOUT,
    )
    wait_port(rclone_port)
    px_proc = _proc.spawn(
        [WAN_PROXY, "-listen", f"127.0.0.1:{proxy_port}", "-upstream", f"http://127.0.0.1:{rclone_port}",
         "-rtt-ms", "0", "-jitter-ms", "0", "-stats-port", str(stats_port)],
        stdout=pxlog, stderr=subprocess.STDOUT,
    )
    wait_port(proxy_port)
    wait_port(stats_port)

    env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    env.update({
        "GRAIL_HOST_ID": "bench_host",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, "reg"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, "run"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, "mnt"),
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{proxy_port}",
        "GRAIL_R2_BUCKET": "benchbkt",
        "GRAIL_R2_REGION": "us-east-1",
        "GRAIL_R2_PREFIX": "grail/bench",
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": ak,
        "AWS_SECRET_ACCESS_KEY": sk,
        "ZEROFS_PASSWORD": pw,
    })

    report = {
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "flush_secs": 10,
        "phases": {},
    }
    ds = "ds_bench"

    try:
        # Phase 1: Startup & Settling (capture startup gap before otrace attaches + 12s burst explanation)
        proxy_reset(stats_port)
        t_promote = time.monotonic()
        rc, out_p, err = run_grailctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--json"], env)
        assert rc == 0 and out_p["ok"], (rc, out_p, err)

        # Attach a secondary diagnostic otrace tap to log exact op names during settling
        cfg_path = os.path.join(env["GRAIL_RUNTIME_DIR"], "workspaces", ds, "zerofs.toml")
        otrace_samples = []
        stop_tap = threading.Event()
        mfd, sfd = pty.openpty()
        tap_p = _proc.spawn([ZEROFS, "otrace", "-c", cfg_path], stdout=sfd, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, close_fds=True)
        os.close(sfd)
        def tap_reader():
            buf = ""
            try:
                while not stop_tap.is_set():
                    rl, _, _ = select.select([mfd], [], [], 0.2)
                    if not rl:
                        if tap_p.poll() is not None:
                            break
                        continue
                    chunk = os.read(mfd, 4096)
                    if not chunk:
                        break
                    buf += chunk.decode(errors="replace")
                    while "\n" in buf:
                        line, buf = buf.split("\n", 1)
                        clean = line.replace("\r", "").strip()
                        if clean and "|" in clean:
                            otrace_samples.append((round(time.monotonic() - t_promote, 2), clean[:140]))
            except OSError:
                pass
            finally:
                try: os.close(mfd)
                except OSError: pass
        tap_t = threading.Thread(target=tap_reader, daemon=True)
        tap_t.start()

        # Immediate post-promote snapshot (startup ops before otrace attaches)
        time.sleep(0.8)
        ps0 = proxy_stats(stats_port)
        u0 = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        report["phases"]["startup_gap"] = {
            "proxy_total_requests": ps0["requests"],
            "proxy_by_r2_class": ps0["by_r2_class"],
            "proxy_by_method": ps0["by_method"],
            "ledger_counts": u0,
            "missed_class_a": ps0["by_r2_class"].get("class_a", 0) - u0["class_a"],
            "missed_class_b": ps0["by_r2_class"].get("class_b", 0) - u0["class_b"],
        }

        # Settling checkpoints: 5s, 12s, 30s, 60s, 90s, settle_secs
        checkpoints = [5, 12, 30, 60, 90, args.settle_secs]
        checkpoints = sorted(set(c for c in checkpoints if c <= args.settle_secs))
        settle_timeline = []
        for target_s in checkpoints:
            rem = target_s - (time.monotonic() - t_promote)
            if rem > 0:
                time.sleep(rem)
            ps = proxy_stats(stats_port)
            u = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
            settle_timeline.append({
                "t_s": round(time.monotonic() - t_promote, 1),
                "proxy_class_a": ps["by_r2_class"].get("class_a", 0),
                "proxy_class_b": ps["by_r2_class"].get("class_b", 0),
                "proxy_delete": ps["by_r2_class"].get("delete", 0),
                "ledger_class_a": u["class_a"],
                "ledger_class_b": u["class_b"],
                "ledger_delete": u["delete"],
            })
        report["phases"]["settling"] = {
            "timeline": settle_timeline,
            "otrace_first_40_lines": otrace_samples[:40],
            "otrace_total_lines_during_settling": len(otrace_samples),
        }
        stop_tap.set()
        try: tap_p.terminate(); tap_p.wait(timeout=2)
        except Exception:
            try: tap_p.kill()
            except Exception: pass

        # Phase 2: Pure 10-minute idle after settling
        proxy_reset(stats_port)
        u_idle_start = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        t_idle0 = time.monotonic()
        idle_samples = []
        while True:
            elapsed = time.monotonic() - t_idle0
            if elapsed >= args.idle_secs:
                break
            time.sleep(min(60.0, args.idle_secs - elapsed))
            ps = proxy_stats(stats_port)
            u = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
            idle_samples.append({
                "t_idle_s": round(time.monotonic() - t_idle0, 1),
                "proxy_class_a": ps["by_r2_class"].get("class_a", 0),
                "proxy_class_b": ps["by_r2_class"].get("class_b", 0),
                "proxy_delete": ps["by_r2_class"].get("delete", 0),
                "ledger_class_a_delta": u["class_a"] - u_idle_start["class_a"],
                "ledger_class_b_delta": u["class_b"] - u_idle_start["class_b"],
            })
        idle_dur = time.monotonic() - t_idle0
        ps_idle = proxy_stats(stats_port)
        u_idle_end = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        pa_idle = ps_idle["by_r2_class"].get("class_a", 0)
        pb_idle = ps_idle["by_r2_class"].get("class_b", 0)
        la_idle = u_idle_end["class_a"] - u_idle_start["class_a"]
        lb_idle = u_idle_end["class_b"] - u_idle_start["class_b"]
        report["phases"]["idle_10min"] = {
            "duration_s": round(idle_dur, 1),
            "proxy_class_a": pa_idle,
            "proxy_class_b": pb_idle,
            "proxy_delete": ps_idle["by_r2_class"].get("delete", 0),
            "ledger_class_a": la_idle,
            "ledger_class_b": lb_idle,
            "proxy_class_a_per_min": round(pa_idle * 60.0 / idle_dur, 3),
            "proxy_class_b_per_min": round(pb_idle * 60.0 / idle_dur, 3),
            "ledger_class_a_per_min": round(la_idle * 60.0 / idle_dur, 3),
            "samples": idle_samples,
        }

        # Phase 3: Realistic light bot workload (note update + 2 SQLite WAL tx every 15s + git commit every 60s)
        mp = out_p["mount_path"]
        gdir = os.path.join(mp, "repo")
        os.makedirs(gdir, exist_ok=True)
        subprocess.run(["git", "init", "-q"], cwd=gdir, check=True)
        con = sqlite3.connect(os.path.join(mp, "bot.db"))
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, msg TEXT);")
        con.commit(); con.close()
        time.sleep(1.5)  # let init settle

        proxy_reset(stats_port)
        u_wk_start = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        t_wk0 = time.monotonic()
        tick = 0
        while (time.monotonic() - t_wk0) < args.workload_secs:
            tick += 1
            with open(os.path.join(mp, "notes.md"), "a") as f:
                f.write(f"## Tick {tick} at {time.time():.2f}\n" + ("x" * 4096) + "\n")
                f.flush()
            con = sqlite3.connect(os.path.join(mp, "bot.db"))
            con.execute("INSERT INTO events(ts, msg) VALUES(?, ?)", (time.time(), f"tick-{tick}-a"))
            con.commit()
            con.execute("INSERT INTO events(ts, msg) VALUES(?, ?)", (time.time(), f"tick-{tick}-b"))
            con.commit()
            con.close()
            if tick % 4 == 0:
                with open(os.path.join(gdir, "log.txt"), "a") as f:
                    f.write(f"commit {tick}\n")
                subprocess.run(["git", "add", "log.txt"], cwd=gdir, check=True)
                subprocess.run(["git", "-c", "user.name=bot", "-c", "user.email=b@b", "commit", "-q", "-m", f"tick {tick}"], cwd=gdir, check=True)
            rem = args.workload_secs - (time.monotonic() - t_wk0)
            if rem > 0:
                time.sleep(min(15.0, rem))
        # Final flush + wait for otrace flush
        run_grailctl(["flush", "--dataset", ds, "--json"], env)
        time.sleep(1.0)
        wk_dur = time.monotonic() - t_wk0
        ps_wk = proxy_stats(stats_port)
        u_wk_end = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        pa_wk = ps_wk["by_r2_class"].get("class_a", 0)
        pb_wk = ps_wk["by_r2_class"].get("class_b", 0)
        la_wk = u_wk_end["class_a"] - u_wk_start["class_a"]
        lb_wk = u_wk_end["class_b"] - u_wk_start["class_b"]
        report["phases"]["light_workload"] = {
            "duration_s": round(wk_dur, 1),
            "ticks": tick,
            "proxy_class_a": pa_wk,
            "proxy_class_b": pb_wk,
            "proxy_delete": ps_wk["by_r2_class"].get("delete", 0),
            "ledger_class_a": la_wk,
            "ledger_class_b": lb_wk,
            "class_a_error_pct": round(((la_wk - pa_wk) / max(1, pa_wk)) * 100.0, 2),
            "class_b_error_pct": round(((lb_wk - pb_wk) / max(1, pb_wk)) * 100.0, 2),
            "proxy_class_a_per_min": round(pa_wk * 60.0 / wk_dur, 2),
            "proxy_class_b_per_min": round(pb_wk * 60.0 / wk_dur, 2),
        }

        # Phase 4: Ops lost on sudden SIGKILL of watchdog
        proxy_reset(stats_port)
        u_cr_start = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        wd_pid = out_p["watchdog_pid"]
        with open(os.path.join(mp, "crash_op.txt"), "w") as f:
            f.write("before-wd-kill"); f.flush(); os.fsync(f.fileno())
        os.kill(wd_pid, signal.SIGKILL)
        time.sleep(0.3)
        ps_cr = proxy_stats(stats_port)
        u_cr_end = r2_usage.get_month_usage(env["GRAIL_REGISTRY_DIR"], dataset=ds)["dataset"]
        report["phases"]["watchdog_sigkill_loss"] = {
            "proxy_class_a": ps_cr["by_r2_class"].get("class_a", 0),
            "ledger_class_a": u_cr_end["class_a"] - u_cr_start["class_a"],
            "lost_class_a_on_wd_sigkill": ps_cr["by_r2_class"].get("class_a", 0) - (u_cr_end["class_a"] - u_cr_start["class_a"]),
        }

        run_grailctl(["unmount", "--dataset", ds, "--json"], env)
        report["ok"] = True
    finally:
        # Scoped teardown strictly to wd
        try:
            with open("/proc/mounts") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 2 and wd in parts[1]:
                        subprocess.run(["fusermount3", "-uz", parts[1]], capture_output=True)
        except Exception:
            pass
        for pid in os.listdir("/proc"):
            if not pid.isdigit(): continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace")
            except OSError:
                continue
            if wd in cmd and "bench_metering_and_idle" not in cmd:
                try: os.kill(int(pid), signal.SIGKILL)
                except OSError: pass
        px_proc.kill(); px_proc.wait(timeout=5); pxlog.close()
        rc_proc.kill(); rc_proc.wait(timeout=5); rclog.close()
        shutil.rmtree(wd, ignore_errors=True)
        with open(args.report, "w") as f:
            json.dump(report, f, indent=2)
        print(json.dumps({"ok": report.get("ok", False), "report": args.report}))

    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

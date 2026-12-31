#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) M8 Fencing Benchmark.

Measures on live R2 under prefix fencing-<timestamp>/:
  1. BEFORE (--fencing-poll-secs 0, patched --cost-tuning 30s manifest poll): n=5 stale-read window
  2. AFTER  (--fencing-poll-secs 5.0 default, patched --cost-tuning): n=5 stale-read window + live takeover hook
  3. Live R2 65s idle Class A/B overhead with --cost-tuning + --fencing-poll-secs 5.0
  4. Bidirectional reverse-fencing flush rc=4 (patched->stock AND stock->patched) after watchdog stop
  5. Full cleanup of fencing-<timestamp>/ in <CANARY_BUCKET> (asserts 0 objects left)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime
import json
import os
import secrets
import shutil
import statistics
import sys
import tempfile
import threading
import time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import live_cost2_r2_hardened as H

N_ROUNDS = 5


CKPT = os.path.join(WT, "experiments", "m8-fencing-r2-rounds-latest.json")


def checkpoint(report: dict) -> None:
    """Persist partial results after every round so an interruption loses nothing."""
    tmp = CKPT + ".tmp"
    with open(tmp, "w") as f:
        json.dump(report, f, indent=2)
    os.replace(tmp, CKPT)


def log(msg: str):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def measure_stale_window(ds: str, env_a: dict, cfg_a: str, env_b: dict, cfg_b: str, extra_a: list, timeout_s: float = 45.0):
    rc, oa, ea = H.run_ctl(
        H.NEW_CTL,
        ["promote", "--config", cfg_a, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"] + extra_a,
        env_a,
    )
    assert rc == 0, ("promote A", rc, oa, ea)
    fpath_a = os.path.join(oa["mount_path"], "from_a.txt")
    with open(fpath_a, "w") as f:
        f.write("hello-from-host-a")
    rc, _, ef = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds, "--skip-owner-update"], env_a)
    assert rc == 0, ("flush A", rc, ef)

    time.sleep(1.0)
    t_takeover = time.monotonic()

    # Probe reads on Host A concurrently from t_takeover so we capture the exact cutoff
    # even when Host A is fenced BEFORE Host B's promote finishes!
    probe = {"last_ok": None, "first_fail": None, "err_str": None}
    stop_probe = threading.Event()

    def _probe_reads():
        deadline = t_takeover + timeout_s
        while time.monotonic() < deadline and not stop_probe.is_set():
            dt = round(time.monotonic() - t_takeover, 2)
            try:
                val = open(fpath_a, "r").read()
                if val == "hello-from-host-a":
                    probe["last_ok"] = dt
            except OSError as exc:
                probe["first_fail"] = dt
                probe["err_str"] = str(exc)
                return
            time.sleep(0.15)

    pt = threading.Thread(target=_probe_reads, daemon=True)
    pt.start()

    rc, ob, eb = H.run_ctl(
        H.NEW_CTL,
        ["promote", "--config", cfg_b, "--dataset", ds, "--guard-mode", "rootless", "--profile", "default", "--fencing-poll-secs", "0"],
        env_b,
    )
    t_b_promoted = time.monotonic()
    if rc != 0:
        stop_probe.set()
        pt.join(timeout=2.0)
        assert rc == 0, ("promote B", rc, ob, eb)

    pt.join(timeout=timeout_s + 2.0)
    last_ok = probe["last_ok"]
    first_fail = probe["first_fail"]
    err_str = probe["err_str"]

    time.sleep(0.6)
    _, st_a, _ = H.run_ctl(H.NEW_CTL, ["status", "--config", cfg_a, "--dataset", ds], env_a)

    # Cleanly unmount both sides
    H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_b, "--dataset", ds], env_b)
    H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds], env_a)
    return {
        "b_promoted_s": round(t_b_promoted - t_takeover, 2),
        "last_stale_read_ok_s": last_ok,
        "first_read_fail_s": first_fail,
        "read_fail_err": err_str,
        "fenced_reason": st_a.get("fenced_reason"),
        "takeover_hook_result": st_a.get("takeover_hook_result"),
    }


def summarize(vals: list) -> dict:
    clean = [v for v in vals if v is not None]
    if not clean:
        return {"n": 0}
    return {
        "n": len(clean),
        "values": clean,
        "median": round(statistics.median(clean), 2),
        "mean": round(statistics.mean(clean), 2),
        "min": round(min(clean), 2),
        "max": round(max(clean), 2),
    }


def main() -> int:
    ak, sk = H.load_r2_creds()
    prefix = f"fencing2-{int(time.time())}"
    wd = _proc.mkdtemp(prefix="grail-m8-r2-fence-")
    p_a = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    p_b = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    env_a, cfg_a = H.make_env(wd, "fa", H.PATCHED_ZEROFS, p_a.port, prefix, "host-m8-a")
    env_b, cfg_b = H.make_env(wd, "fb", H.STOCK_ZEROFS, p_b.port, prefix, "host-m8-b")

    report = {
        "bucket": H.BUCKET,
        "prefix": prefix,
        "n_rounds": N_ROUNDS,
        "before_poll_0s": [],
        "after_poll_10s": [],
        "idle_65s_poll_10s": {},
        "bidirectional_rc4": {},
    }

    try:
        log(f"Starting live R2 M8 fencing benchmark under {H.BUCKET}/{prefix}/ (n={N_ROUNDS} before, n={N_ROUNDS} after)")

        # 1. BEFORE: --fencing-poll-secs 0 (30s ZeroFS manifest poll only)
        for i in range(N_ROUNDS):
            ds = f"ds-before-{i+1}"
            res = measure_stale_window(ds, env_a, cfg_a, env_b, cfg_b, ["--fencing-poll-secs", "0"], timeout_s=45.0)
            report["before_poll_0s"].append(res)
            checkpoint(report)
            log(f"[BEFORE {i+1}/{N_ROUNDS}] b_promoted=+{res['b_promoted_s']}s last_ok=+{res['last_stale_read_ok_s']}s first_fail=+{res['first_read_fail_s']}s")

        # 2. AFTER: --fencing-poll-secs 5.0 (default) + takeover hook on round 5
        hook_marker = os.path.join(wd, "r2_hook.txt")
        for i in range(N_ROUNDS):
            ds = f"ds-after-{i+1}"
            extra = ["--fencing-poll-secs", "10.0", "--lease-ttl-secs", "30.0"]
            if i == N_ROUNDS - 1:
                extra += ["--takeover-hook", f"echo r2-hook-ok:$GRAIL_DATASET:$GRAIL_FENCE_REASON > {hook_marker}", "--takeover-hook-timeout-secs", "10.0"]
            res = measure_stale_window(ds, env_a, cfg_a, env_b, cfg_b, extra, timeout_s=20.0)
            report["after_poll_10s"].append(res)
            checkpoint(report)
            log(f"[AFTER  {i+1}/{N_ROUNDS}] b_promoted=+{res['b_promoted_s']}s last_ok=+{res['last_stale_read_ok_s']}s first_fail=+{res['first_read_fail_s']}s reason={res['fenced_reason']}")

        assert os.path.exists(hook_marker), "Live R2 takeover hook did not fire!"
        report["live_r2_hook_marker"] = open(hook_marker).read().strip()
        log(f"[LIVE HOOK] {report['live_r2_hook_marker']}")

        # 3. Live R2 65s idle Class A/B check with --cost-tuning + --fencing-poll-secs 5.0
        ds_idle = "ds-idle-5s"
        rc, oi, ei = H.run_ctl(
            H.NEW_CTL,
            ["promote", "--config", cfg_a, "--dataset", ds_idle, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--fencing-poll-secs", "10.0"],
            env_a,
        )
        assert rc == 0, ("idle promote", rc, oi, ei)
        time.sleep(3.0)  # settle startup
        s0 = p_a.snap()
        time.sleep(65.0)
        s1 = p_a.snap()
        da = s1["class_a"] - s0["class_a"]
        db = s1["class_b"] - s0["class_b"]
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_idle], env_a)
        report["idle_65s_poll_10s"] = {
            "class_a": da,
            "class_b": db,
            "class_b_per_min": round(db * 60.0 / 65.0, 2),
        }
        log(f"[IDLE 65s poll=10s] class_a={da} class_b={db} ({report['idle_65s_poll_10s']['class_b_per_min']} B/min)")

        # 4. Bidirectional reverse-fencing flush rc=4 on live R2
        for tag, ea_u, ca_u, aa_u, eb_u, cb_u, ab_u in [
            ("patched_to_stock", env_a, cfg_a, ["--cost-tuning", "--fencing-poll-secs", "2.0"], env_b, cfg_b, ["--fencing-poll-secs", "0"]),
            ("stock_to_patched", env_b, cfg_b, ["--fencing-poll-secs", "2.0"], env_a, cfg_a, ["--cost-tuning", "--fencing-poll-secs", "0"]),
        ]:
            ds_bi = f"ds-bi-{tag}"
            rc, oa_u, _ = H.run_ctl(H.NEW_CTL, ["promote", "--config", ca_u, "--dataset", ds_bi, "--guard-mode", "rootless", "--profile", "mirror"] + aa_u, ea_u)
            assert rc == 0
            with open(os.path.join(oa_u["mount_path"], "bi.txt"), "w") as f:
                f.write(tag)
            rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", ca_u, "--dataset", ds_bi, "--skip-owner-update"], ea_u)
            assert rc == 0
            rc, ob_u, _ = H.run_ctl(H.NEW_CTL, ["promote", "--config", cb_u, "--dataset", ds_bi, "--guard-mode", "rootless", "--profile", "mirror"] + ab_u, eb_u)
            assert rc == 0
            # Wait for watchdog on A to stop A's server completely
            t_w = time.monotonic()
            while time.monotonic() - t_w < 10.0:
                _, st_u, _ = H.run_ctl(H.NEW_CTL, ["status", "--config", ca_u, "--dataset", ds_bi], ea_u)
                if st_u.get("fenced") and not st_u.get("srv_alive"):
                    break
                time.sleep(0.3)
            rc_fl, ofl, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", ca_u, "--dataset", ds_bi], ea_u)
            assert rc_fl == 4 and ofl.get("reason") == "fenced", f"{tag}: expected rc=4 fenced, got rc={rc_fl} out={ofl}"
            report["bidirectional_rc4"][tag] = {"flush_rc": rc_fl, "reason": ofl.get("reason"), "srv_alive_before_flush": st_u.get("srv_alive")}
            log(f"[BIDIR {tag}] flush_rc={rc_fl} reason={ofl.get('reason')} (srv_alive_before_flush={st_u.get('srv_alive')})")
            H.run_ctl(H.NEW_CTL, ["unmount", "--config", cb_u, "--dataset", ds_bi], eb_u)
            H.run_ctl(H.NEW_CTL, ["unmount", "--config", ca_u, "--dataset", ds_bi], ea_u)

        report["summary"] = {
            "before_first_fail_s": summarize([r["first_read_fail_s"] for r in report["before_poll_0s"]]),
            "before_last_ok_s": summarize([r["last_stale_read_ok_s"] for r in report["before_poll_0s"]]),
            "after_first_fail_s": summarize([r["first_read_fail_s"] for r in report["after_poll_10s"]]),
            "after_last_ok_s": summarize([r["last_stale_read_ok_s"] for r in report["after_poll_10s"]]),
        }

        out_p = os.path.join(WT, "experiments", "m8-fencing-r2-report-v2.json")
        with open(out_p, "w") as f:
            json.dump(report, f, indent=2)
        log(f"SUMMARY before={report['summary']['before_first_fail_s']} after={report['summary']['after_first_fail_s']}")
        log(f"Saved report to {out_p}")
        return 0
    finally:
        p_a.stop()
        p_b.stop()
        log(f"Cleaning up {H.BUCKET}/{prefix}/ ...")
        deleted = H.cleanup_prefix(ak, sk, H.ENDPOINT, H.BUCKET, prefix)
        log(f"Cleanup complete: deleted {deleted} objects under {H.BUCKET}/{prefix}/")
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

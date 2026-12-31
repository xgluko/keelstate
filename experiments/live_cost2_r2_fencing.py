#!/usr/bin/env python3
"""Live Cloudflare R2 (<CANARY_BUCKET> ONLY) bidirectional fencing & passive 30s stale-read window test."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import datetime, json, os, secrets, shutil, subprocess, sys, tempfile, time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import live_cost2_r2_hardened as H


def log(msg: str):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def main() -> int:
    ak, sk = H.load_r2_creds()
    prefix = f"grail/drill-cost2-fence-{int(time.time())}-{secrets.token_hex(3)}"
    wd = _proc.mkdtemp(prefix="grail-cost2-r2-fence-")
    p_a = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    p_b = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    ds_passive = "ds-fence-passive"
    ds_active = "ds-fence-active"
    env_a, cfg_a = H.make_env(wd, "fence-a", H.PATCHED_ZEROFS, p_a.port, prefix, "host-fence-a")
    env_b, cfg_b = H.make_env(wd, "fence-b", H.STOCK_ZEROFS, p_b.port, prefix, "host-fence-b")

    try:
        log(f"Starting live R2 bidirectional fencing + passive stale-read test under {H.BUCKET}/{prefix}")

        # ------------------------------------------------------------------
        # Part 1: Passive idle stale-read window with 30s manifest polling
        # ------------------------------------------------------------------
        rc, oa, ea = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds_passive, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("passive promote A", rc, oa, ea)
        with open(os.path.join(oa["mount_path"], "from_a.txt"), "w") as f:
            f.write("hello-from-patched-host-a")
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_passive, "--skip-owner-update"], env_a)
        assert rc == 0

        # Wait 1s after A's flush so B takes over near start of a fresh 30s poll interval
        time.sleep(1.0)
        t_takeover = time.monotonic()
        rc, ob, eb = H.run_ctl(H.F467_CTL, ["promote", "--config", cfg_b, "--dataset", ds_passive, "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, ("passive promote B", rc, ob, eb)
        t_b_promoted = time.monotonic()
        assert open(os.path.join(ob["mount_path"], "from_a.txt")).read() == "hello-from-patched-host-a"
        with open(os.path.join(ob["mount_path"], "from_b.txt"), "w") as f:
            f.write("hello-from-stock-host-b")
        rc, _, _ = H.run_ctl(H.F467_CTL, ["flush", "--config", cfg_b, "--dataset", ds_passive, "--skip-owner-update"], env_b)
        assert rc == 0
        t_b_flushed = time.monotonic()

        a_srv_log = os.path.join(wd, "reg-fence-a", "workspaces", ds_passive, "srv.log")
        last_read_ok_s = None
        first_read_fail_s = None
        first_log_fence_s = None
        read_fail_err = None
        poll_end = t_takeover + 45.0
        while time.monotonic() < poll_end:
            dt = round(time.monotonic() - t_takeover, 2)
            if first_log_fence_s is None and os.path.exists(a_srv_log):
                txt = open(a_srv_log, errors="ignore").read().lower()
                if "fenced" in txt or "detected newer writer" in txt:
                    first_log_fence_s = dt
            try:
                val = open(os.path.join(oa["mount_path"], "from_a.txt")).read()
                if val == "hello-from-patched-host-a":
                    last_read_ok_s = dt
            except OSError as exc:
                first_read_fail_s = dt
                read_fail_err = str(exc)
                break
            time.sleep(0.5)

        log(f"[PASSIVE 30s POLL] b_promoted=+{round(t_b_promoted - t_takeover, 2)}s, b_flushed=+{round(t_b_flushed - t_takeover, 2)}s, last_stale_read_ok=+{last_read_ok_s}s, first_read_fail=+{first_read_fail_s}s, srv_log_fence=+{first_log_fence_s}s")
        assert first_read_fail_s is not None and first_read_fail_s <= 40.0, (last_read_ok_s, first_read_fail_s)
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_passive], env_a)
        H.run_ctl(H.F467_CTL, ["unmount", "--config", cfg_b, "--dataset", ds_passive], env_b)

        # ------------------------------------------------------------------
        # Part 2: Immediate ACTIVE fencing (rc=4) in BOTH directions
        # ------------------------------------------------------------------
        # Dir A: full_cost2 (Host A) -> f46765f+stock (Host B) takes over -> Host A active flush MUST return rc=4
        rc, oa1, ea1 = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds_active, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("active dirA promote A", rc, oa1, ea1)
        with open(os.path.join(oa1["mount_path"], "a1.txt"), "w") as f:
            f.write("from-patched-a1")
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_active, "--skip-owner-update"], env_a)
        assert rc == 0

        rc, ob1, eb1 = H.run_ctl(H.F467_CTL, ["promote", "--config", cfg_b, "--dataset", ds_active, "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, ("active dirA promote B", rc, ob1, eb1)
        assert open(os.path.join(ob1["mount_path"], "a1.txt")).read() == "from-patched-a1"

        # Immediately try write + flush on Host A (while still mounted, before 30s passive poll!)
        try:
            with open(os.path.join(oa1["mount_path"], "stale_a.txt"), "w") as f:
                f.write("must-fence-a")
        except OSError:
            pass
        rc_fa, ofa, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds_active, "--skip-owner-update"], env_a)
        log(f"[ACTIVE DIR A (patched->stock)] Host A flush rc={rc_fa} reason={ofa.get('reason')}")
        assert rc_fa == 4, ("dirA active fence expected rc=4", rc_fa, ofa)
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_active], env_a)

        # Dir B: Host B (f46765f+stock) writes b1.txt + flushes -> Host A (full_cost2) takes over -> Host B active flush MUST return rc=4
        with open(os.path.join(ob1["mount_path"], "b1.txt"), "w") as f:
            f.write("from-stock-b1")
        rc, _, _ = H.run_ctl(H.F467_CTL, ["flush", "--config", cfg_b, "--dataset", ds_active, "--skip-owner-update"], env_b)
        assert rc == 0

        rc, oa2, ea2 = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds_active, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("active dirB promote A", rc, oa2, ea2)
        assert open(os.path.join(oa2["mount_path"], "b1.txt")).read() == "from-stock-b1"
        assert not os.path.exists(os.path.join(oa2["mount_path"], "stale_a.txt"))

        try:
            with open(os.path.join(ob1["mount_path"], "stale_b.txt"), "w") as f:
                f.write("must-fence-b")
        except OSError:
            pass
        rc_fb, ofb, _ = H.run_ctl(H.F467_CTL, ["flush", "--config", cfg_b, "--dataset", ds_active, "--skip-owner-update"], env_b)
        log(f"[ACTIVE DIR B (stock->patched)] Host B flush rc={rc_fb} reason={ofb.get('reason')}")
        assert rc_fb == 4, ("dirB active fence expected rc=4", rc_fb, ofb)

        H.run_ctl(H.F467_CTL, ["unmount", "--config", cfg_b, "--dataset", ds_active], env_b)
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_active], env_a)

        out = {
            "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "git_head": subprocess.check_output(["git", "-C", WT, "rev-parse", "--short", "HEAD"], text=True).strip(),
            "prefix": prefix,
            "dir_a_patched_to_stock_active_rc": rc_fa,
            "dir_b_stock_to_patched_active_rc": rc_fb,
            "stale_a_write_absent_on_takeover": True,
            "passive_idle_stale_writer_30s_poll": {
                "b_promoted_s": round(t_b_promoted - t_takeover, 2),
                "b_flushed_s": round(t_b_flushed - t_takeover, 2),
                "last_stale_read_ok_s": last_read_ok_s,
                "first_stale_read_fail_s": first_read_fail_s,
                "read_fail_err": read_fail_err,
                "first_srv_log_fence_s": first_log_fence_s,
            },
            "r2_requests": {
                "proxy_a": p_a.snap(),
                "proxy_b": p_b.snap(),
                "total_class_a": p_a.snap()["class_a"] + p_b.snap()["class_a"],
                "total_class_b": p_a.snap()["class_b"] + p_b.snap()["class_b"],
            },
        }
        out_p = os.path.join(WT, "experiments", "cost2-live-r2-fencing-report.json")
        with open(out_p, "w") as f:
            json.dump(out, f, indent=2)
        log(f"[FENCING PASS] -> {out_p} (Class A={out['r2_requests']['total_class_a']}, Class B={out['r2_requests']['total_class_b']})")
        return 0
    finally:
        for ds_x in (ds_passive, ds_active):
            try: H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds_x], env_a, timeout=30)
            except Exception: pass
            try: H.run_ctl(H.F467_CTL, ["unmount", "--config", cfg_b, "--dataset", ds_x], env_b, timeout=30)
            except Exception: pass
        p_a.stop(); p_b.stop()
        try:
            deleted = H.cleanup_prefix(ak, sk, H.ENDPOINT, H.BUCKET, prefix)
            log(f"[CLEANUP] Deleted {deleted} objects under {H.BUCKET}/{prefix}")
        except Exception as e:
            log(f"[CLEANUP WARN] {e}")
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

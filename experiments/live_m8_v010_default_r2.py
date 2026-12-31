#!/usr/bin/env python3
"""Short live R2 check of the v0.1.0 default (poll=0) under <CANARY_BUCKET>/fencing3-<ts>/."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json, os, sys, tempfile, time, shutil
WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import live_cost2_r2_hardened as H

def log(m):
    print(time.strftime("[%H:%M:%S]"), m, flush=True)

def main():
    ak, sk = H.load_r2_creds()
    prefix = f"fencing3-{int(time.time())}"
    wd = _proc.mkdtemp(prefix="grail-m8-r2-v010-")
    pa = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    pb = H.R2CountingProxy(ak, sk, H.ENDPOINT, H.BUCKET)
    env_a, cfg_a = H.make_env(wd, "fa", H.PATCHED_ZEROFS, pa.port, prefix, "host-v010-a")
    env_b, cfg_b = H.make_env(wd, "fb", H.STOCK_ZEROFS, pb.port, prefix, "host-v010-b")
    report = {"prefix": prefix, "bucket": H.BUCKET, "default_poll": None}
    outp = os.path.join(WT, "experiments", "m8-v010-live-r2-report.json")
    def save():
        tmp = outp + ".tmp"
        with open(tmp, "w") as f:
            json.dump(report, f, indent=2)
        os.replace(tmp, outp)
    try:
        log(f"start {H.BUCKET}/{prefix}/")
        ds = "ds-default"
        rc, oa, ea = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_a, "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, ("mount", rc, oa, ea)
        st_path = None
        # state poll default
        rc_s, st, _ = H.run_ctl(H.NEW_CTL, ["status", "--config", cfg_a, "--dataset", ds], env_a)
        report["mount"] = {"rc": rc, "mounted": st.get("mounted"), "srv_alive": st.get("srv_alive")}
        # read recorded poll from state if present
        report["status_keys"] = sorted(st.keys())
        with open(os.path.join(oa["mount_path"], "a.txt"), "w") as f:
            f.write("hello-default")
        rc, _, ef = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds, "--skip-owner-update"], env_a)
        assert rc == 0, ("flush", rc, ef)
        report["flush_rc"] = rc
        save()
        log("mounted and flushed")

        rc, ob, eb = H.run_ctl(H.NEW_CTL, ["promote", "--config", cfg_b, "--dataset", ds, "--guard-mode", "rootless", "--profile", "default"], env_b)
        assert rc == 0, ("takeover", rc, ob, eb)
        t0 = time.monotonic()
        fenced = False
        last = None
        while time.monotonic() - t0 < 45:
            try:
                last = open(os.path.join(oa["mount_path"], "a.txt")).read()
            except OSError as e:
                fenced = True
                report["takeover_read_fail_s"] = round(time.monotonic() - t0, 2)
                report["takeover_err"] = str(e)
                break
            time.sleep(0.3)
        report["takeover_read_failed"] = fenced
        rc_fl, ofl, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_a, "--dataset", ds], env_a)
        report["reverse_flush"] = {"rc": rc_fl, "reason": ofl.get("reason")}
        save()
        log(f"takeover read_failed={fenced} reverse flush rc={rc_fl} reason={ofl.get('reason')}")
        # e2e: successor can read and write
        bp = os.path.join(ob["mount_path"], "b.txt")
        with open(bp, "w") as f:
            f.write("from-b")
        rc, _, _ = H.run_ctl(H.NEW_CTL, ["flush", "--config", cfg_b, "--dataset", ds], env_b)
        report["successor_flush_rc"] = rc
        report["successor_read"] = open(bp).read()
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_b, "--dataset", ds], env_b)
        H.run_ctl(H.NEW_CTL, ["unmount", "--config", cfg_a, "--dataset", ds, "--force"], env_a)
        save()
        log(f"successor flush rc={rc}")
        return 0
    finally:
        pa.stop(); pb.stop()
        deleted = H.cleanup_prefix(ak, sk, H.ENDPOINT, H.BUCKET, prefix)
        report["cleanup_deleted"] = deleted
        save()
        log(f"cleanup deleted {deleted}")
        shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

#!/usr/bin/env python3
"""v0.1.0 default path: lease polling opt-in (default poll=0) and default-path (a) regressions."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import test_m8_fencing as T

PATCHED = T.PATCHED_ZEROFS


def state_path(env, ds):
    return os.path.join(env["GRAIL_REGISTRY_DIR"], "workspaces", ds, "state.json")


def load_state(env, ds):
    with open(state_path(env, ds)) as f:
        return json.load(f)


def main() -> int:
    wd = _proc.mkdtemp(prefix="grail-m8-v010-")
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    rc_port = T.free_port()
    rc_proc = _proc.spawn(
        [shutil.which("rclone") or "rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{rc_port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", rc_port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)
    proxy = T.FaultableS3Proxy(rc_port)
    results = {}
    try:
        # V010-01: default promote records fencing_poll_secs=0 and writes no lease sidecar.
        ds = "ds-default"
        env = T.make_env(wd, "d1", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        assert float(st.get("fencing_poll_secs") or 0.0) == 0.0, st.get("fencing_poll_secs")
        lease_side = os.path.join(os.path.dirname(state_path(env, ds)), "lease.json")
        assert not os.path.exists(lease_side), "lease.json must not be written when poll=0"
        fpath = os.path.join(out["mount_path"], "d.txt")
        with open(fpath, "w") as f:
            f.write("default-data")
        rc, _, _ = T.run_ctl(["flush", "--dataset", ds], env)
        assert rc == 0

        # Owner GET failures longer than the experimental lease TTL must not detach or kill when poll=0.
        proxy.fail_owner_gets = True
        time.sleep(8.0)
        proxy.fail_owner_gets = False
        assert open(fpath).read() == "default-data", "poll=0 must keep serving reads during owner GET failures"
        _, st_s, _ = T.run_ctl(["status", "--dataset", ds], env)
        assert st_s.get("srv_alive") is True, st_s
        assert st_s.get("mounted") is True, st_s
        assert st_s.get("mount_state") not in ("lease_expired", "remount_required", "fenced"), st_s
        st2 = load_state(env, ds)
        assert st2.get("status") == "mounted", st2.get("status")
        assert not os.path.exists(lease_side), "lease.json appeared while poll=0"
        T.run_ctl(["unmount", "--dataset", ds], env)
        results["V010-01_default_poll0_no_lease_detach"] = "PASS"
        print("[PASS] V010-01_default_poll0_no_lease_detach")

        # V010-02: stale promoting (promoter dead) must not suppress log fencing forever.
        ds = "ds-stale-promoting"
        env = T.make_env(wd, "d2", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        srv = st["srv_pid"]
        st["status"] = "promoting"
        st["promoting_pid"] = 999999
        st["promoting_starttime"] = 1
        with open(state_path(env, ds), "w") as f:
            json.dump(st, f)
        with open(st["srv_log"], "a") as f:
            f.write("\nFenced: simulated writer fenced\n")
        deadline = time.monotonic() + 8.0
        killed = False
        while time.monotonic() < deadline:
            if not T.pid_alive_local(srv):
                killed = True
                break
            time.sleep(0.2)
        assert killed, "stale promoting suppressed fencing: server still alive"
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env)
        results["V010-02_stale_promoting_does_not_suppress_fencing"] = "PASS"
        print("[PASS] V010-02_stale_promoting_does_not_suppress_fencing")

        # V010-03: F-04 default poll=0 CAS failure restarts the stopped watchdog.
        ds = "ds-cas"
        env = T.make_env(wd, "d3", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        proxy.fail_owner_puts_412 = True
        try:
            rc_fail, ofail, _ = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        finally:
            proxy.fail_owner_puts_412 = False
        assert rc_fail == 4, (rc_fail, ofail)
        time.sleep(0.5)
        _, st_c, _ = T.run_ctl(["status", "--dataset", ds], env)
        assert st_c.get("srv_alive") is True and st_c.get("watchdog_alive") is True, st_c
        T.run_ctl(["unmount", "--dataset", ds], env)
        results["V010-03_default_cas_fail_watchdog_alive"] = "PASS"
        print("[PASS] V010-03_default_cas_fail_watchdog_alive")


        # V010-04: poll=0 must not construct the lease epoch store, and the watchdog log
        # must not mention lease detach even while owner GETs fail.
        import importlib.machinery
        import importlib.util
        loader = importlib.machinery.SourceFileLoader("botws_v010", os.path.join(WT, "bin", "bot-ws"))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        botws = importlib.util.module_from_spec(spec)
        loader.exec_module(botws)
        assert botws._build_watchdog_epoch_store({}, wd, "x", 0.0) is None
        ds = "ds-nolease-code"
        env = T.make_env(wd, "d4", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        proxy.fail_owner_gets = True
        time.sleep(3.0)
        proxy.fail_owner_gets = False
        wd_log = st.get("wd_log") or ""
        log_txt = open(wd_log, errors="replace").read() if wd_log and os.path.exists(wd_log) else ""
        for needle in ("lease_expired", "watchdog_lease", "detach_fuse", "remount_required"):
            assert needle not in log_txt, (needle, log_txt[-500:])
        lease_side = os.path.join(os.path.dirname(state_path(env, ds)), "lease.json")
        assert not os.path.exists(lease_side)
        _, st_s, _ = T.run_ctl(["status", "--dataset", ds], env)
        assert st_s.get("srv_alive") is True and st_s.get("mounted") is True, st_s
        T.run_ctl(["unmount", "--dataset", ds], env)
        results["V010-04_poll0_no_lease_detach_kill_code"] = "PASS"
        print("[PASS] V010-04_poll0_no_lease_detach_kill_code")

        # V010-05: interrupted startup leaves status=promoting with no promoting_pid.
        # That must not suppress log fencing after reconcile restarts the watchdog.
        ds = "ds-startup-promoting"
        env = T.make_env(wd, "d5", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        srv = st["srv_pid"]
        if st.get("watchdog_pid"):
            try:
                os.kill(int(st["watchdog_pid"]), 15)
            except OSError:
                pass
            time.sleep(0.3)
        st["status"] = "promoting"
        st.pop("promoting_pid", None)
        st.pop("promoting_starttime", None)
        st["watchdog_pid"] = None
        with open(state_path(env, ds), "w") as f:
            json.dump(st, f)
        rc_r, out_r, err_r = T.run_ctl(["reconcile", "--dataset", ds], env)
        assert rc_r == 0, (rc_r, out_r, err_r)
        with open(st["srv_log"], "a") as f:
            f.write("\nFenced: simulated writer fenced\n")
        deadline = time.monotonic() + 8.0
        killed = False
        while time.monotonic() < deadline:
            if not T.pid_alive_local(srv):
                killed = True
                break
            time.sleep(0.2)
        assert killed, "startup promoting without promoting_pid suppressed fencing"
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env)
        results["V010-05_startup_promoting_without_pid_fences"] = "PASS"
        print("[PASS] V010-05_startup_promoting_without_pid_fences")

        # V010-06: reconcile after confirmed takeover must SIGKILL, not SIGTERM.
        # A SIGSTOPped server stays alive if it only receives SIGTERM.
        ds = "ds-reconcile-sigkill"
        env_a = T.make_env(wd, "d6a", PATCHED, proxy.port)
        env_b = T.make_env(wd, "d6b", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, (rc, out, err)
        st = load_state(env_a, ds)
        srv = int(st["srv_pid"])
        if st.get("watchdog_pid"):
            try:
                os.kill(int(st["watchdog_pid"]), 9)
            except OSError:
                pass
        rc_b, out_b, err_b = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_b)
        assert rc_b == 0, (rc_b, out_b, err_b)
        os.kill(srv, 19)  # SIGSTOP: SIGTERM stays pending; SIGKILL still terminates.
        time.sleep(0.2)
        import threading
        saw_sigterm = {"v": False}
        gone = {"v": False}
        def _watch_sig():
            t0 = time.monotonic()
            while time.monotonic() - t0 < 4.0:
                try:
                    pend = ""
                    for ln in open(f"/proc/{srv}/status"):
                        if ln.startswith("SigPnd") or ln.startswith("ShdPnd"):
                            pend += ln.split(":", 1)[1].strip()
                    if int(pend or "0", 16) & (1 << (15 - 1)):
                        saw_sigterm["v"] = True
                except FileNotFoundError:
                    gone["v"] = True
                    return
                except ProcessLookupError:
                    gone["v"] = True
                    return
                time.sleep(0.05)
        th = threading.Thread(target=_watch_sig)
        th.start()
        rc_r, out_r, err_r = T.run_ctl(["reconcile", "--dataset", ds], env_a)
        th.join()
        still = T.pid_alive_local(srv)
        if still:
            try:
                os.kill(srv, 9)
            except OSError:
                pass
        assert not saw_sigterm["v"], f"reconcile sent SIGTERM to deposed server: rc={rc_r} {out_r} {err_r}"
        assert gone["v"] or not still, f"reconcile did not SIGKILL deposed server: rc={rc_r} {out_r}"
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env_b)
        results["V010-06_reconcile_confirmed_takeover_sigkill"] = "PASS"
        print("[PASS] V010-06_reconcile_confirmed_takeover_sigkill")

        # V010-07: failed same-host handover flush keeps predecessor and restores pre-promote state.
        ds = "ds-handover-flush"
        env = T.make_env(wd, "d7", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        pre_epoch = st.get("epoch")
        srv = st["srv_pid"]
        sock = st["sock_rpc"]
        os.unlink(sock)
        rc_h, out_h, err_h = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env)
        assert rc_h != 0, (rc_h, out_h, err_h)
        assert T.pid_alive_local(srv), "predecessor killed after failed handover flush"
        st_h = load_state(env, ds)
        assert st_h.get("status") != "promote_failed", st_h.get("status")
        assert st_h.get("status") != "promoting", st_h.get("status")
        assert int(st_h.get("epoch")) == int(pre_epoch), (st_h.get("epoch"), pre_epoch, st_h.get("status"), out_h)
        rc_rec, out_rec, _ = T.run_ctl(["reconcile", "--dataset", ds], env)
        assert T.pid_alive_local(srv), f"reconcile killed predecessor after handover flush failure: {out_rec}"
        try:
            os.kill(int(srv), 9)
        except OSError:
            pass
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env)
        results["V010-07_handover_flush_failure_restores_predecessor"] = "PASS"
        print("[PASS] V010-07_handover_flush_failure_restores_predecessor")


        # V010-08: failback A->B->A while A's deposed server is still alive.
        # A failed flush of that deposed server must not abort the failback.
        ds = "ds-failback"
        env_a = T.make_env(wd, "d8a", PATCHED, proxy.port)
        env_b = T.make_env(wd, "d8b", PATCHED, proxy.port)
        rc, out, err = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert rc == 0, (rc, out, err)
        st_a = load_state(env_a, ds)
        srv_a = int(st_a["srv_pid"])
        if st_a.get("watchdog_pid"):
            try:
                os.kill(int(st_a["watchdog_pid"]), 9)
            except OSError:
                pass
        rc_b, out_b, err_b = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_b)
        assert rc_b == 0, (rc_b, out_b, err_b)
        assert T.pid_alive_local(srv_a), "deposed A server died before failback"
        os.unlink(st_a["sock_rpc"])
        rc_f, out_f, err_f = T.run_ctl(["promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_a)
        assert not (rc_f == 5 and out_f.get("reason") == "handover_flush_failed"), (
            "failback aborted to preserve an already deposed predecessor",
            rc_f,
            out_f,
        )
        assert rc_f == 0, (rc_f, out_f, err_f)
        _, st_now, _ = T.run_ctl(["status", "--dataset", ds], env_a)
        assert st_now.get("mounted") is True and st_now.get("srv_alive") is True, st_now
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env_a)
        T.run_ctl(["unmount", "--dataset", ds, "--force"], env_b)
        results["V010-08_failback_does_not_preserve_deposed_predecessor"] = "PASS"
        print("[PASS] V010-08_failback_does_not_preserve_deposed_predecessor")

        ok = all(v == "PASS" for v in results.values())
        print(json.dumps({"ok": ok, "results": results}, indent=2))
        return 0 if ok else 1
    except Exception as e:
        print(f"[FAIL] {e}")
        return 1
    finally:
        proxy.stop()
        rc_proc.terminate()
        try:
            rc_proc.wait(timeout=5)
        except Exception:
            rc_proc.kill()
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

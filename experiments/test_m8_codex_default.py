#!/usr/bin/env python3
"""Default-path regressions from the Codex review of 3d71f26 (poll=0)."""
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
REAL_CTL = os.path.join(WT, "bin", "grailctl")

WRAPPER = r'''#!/usr/bin/env python3
import importlib.machinery, importlib.util, os, sys
root = os.environ["GRAIL_TEST_ROOT"]
loader = importlib.machinery.SourceFileLoader("grailctl_fault", os.path.join(root, "bin", "grailctl"))
spec = importlib.util.spec_from_loader(loader.name, loader)
g = importlib.util.module_from_spec(spec)
loader.exec_module(g)
mode = os.environ.get("REVIEW_MODE")
orig_rb = g.s3_epoch.EpochStore.rollback_epoch
orig_get = g.s3_epoch.EpochStore.get_owner
flag = {"rolled": False}
def rb(self, *a, **k):
    r = orig_rb(self, *a, **k)
    flag["rolled"] = True
    if mode == "crash_after_rollback":
        os.kill(os.getpid(), 9)
    return r
def get(self, *a, **k):
    if flag["rolled"] and mode == "fail_read":
        raise g.s3_epoch.S3RemoteTimeoutError("injected owner read failure after successful rollback")
    return orig_get(self, *a, **k)
g.s3_epoch.EpochStore.rollback_epoch = rb
g.s3_epoch.EpochStore.get_owner = get
orig_w = g.lib.write_json_atomic
def w(path, data):
    r = orig_w(path, data)
    if mode == "crash_handover" and str(path).endswith("state.json") and isinstance(data, dict) and data.get("status") == "promoting" and data.get("pre_promote_epoch") is not None:
        os.kill(os.getpid(), 9)
    return r
g.lib.write_json_atomic = w
orig_pair = g.lib.start_zerofs_pair
def pair(*a, **k):
    r = orig_pair(*a, **k)
    if mode == "crash_startup":
        os.kill(os.getpid(), 9)
    return r
g.lib.start_zerofs_pair = pair
sys.exit(g.main())
'''


def state_path(env, ds):
    return os.path.join(env["GRAIL_REGISTRY_DIR"], "workspaces", ds, "state.json")


def load_state(env, ds):
    with open(state_path(env, ds)) as f:
        return json.load(f)


def run_real(args, env):
    r = subprocess.run([REAL_CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw": r.stdout, "err": r.stderr}
    return r.returncode, out, r.stderr


def prom(wrapper, env, ds, mode=None):
    ee = dict(env)
    ee["GRAIL_TEST_ROOT"] = WT
    if mode:
        ee["REVIEW_MODE"] = mode
    r = subprocess.run(
        [wrapper, "promote", "--dataset", ds, "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--json"],
        env=ee, capture_output=True, text=True, timeout=60,
    )
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw": r.stdout, "err": r.stderr}
    return r.returncode, out, r.stderr


def main() -> int:
    wd = _proc.mkdtemp(prefix="grail-m8-codex-")
    wrapper = os.path.join(wd, "faultctl")
    with open(wrapper, "w") as f:
        f.write(WRAPPER)
    os.chmod(wrapper, 0o755)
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
        # C-01: successful rollback followed by a failed owner read must not let reconcile kill the predecessor.
        ds = "ds-rollback-read"
        env = T.make_env(wd, "c1", PATCHED, proxy.port)
        rc, out, err = prom(wrapper, env, ds)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        srv = st["srv_pid"]
        os.rename(st["sock_rpc"], st["sock_rpc"] + ".saved")
        rc_f, out_f, _ = prom(wrapper, env, ds, "fail_read")
        assert rc_f == 5, (rc_f, out_f)
        assert T.pid_alive_local(srv), "predecessor died during failed handover flush"
        try:
            os.rename(st["sock_rpc"] + ".saved", st["sock_rpc"])
        except OSError:
            pass
        rc_r, out_r, _ = run_real(["reconcile", "--dataset", ds], env)
        assert T.pid_alive_local(srv), f"reconcile killed predecessor after own rollback: {out_r}"
        st_a = load_state(env, ds)
        assert st_a.get("status") != "fenced", st_a.get("status")
        assert int(st_a.get("epoch")) == 1, st_a.get("epoch")
        run_real(["unmount", "--dataset", ds, "--force"], env)
        results["C01_rollback_read_failure_keeps_predecessor"] = "PASS"
        print("[PASS] C01_rollback_read_failure_keeps_predecessor")

        # C-02: promoter killed after successful rollback; reconcile must restore epoch and keep server.
        ds = "ds-rollback-crash"
        env = T.make_env(wd, "c2", PATCHED, proxy.port)
        rc, out, err = prom(wrapper, env, ds)
        assert rc == 0, (rc, out, err)
        st = load_state(env, ds)
        srv = st["srv_pid"]
        os.rename(st["sock_rpc"], st["sock_rpc"] + ".saved")
        prom(wrapper, env, ds, "crash_after_rollback")
        assert T.pid_alive_local(srv), "predecessor died when promoter crashed after rollback"
        try:
            os.rename(st["sock_rpc"] + ".saved", st["sock_rpc"])
        except OSError:
            pass
        rc_r, out_r, _ = run_real(["reconcile", "--dataset", ds], env)
        assert T.pid_alive_local(srv), f"reconcile killed predecessor after crash following rollback: {out_r}"
        st_a = load_state(env, ds)
        assert st_a.get("status") != "fenced", st_a.get("status")
        assert int(st_a.get("epoch")) == 1, (st_a.get("epoch"), st_a.get("status"))
        run_real(["unmount", "--dataset", ds, "--force"], env)
        results["C02_crash_after_rollback_keeps_predecessor"] = "PASS"
        print("[PASS] C02_crash_after_rollback_keeps_predecessor")

        # C-03: interrupted same-host promote must leave a watchdog that fences after the promoter dies.
        ds = "ds-interrupted-promote"
        env_a = T.make_env(wd, "c3a", PATCHED, proxy.port)
        env_b = T.make_env(wd, "c3b", PATCHED, proxy.port)
        rc, out, err = prom(wrapper, env_a, ds)
        assert rc == 0, (rc, out, err)
        prom(wrapper, env_a, ds, "crash_handover")
        st = load_state(env_a, ds)
        assert st.get("status") == "promoting", st.get("status")
        assert T.pid_alive_local(st.get("watchdog_pid")), "watchdog stopped and not left running across interrupted promote"
        rc_b, out_b, err_b = prom(wrapper, env_b, ds)
        assert rc_b == 0, (rc_b, out_b, err_b)
        with open(st["srv_log"], "a") as f:
            f.write("\nFenced: simulated writer fenced\n")
        deadline = time.monotonic() + 8.0
        killed = False
        while time.monotonic() < deadline:
            if not T.pid_alive_local(st["srv_pid"]):
                killed = True
                break
            time.sleep(0.2)
        assert killed, "interrupted promote left server alive after fencing log; watchdog did not fence"
        run_real(["unmount", "--dataset", ds, "--force"], env_a)
        run_real(["unmount", "--dataset", ds, "--force"], env_b)
        results["C03_interrupted_promote_watchdog_fences"] = "PASS"
        print("[PASS] C03_interrupted_promote_watchdog_fences")

        # C-04: interrupted first startup must persist srv_log so recovered watchdog sees fencing.
        ds = "ds-interrupted-startup"
        env = T.make_env(wd, "c4", PATCHED, proxy.port)
        prom(wrapper, env, ds, "crash_startup")
        st = load_state(env, ds)
        assert st.get("srv_log"), f"startup state missing srv_log: {sorted(st)}"
        srv = st["srv_pid"]
        rc_r, out_r, _ = run_real(["reconcile", "--dataset", ds], env)
        st2 = load_state(env, ds)
        assert T.pid_alive_local(st2.get("watchdog_pid")), f"reconcile did not restart watchdog: {out_r}"
        with open(st["srv_log"], "a") as f:
            f.write("\nFenced: simulated writer fenced\n")
        deadline = time.monotonic() + 8.0
        killed = False
        while time.monotonic() < deadline:
            if not T.pid_alive_local(srv):
                killed = True
                break
            time.sleep(0.2)
        assert killed, "recovered watchdog did not see fencing in srv_log after interrupted first startup"
        run_real(["unmount", "--dataset", ds, "--force"], env)
        results["C04_interrupted_startup_persists_srv_log"] = "PASS"
        print("[PASS] C04_interrupted_startup_persists_srv_log")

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
        for line in subprocess.check_output(["ps", "-eo", "pid=,args="], text=True).splitlines():
            if wd in line:
                try:
                    os.kill(int(line.split()[0]), 9)
                except Exception:
                    pass
        for line in open("/proc/mounts"):
            m = line.split()[1]
            if m.startswith(wd):
                subprocess.run(["fusermount3", "-uz", m], capture_output=True)
        shutil.rmtree(wd, ignore_errors=True)


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

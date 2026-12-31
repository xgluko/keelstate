#!/usr/bin/env python3
"""Direct promote/unmount after a crash following an S3 epoch rollback must preserve live data."""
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
import traceback

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(WT, "experiments"))
import test_m8_fencing as T

WRAPPER = r'''#!/usr/bin/env python3
import importlib.machinery, importlib.util, os, sys, json
root = os.environ["GRAIL_TEST_ROOT"]
loader = importlib.machinery.SourceFileLoader("grailctl_fault", os.path.join(root, "bin", "grailctl"))
spec = importlib.util.spec_from_loader(loader.name, loader)
g = importlib.util.module_from_spec(spec)
loader.exec_module(g)
mode = os.environ.get("REVIEW_MODE", "")
def log(x):
    with open(os.environ["TEST_EVENTS"], "a") as f:
        f.write(json.dumps(x) + "\n")
orb = g.s3_epoch.EpochStore.rollback_epoch
flag = {"rolled": False}
def rb(self, *a, **k):
    r = orb(self, *a, **k)
    flag["rolled"] = True
    if mode == "crash":
        os.kill(os.getpid(), 9)
    if mode == "ambiguous":
        return False
    return r
g.s3_epoch.EpochStore.rollback_epoch = rb
og = g.s3_epoch.EpochStore.get_owner
def get(self, *a, **k):
    if mode == "ambiguous" and flag["rolled"]:
        raise g.s3_epoch.S3RemoteTimeoutError("injected owner read failure")
    return og(self, *a, **k)
g.s3_epoch.EpochStore.get_owner = get
ofl = g.lib.zerofs_flush
def fl(*a, **k):
    try:
        r = ofl(*a, **k)
        log({"event": "flush", "ok": True, "cfg": a[1] if len(a) > 1 else None})
        return r
    except Exception:
        log({"event": "flush", "ok": False, "cfg": a[1] if len(a) > 1 else None})
        raise
g.lib.zerofs_flush = fl
okill = g.os.kill
def kill(pid, sig):
    if int(sig) != 0:
        log({"event": "signal", "pid": int(pid), "signal": int(sig)})
    return okill(pid, sig)
g.os.kill = kill
sys.exit(g.main())
'''

PROMOTE = ["--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"]


def main():
    wd = _proc.mkdtemp(prefix="grail-m8-unrec-")
    wrapper = os.path.join(wd, "ctl")
    with open(wrapper, "w") as f:
        f.write(WRAPPER)
    os.chmod(wrapper, 0o755)
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"))
    port = T.free_port()
    proc = _proc.spawn(
        [shutil.which("rclone") or "rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)
    proxy = T.FaultableS3Proxy(port)
    events_path = os.path.join(wd, "events.log")
    results = {}

    def ctl(env, cmd, ds, mode="", extra=None):
        ee = dict(env)
        ee.update({"GRAIL_TEST_ROOT": WT, "REVIEW_MODE": mode, "TEST_EVENTS": events_path})
        args = [wrapper, cmd, "--dataset", ds] + (extra or []) + ["--json"]
        r = subprocess.run(args, env=ee, capture_output=True, text=True, timeout=90)
        try:
            out = json.loads(r.stdout) if r.stdout.strip() else {}
        except Exception:
            out = {"raw": r.stdout}
        return r.returncode, out, r.stderr

    def alive(pid):
        try:
            with open(f"/proc/{pid}/stat") as f:
                return f.read().rsplit(")", 1)[1].split()[0] != "Z"
        except OSError:
            return False

    def events():
        if not os.path.exists(events_path):
            return []
        with open(events_path) as f:
            return [json.loads(line) for line in f if line.strip()]

    try:
        # (name, fault mode, following command, restore RPC before following command)
        cases = [
            ("direct_promote_after_crash", "crash", "promote", True),
            ("direct_unmount_after_crash", "crash", "unmount", False),
            ("unmount_with_rpc_after_crash", "crash", "unmount", True),
            ("direct_promote_after_ambiguous_rollback", "ambiguous", "promote", True),
        ]
        for i, (name, mode, command, restore) in enumerate(cases):
            ds = f"ds-unrec-{i}"
            env = T.make_env(wd, f"u{i}", T.PATCHED_ZEROFS, proxy.port)
            spath = os.path.join(env["GRAIL_REGISTRY_DIR"], "workspaces", ds, "state.json")
            def state():
                with open(spath) as f:
                    return json.load(f)
            sock_saved = False
            sock = None
            try:
                rc, out, err = ctl(env, "promote", ds, extra=PROMOTE)
                assert rc == 0, (rc, out, err)
                st = state()
                srv = int(st["srv_pid"])
                sock = st["sock_rpc"]
                data = os.path.join(st["mnt"], "keep.txt")
                with open(data, "w") as f:
                    f.write("preserve-me")
                assert ctl(env, "flush", ds)[0] == 0
                os.rename(sock, sock + ".saved")
                sock_saved = True
                rc, out, err = ctl(env, "promote", ds, mode=mode, extra=PROMOTE)
                assert rc != 0, (rc, out, err)
                st = state()
                assert st.get("epoch") == 2 and st.get("pre_promote_epoch") == 1, st
                assert alive(srv), "predecessor died before the retry"
                if restore:
                    os.rename(sock + ".saved", sock)
                    sock_saved = False
                open(events_path, "w").close()
                rc, out, err = ctl(env, command, ds, extra=PROMOTE if command == "promote" else [])
                ev = events()
                killed = any(e.get("event") == "signal" and e.get("pid") == srv and e.get("signal") == 9 for e in ev)
                flushed = any(e.get("event") == "flush" and e.get("ok") for e in ev)
                detail = {"rc": rc, "out": out, "events": ev, "alive": alive(srv)}
                seen_flush = False
                for e in ev:
                    if e.get("event") == "flush" and e.get("ok"):
                        seen_flush = True
                    if e.get("event") == "signal" and e.get("pid") == srv and e.get("signal") == 9:
                        assert seen_flush, ("predecessor received SIGKILL without a successful flush", detail)
                assert not killed or flushed, ("predecessor received SIGKILL without a successful flush", detail)
                refused = rc == 5 and "run reconcile first" in (json.dumps(out) + err).lower()
                if refused:
                    assert alive(srv), detail
                    assert state().get("epoch") == 2, state()
                    rc_r, out_r, err_r = ctl(env, "reconcile", ds)
                    assert rc_r == 0, (rc_r, out_r, err_r)
                    assert alive(srv), out_r
                if not restore:
                    if not refused:
                        assert rc == 5 and alive(srv), ("unmount should fail and keep the server when flush fails", detail)
                    if sock_saved:
                        os.rename(sock + ".saved", sock)
                        sock_saved = False
                    rc, out, err = ctl(env, "unmount", ds)
                    assert rc == 0, (rc, out, err)
                else:
                    assert flushed, ("no successful flush before teardown", detail)
                    if refused:
                        rc, out, err = ctl(env, command, ds, extra=PROMOTE if command == "promote" else [])
                        assert rc == 0, (rc, out, err)
                    else:
                        assert rc == 0, detail
                # Verify the written data survived.
                if not (command == "promote" and lib_mounted(env, ds, state)):
                    rc, out, err = ctl(env, "promote", ds, extra=PROMOTE)
                    assert rc == 0, (rc, out, err)
                with open(os.path.join(state()["mnt"], "keep.txt")) as f:
                    assert f.read() == "preserve-me"
                results[name] = "PASS"
                print(f"[PASS] C05_{name}", flush=True)
            except Exception as e:
                results[name] = "FAIL"
                print(f"[FAIL] C05_{name}: {e}", flush=True)
                traceback.print_exc(limit=2)
            finally:
                try:
                    ctl(env, "unmount", ds, extra=["--force"])
                except Exception:
                    pass
        ok = bool(results) and all(v == "PASS" for v in results.values())
        print(json.dumps({"ok": ok, "results": results}, indent=2))
        return 0 if ok else 1
    finally:
        for line in subprocess.check_output(["ps", "-eo", "pid=,args="], text=True).splitlines():
            if wd in line:
                try:
                    os.kill(int(line.split()[0]), 9)
                except Exception:
                    pass
        with open("/proc/mounts") as f:
            mounts = [line.split()[1] for line in f]
        for m in mounts:
            if m.startswith(wd):
                subprocess.run(["fusermount3", "-uz", m], capture_output=True)
        # Watchdogs are keyed by the registry path, which is also under wd.
        proxy.stop()
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        shutil.rmtree(wd, ignore_errors=True)


def lib_mounted(env, ds, state):
    try:
        st = state()
        return st.get("status") == "mounted" and any(
            line.split()[1] == st.get("mnt") for line in open("/proc/mounts")
        )
    except OSError:
        return False


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

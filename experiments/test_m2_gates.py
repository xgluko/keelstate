#!/usr/bin/env python3
"""
Milestone 2 Gate Regression Suite (M2-G1 .. M2-G9) for hardened bot-ws + grailctl.
Uses completely isolated temporary registry, runtime, and mount roots — never touches
<GRAIL_STATE_DIR>/state, /mnt/grail, or real Proton Pass.
Outputs JSON report to ./experiments/m2-gates-report.json.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import importlib.util
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(ROOT, "bin", "grailctl")
BOT_WS = os.path.join(ROOT, "bin", "bot-ws")
RCLONE = shutil.which("rclone") or "rclone"
REPORT_PATH = os.path.join(ROOT, "experiments", "m2-gates-report.json")
MIGRATE_PY = os.environ.get("GRAIL_MIGRATE_PY", os.path.join(ROOT, "fleet", "keelstate-migrate.py"))

sys.path.insert(0, os.path.join(ROOT, "lib"))
import bot_ws_lib as lib


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def run_cmd(cmd: list, env: dict, timeout: float = 60.0):
    r = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
    parsed = None
    if r.stdout.strip():
        try:
            parsed = json.loads(r.stdout)
        except Exception:
            pass
    return r.returncode, parsed, r.stdout, r.stderr


def load_migrate_guard():
    if not os.path.exists(MIGRATE_PY):
        return None
    spec = importlib.util.spec_from_file_location("grail_migrate", MIGRATE_PY)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.check_mountpoint_shadow_guard


def main() -> int:
    t0 = time.monotonic()
    wd = _proc.mkdtemp(prefix="zos8-m2gates-")
    s3_dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3_dir, "m2bucket"), exist_ok=True)
    port = free_port()
    endpoint = f"http://127.0.0.1:{port}"
    ak, sk = "m2gateak", "m2gatesk"

    rclog = open(os.path.join(wd, "rclone.log"), "w")
    rc = _proc.spawn(
        [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{port}", "--auth-key", f"{ak},{sk}"],
        stdout=rclog, stderr=subprocess.STDOUT,
    )

    results = {}

    def record(name: str, status: str, details: dict):
        results[name] = {"status": status, **details}
        print(f"[{status}] {name}: {json.dumps(details)}", flush=True)

    def make_env(host_id: str, pw: str = "m2-default-pw", extra: dict = None) -> dict:
        e = os.environ.copy()
        for k in list(e.keys()):
            if k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_")):
                del e[k]
        e.update({
            "GRAIL_HOST_ID": host_id,
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg_{host_id}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{host_id}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{host_id}"),
            "GRAIL_R2_ENDPOINT": endpoint,
            "GRAIL_R2_BUCKET": "m2bucket",
            "GRAIL_R2_REGION": "us-east-1",
            "GRAIL_R2_PREFIX": "grail/v1",
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": ak,
            "AWS_SECRET_ACCESS_KEY": sk,
            "ZEROFS_PASSWORD": pw,
        })
        if extra:
            e.update(extra)
        return e

    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)

        # ---------------- M2-G1: P0-1 flock concurrency ----------------
        try:
            env1 = make_env("host_g1")
            rc_p, out_p, _, err_p = run_cmd([GRAILCTL, "promote", "--dataset", "ds_g1", "--guard-mode", "rootless", "--json"], env1)
            assert rc_p == 0 and out_p and out_p["ok"], (rc_p, out_p, err_p)
            errs = []
            def worker(i):
                c = "flush" if i % 2 == 0 else "status"
                r_c, o_c, _, _ = run_cmd([GRAILCTL, c, "--dataset", "ds_g1", "--json"], env1)
                if r_c != 0 or not o_c or not o_c.get("ok"):
                    errs.append((i, c, r_c, o_c))
            ts = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
            [t.start() for t in ts]; [t.join() for t in ts]
            st_raw = json.load(open(os.path.join(env1["GRAIL_REGISTRY_DIR"], "workspaces", "ds_g1", "state.json")))
            rc_u, _, _, _ = run_cmd([GRAILCTL, "unmount", "--dataset", "ds_g1", "--json"], env1)
            assert not errs and rc_u == 0 and st_raw["workspace"] == "ds_g1"
            record("M2-G1_flock", "PASS", {"parallel_ops": 6, "errors": 0, "state_valid_json": True})
        except Exception as e:
            record("M2-G1_flock", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G2: D1 cross-host S3 epoch CAS & no silent steal ----------------
        try:
            envA = make_env("hostA")
            envB = make_env("hostB")
            envC = make_env("hostC")
            rc_a, out_a, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_ep", "--expect-epoch", "0", "--guard-mode", "rootless", "--json"], envA)
            assert rc_a == 0 and out_a["epoch"] == 1
            # Host B wrong expect-epoch -> rc 4
            rc_b0, out_b0, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_ep", "--expect-epoch", "0", "--guard-mode", "rootless", "--json"], envB)
            assert rc_b0 == 4, (rc_b0, out_b0)
            # Host B reconcile --autostart MUST refuse to steal Host A's volume (rc 4)
            rc_rec, out_rec, _, _ = run_cmd([GRAILCTL, "reconcile", "--dataset", "ds_ep", "--autostart", "--json"], envB)
            assert rc_rec == 4 and out_rec["actions"][0]["action"] == "refused_autostart", (rc_rec, out_rec)
            # Concurrent race: Host B and Host C both try promote --expect-epoch 1 -> exactly 1 wins (0) and 1 conflicts (4)
            race_res = {}
            bar = threading.Barrier(2)
            def racer(name, env_x):
                bar.wait()
                r_x, o_x, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_ep", "--expect-epoch", "1", "--guard-mode", "rootless", "--json"], env_x)
                race_res[name] = (r_x, o_x)
            tb = threading.Thread(target=racer, args=("B", envB))
            tc = threading.Thread(target=racer, args=("C", envC))
            tb.start(); tc.start(); tb.join(); tc.join()
            rcs = sorted([race_res["B"][0], race_res["C"][0]])
            assert rcs == [0, 4], race_res
            winner_env = envB if race_res["B"][0] == 0 else envC
            winner_out = race_res["B"][1] if race_res["B"][0] == 0 else race_res["C"][1]
            assert winner_out["epoch"] == 2
            # Stale Host A flush --epoch 1 -> rc 4!
            rc_sf, _, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds_ep", "--epoch", "1", "--json"], envA)
            assert rc_sf == 4, rc_sf
            # Unmount with old --epoch 1 on winner (epoch 2) MUST leave winner intact!
            rc_old_u, out_old_u, _, _ = run_cmd([GRAILCTL, "unmount", "--dataset", "ds_ep", "--epoch", "1", "--json"], winner_env)
            assert rc_old_u == 0 and out_old_u["unmounted"] is False and out_old_u["reason"] == "newer_epoch_active"
            # Clean up both
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds_ep", "--json"], envA)
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds_ep", "--json"], winner_env)
            record("M2-G2_s3_epoch_cas", "PASS", {"wrong_expect_rc": rc_b0, "steal_refused_rc": rc_rec, "race_rcs": rcs, "stale_flush_rc": rc_sf, "newer_epoch_protected": True})
        except Exception as e:
            record("M2-G2_s3_epoch_cas", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G3: P0-5 persistent registry + VM replacement + pid/starttime guard ----------------
        try:
            env3 = make_env("host_vm")
            rc_p, out_p, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_vm", "--guard-mode", "rootless", "--json"], env3)
            assert rc_p == 0
            open(os.path.join(out_p["mount_path"], "persist.txt"), "w").write("vm-survived")
            rc_fl, _, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds_vm", "--json"], env3)
            assert rc_fl == 0
            # Test pid_matches against a real unrelated process with wrong starttime
            sleeper = _proc.spawn(["sleep", "30"])
            try:
                assert lib.pid_matches(sleeper.pid, expected_starttime=99999999999) is False
                lib.terminate_pid(sleeper.pid, timeout=1.0, expected_starttime=99999999999)
                assert sleeper.poll() is None, "terminate_pid killed wrong starttime!"
            finally:
                sleeper.terminate(); sleeper.wait(timeout=3)
            # Simulate VM replacement: SIGKILL zerofs + wipe runtime_dir (keeping persistent registry_dir!)
            os.kill(out_p["pid"], signal.SIGKILL)
            time.sleep(0.5)
            subprocess.run(["fusermount3", "-uz", out_p["actual_mnt"]], capture_output=True)
            shutil.rmtree(env3["GRAIL_RUNTIME_DIR"], ignore_errors=True)
            # Reconcile --autostart must recover from persistent registry!
            rc_rec, out_rec, _, err_rec = run_cmd([GRAILCTL, "reconcile", "--autostart", "--json"], env3)
            assert rc_rec == 0 and out_rec["actions"][0]["action"] == "restarted", (rc_rec, out_rec, err_rec)
            assert open(os.path.join(out_p["mount_path"], "persist.txt")).read() == "vm-survived"
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds_vm", "--json"], env3)
            record("M2-G3_persistent_reconcile", "PASS", {"pid_reuse_guard_ok": True, "restarted_after_runtime_wipe": True, "data_survived": True})
        except Exception as e:
            record("M2-G3_persistent_reconcile", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G4a: Sudo mountpoint guard + POSIX (git, sqlite, exec, symlink) ----------------
        try:
            env4a = make_env("host_sudo")
            rc_p, out_p, _, err_p = run_cmd([GRAILCTL, "promote", "--dataset", "ds_sudo", "--guard-mode", "sudo", "--json"], env4a)
            assert rc_p == 0, (rc_p, out_p, err_p)
            # Verify zerofs run is unprivileged (current uid, not root!)
            srv_uid = os.stat(f"/proc/{out_p['pid']}").st_uid
            assert srv_uid == os.getuid(), f"zerofs run uid={srv_uid} expected {os.getuid()}"
            dp = out_p["data_path"]
            sh_p = os.path.join(dp, "run.sh")
            open(sh_p, "w").write("#!/bin/sh\necho sudo-ok\n")
            os.chmod(sh_p, 0o755)
            os.symlink("run.sh", os.path.join(dp, "link.sh"))
            assert os.stat(sh_p).st_uid == os.getuid()
            assert subprocess.run([os.path.join(dp, "link.sh")], capture_output=True, text=True).stdout.strip() == "sudo-ok"
            # Git in data_path (no dubious ownership!)
            assert subprocess.run(["git", "init", "-q"], cwd=dp, capture_output=True).returncode == 0
            open(os.path.join(dp, "a.txt"), "w").write("git-ok\n")
            assert subprocess.run(["git", "add", "a.txt"], cwd=dp, capture_output=True).returncode == 0
            assert subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "c1"], cwd=dp, capture_output=True).returncode == 0
            assert subprocess.run(["git", "fsck", "--full"], cwd=dp, capture_output=True).returncode == 0
            # SQLite WAL
            con = sqlite3.connect(os.path.join(dp, "s.db"))
            con.execute("PRAGMA journal_mode=WAL;")
            con.execute("CREATE TABLE t(x INT);")
            con.execute("INSERT INTO t VALUES (42);")
            con.commit()
            assert con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            con.close()
            # Unmount -> underlying root:root 0755 dir denies write!
            rc_u, _, _, _ = run_cmd([GRAILCTL, "unmount", "--dataset", "ds_sudo", "--json"], env4a)
            assert rc_u == 0
            denied = False
            try:
                open(os.path.join(out_p["mount_path"], "shadow.txt"), "w").write("bad")
            except PermissionError:
                denied = True
            assert denied, "Expected PermissionError writing to unmounted sudo guard!"
            record("M2-G4a_sudo_guard_posix", "PASS", {"unpriv_server_uid": srv_uid, "git_ok": True, "sqlite_wal_ok": True, "exec_symlink_ok": True, "unmounted_write_denied": True})
        except Exception as e:
            record("M2-G4a_sudo_guard_posix", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G4b: Rootless guard (NO SUDO, Hermes WSL2) + SIGKILL ----------------
        try:
            env4b = make_env("host_rl")
            rc_p, out_p, _, err_p = run_cmd([GRAILCTL, "promote", "--dataset", "ds_rl", "--guard-mode", "rootless", "--json"], env4b)
            assert rc_p == 0 and out_p["guard_mode"] == "rootless", (rc_p, out_p, err_p)
            mp = out_p["mount_path"]
            assert os.path.islink(mp)
            guard_fn = load_migrate_guard()
            if guard_fn:
                ok_g, msg_g = guard_fn(Path(mp), False)
                assert ok_g, f"grail-migrate shadow guard rejected rootless mount: {msg_g}"
            # Git directly in public symlink path + SQLite WAL + exec/symlink
            assert subprocess.run(["git", "init", "-q"], cwd=mp, capture_output=True).returncode == 0
            open(os.path.join(mp, "g.txt"), "w").write("rl\n")
            assert subprocess.run(["git", "add", "g.txt"], cwd=mp, capture_output=True).returncode == 0
            assert subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "c1"], cwd=mp, capture_output=True).returncode == 0
            assert subprocess.run(["git", "fsck", "--full"], cwd=mp, capture_output=True).returncode == 0
            con = sqlite3.connect(os.path.join(mp, "rl.db"))
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript("CREATE TABLE t(x INT); INSERT INTO t VALUES (7);")
            con.commit()
            assert con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            con.close()
            # SIGKILL zerofs run -> watchdog unmounts -> symlink dangles -> writes & makedirs fail!
            os.kill(out_p["pid"], signal.SIGKILL)
            for _ in range(40):
                if not lib.is_fuse_mounted(out_p["actual_mnt"]):
                    break
                time.sleep(0.15)
            assert not lib.is_fuse_mounted(out_p["actual_mnt"]), "watchdog did not clean rootless mount after SIGKILL"
            open_failed = False
            try:
                open(os.path.join(mp, "shadow.txt"), "w").write("bad")
            except (FileNotFoundError, OSError):
                open_failed = True
            mkdir_failed = False
            try:
                os.makedirs(mp, exist_ok=True)
            except FileExistsError:
                mkdir_failed = True
            migrate_blocked = True
            if guard_fn:
                ok_g2, _ = guard_fn(Path(mp), False)
                migrate_blocked = (not ok_g2)
            assert open_failed and mkdir_failed and migrate_blocked
            record("M2-G4b_rootless_guard_sigkill", "PASS", {"git_ok": True, "sqlite_wal_ok": True, "dangling_open_failed": open_failed, "dangling_mkdir_failed": mkdir_failed, "migrate_guard_compatible": migrate_blocked})
        except Exception as e:
            record("M2-G4b_rootless_guard_sigkill", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G5: Real flush durability barrier + immediate SIGKILL ----------------
        try:
            cfg5 = os.path.join(wd, "cfg5.json")
            json.dump({"schema_version": 1, "flush_secs": 60, "r2": {"endpoint": endpoint, "bucket": "m2bucket", "region": "us-east-1", "allow_http": True}}, open(cfg5, "w"))
            env5a = make_env("host5A")
            env5b = make_env("host5B")
            rc_p, out_p, _, _ = run_cmd([GRAILCTL, "promote", "--config", cfg5, "--dataset", "ds_fl", "--guard-mode", "rootless", "--json"], env5a)
            assert rc_p == 0
            # Write WITHOUT fsync (with flush_secs=60!)
            open(os.path.join(out_p["mount_path"], "barrier.txt"), "w").write("flushed-before-sigkill")
            rc_fl, out_fl, _, err_fl = run_cmd([GRAILCTL, "flush", "--config", cfg5, "--dataset", "ds_fl", "--json"], env5a)
            assert rc_fl == 0 and out_fl["confirmed_generation"] == 2, (rc_fl, out_fl, err_fl)
            # Immediate SIGKILL right after flush!
            os.kill(out_p["pid"], signal.SIGKILL)
            time.sleep(0.5)
            # Promote on Host B with fresh cache and verify file survived!
            rc_pb, out_pb, _, _ = run_cmd([GRAILCTL, "promote", "--config", cfg5, "--dataset", "ds_fl", "--guard-mode", "rootless", "--json"], env5b)
            assert rc_pb == 0
            got = open(os.path.join(out_pb["mount_path"], "barrier.txt")).read()
            assert got == "flushed-before-sigkill", got
            run_cmd([GRAILCTL, "unmount", "--config", cfg5, "--dataset", "ds_fl", "--json"], env5b)
            run_cmd([GRAILCTL, "unmount", "--config", cfg5, "--dataset", "ds_fl", "--json"], env5a)
            record("M2-G5_flush_sigkill", "PASS", {"confirmed_generation": out_fl["confirmed_generation"], "no_fsync_file_survived_sigkill": True})
        except Exception as e:
            record("M2-G5_flush_sigkill", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G6: P0-6 fake pp run --env-file + per-dataset passwords + wrong password + zero leaks ----------------
        try:
            vault_file = os.path.join(wd, "fake_vault.json")
            pw_alpha = "ALPHA-UNIQUE-SECRET-987654"
            pw_beta = "BETA-UNIQUE-SECRET-123456"
            json.dump({
                "pass://<VAULT>/r2-test/access_key_id": ak,
                "pass://<VAULT>/r2-test/secret_access_key": sk,
                "pass://<VAULT>/grail-zerofs-alpha/password": pw_alpha,
                "pass://<VAULT>/grail-zerofs-beta/password": pw_beta,
            }, open(vault_file, "w"))
            fake_pp = os.path.join(wd, "fake_pp")
            open(fake_pp, "w").write(f'''#!/usr/bin/env python3
import json, os, subprocess, sys
vault = json.load(open("{vault_file}"))
args = sys.argv[1:]
assert args[0] == "run" and args[1] == "--env-file"
ef = args[2]
sep = args.index("--")
cmd = args[sep+1:]
env = os.environ.copy()
for line in open(ef):
    line = line.strip()
    if not line or line.startswith("#") or "=" not in line: continue
    k, v = line.split("=", 1)
    env[k] = vault.get(v, v)
sys.exit(subprocess.run(cmd, env=env).returncode)
''')
            os.chmod(fake_pp, 0o755)
            cfg6 = os.path.join(wd, "cfg6.json")
            json.dump({
                "schema_version": 1,
                "host_id": "host_sec",
                "registry_dir": os.path.join(wd, "reg_sec"),
                "runtime_dir": os.path.join(wd, "run_sec"),
                "mount_root": os.path.join(wd, "mnt_sec"),
                "guard_mode": "rootless",
                "r2": {"endpoint": endpoint, "bucket": "m2bucket", "region": "us-east-1", "allow_http": True},
                "datasets": [
                    {"id": "ds_alpha", "prefix": "grail/v1", "credential_ref": "pass://<VAULT>/r2-test", "password_ref": "pass://<VAULT>/grail-zerofs-alpha/password"},
                    {"id": "ds_beta", "prefix": "grail/v1", "credential_ref": "pass://<VAULT>/r2-test", "password_ref": "pass://<VAULT>/grail-zerofs-beta/password"},
                ],
            }, open(cfg6, "w"))
            clean_env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
            rc_a, out_a, _, err_a = run_cmd([GRAILCTL, "promote", "--config", cfg6, "--pp-bin", fake_pp, "--dataset", "ds_alpha", "--json"], clean_env)
            rc_b, out_b, _, err_b = run_cmd([GRAILCTL, "promote", "--config", cfg6, "--pp-bin", fake_pp, "--dataset", "ds_beta", "--json"], clean_env)
            assert rc_a == 0 and rc_b == 0, (rc_a, out_a, err_a, rc_b, out_b, err_b)
            open(os.path.join(out_a["mount_path"], "a.txt"), "w").write("alpha-data")
            open(os.path.join(out_b["mount_path"], "b.txt"), "w").write("beta-data")
            # Check zero secret leaks in registry_dir, status stdout, and /proc/<pid>/cmdline!
            leaks = []
            for secret in (ak, sk, pw_alpha, pw_beta):
                for dp, _, fns in os.walk(os.path.join(wd, "reg_sec")):
                    for fn in fns:
                        txt = open(os.path.join(dp, fn), errors="replace").read()
                        if secret in txt:
                            leaks.append(os.path.join(dp, fn))
                cmd_a = open(f"/proc/{out_a['pid']}/cmdline", "rb").read().decode(errors="replace")
                if secret in cmd_a:
                    leaks.append("cmdline")
            _, _, st_stdout, _ = run_cmd([GRAILCTL, "status", "--config", cfg6, "--pp-bin", fake_pp, "--dataset", "ds_alpha", "--json"], clean_env)
            for secret in (ak, sk, pw_alpha, pw_beta):
                if secret in st_stdout:
                    leaks.append("status_stdout")
            assert not leaks, f"Secret leaks detected: {leaks}"
            # Unmount both and verify runtime zerofs.toml removed
            run_cmd([GRAILCTL, "unmount", "--config", cfg6, "--dataset", "ds_alpha", "--json"], clean_env)
            run_cmd([GRAILCTL, "unmount", "--config", cfg6, "--dataset", "ds_beta", "--json"], clean_env)
            assert not os.path.exists(os.path.join(wd, "run_sec", "workspaces", "ds_alpha", "zerofs.toml"))
            # Wrong password on ds_alpha -> clean rc 3 without damaging volume!
            bad_env = make_env("host_sec_bad", pw="TOTALLY-WRONG-PW")
            rc_bad, out_bad, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_alpha", "--guard-mode", "rootless", "--json"], bad_env)
            assert rc_bad == 3 and out_bad.get("reason") == "invalid_password", (rc_bad, out_bad)
            # Remount ds_alpha with right password -> data 100% intact!
            rc_ok, out_ok, _, _ = run_cmd([GRAILCTL, "promote", "--config", cfg6, "--pp-bin", fake_pp, "--dataset", "ds_alpha", "--json"], clean_env)
            assert rc_ok == 0 and open(os.path.join(out_ok["mount_path"], "a.txt")).read() == "alpha-data"
            run_cmd([GRAILCTL, "unmount", "--config", cfg6, "--dataset", "ds_alpha", "--json"], clean_env)
            record("M2-G6_secrets_pp_wrong_pw", "PASS", {"fake_pp_resolved": True, "distinct_passwords": 2, "secret_leaks": 0, "wrong_pw_rc": rc_bad, "volume_intact_after_wrong_pw": True})
        except Exception as e:
            record("M2-G6_secrets_pp_wrong_pw", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G7: branch/merge/checkpoint create disabled by default ----------------
        try:
            env7 = make_env("host7")
            rc_br, _, _, _ = run_cmd([BOT_WS, "branch", "create", "w", "b", "--from", "c0", "--mnt", "/tmp/x"], env7)
            rc_mg, _, _, _ = run_cmd([BOT_WS, "merge", "w", "--base", "c0", "--branches", "a,b"], env7)
            rc_cp, _, _, _ = run_cmd([BOT_WS, "checkpoint", "create", "w", "c1"], env7)
            assert rc_br == 2 and rc_mg == 2 and rc_cp == 2, (rc_br, rc_mg, rc_cp)
            record("M2-G7_disabled_by_default", "PASS", {"branch_rc": rc_br, "merge_rc": rc_mg, "checkpoint_create_rc": rc_cp})
        except Exception as e:
            record("M2-G7_disabled_by_default", "FAIL", {"error": str(e)})

        # ---------------- M2-G8: Admission control (max_mounts=2 -> 3rd refused with rc=7) ----------------
        try:
            env8 = make_env("host8", extra={"GRAIL_MAX_MOUNTS": "2"})
            r1, _, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "adm1", "--guard-mode", "rootless", "--json"], env8)
            r2, _, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "adm2", "--guard-mode", "rootless", "--json"], env8)
            r3, o3, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "adm3", "--guard-mode", "rootless", "--json"], env8)
            assert r1 == 0 and r2 == 0 and r3 == 7 and o3.get("reason") == "max_mounts_reached", (r1, r2, r3, o3)
            run_cmd([GRAILCTL, "unmount", "--dataset", "adm1", "--json"], env8)
            r3_ok, _, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "adm3", "--guard-mode", "rootless", "--json"], env8)
            assert r3_ok == 0
            run_cmd([GRAILCTL, "unmount", "--dataset", "adm2", "--json"], env8)
            run_cmd([GRAILCTL, "unmount", "--dataset", "adm3", "--json"], env8)
            record("M2-G8_admission_control", "PASS", {"third_mount_rc": r3, "after_unmount_rc": r3_ok})
        except Exception as e:
            record("M2-G8_admission_control", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

        # ---------------- M2-G9: Exact R2 Class A monthly metering + safe hard-limit shutdown ----------------
        try:
            env9 = make_env("host9", extra={"GRAIL_R2_CLASS_A_WARN": "3", "GRAIL_R2_CLASS_A_HARD_LIMIT": "1000"})
            rc_p, out_p, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_bud", "--guard-mode", "rootless", "--json"], env9)
            assert rc_p == 0
            time.sleep(0.4)
            for i in range(4):
                p = os.path.join(out_p["mount_path"], f"w{i}.txt")
                with open(p, "w") as f:
                    f.write(f"payload-{i}")
                    f.flush()
                    os.fsync(f.fileno())
            time.sleep(1.0)
            rc_st, out_st, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds_bud", "--json"], env9)
            assert rc_st == 0
            u = out_st["r2_usage"]
            assert u["counting_mode"] == "exact_otrace_plus_epoch_client" and u["scope"] == "per_host"
            assert u["total"]["class_a"] >= 4 and u["budget_state"] == "warning", u
            cur_a = u["total"]["class_a"]
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds_bud", "--json"], env9)
            # Now remount with a tight hard limit = cur_a + 6, write a file, verify watchdog safely flushes & unmounts!
            tight_limit = cur_a + 28
            env9_tight = make_env("host9", extra={"GRAIL_R2_CLASS_A_WARN": "3", "GRAIL_R2_CLASS_A_HARD_LIMIT": str(tight_limit)})
            rc_p2, out_p2, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_bud", "--guard-mode", "rootless", "--json"], env9_tight)
            assert rc_p2 == 0
            time.sleep(0.4)
            # Write important file + trigger enough Class A ops to cross tight_limit
            with open(os.path.join(out_p2["mount_path"], "must_survive.txt"), "w") as f:
                f.write("saved-before-budget-stop")
            for i in range(4):
                try:
                    with open(os.path.join(out_p2["mount_path"], f"burst{i}.txt"), "w") as f:
                        f.write(f"b{i}")
                        f.flush()
                except OSError:
                    break
                run_cmd([GRAILCTL, "flush", "--dataset", "ds_bud", "--json"], env9_tight)
                time.sleep(0.2)
            # Wait for watchdog to safely stop the runaway writer
            stopped = False
            for _ in range(40):
                st9 = lib.read_json_safe(os.path.join(env9_tight["GRAIL_REGISTRY_DIR"], "workspaces", "ds_bud", "state.json"))
                if st9 and st9.get("status") == "budget_stopped":
                    stopped = True
                    break
                time.sleep(0.25)
            assert stopped, f"Watchdog did not stop volume at hard limit! st={st9}"
            assert st9.get("budget_flushed_cleanly") is True
            # New promote at tight limit MUST be refused with rc 7!
            rc_ref, out_ref, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_bud2", "--guard-mode", "rootless", "--json"], env9_tight)
            assert rc_ref == 7 and out_ref.get("reason") == "r2_class_a_hard_limit", (rc_ref, out_ref)
            # Remount with raised limit -> verify must_survive.txt was NOT lost!
            env9_high = make_env("host9", extra={"GRAIL_R2_CLASS_A_HARD_LIMIT": "10000"})
            rc_p3, out_p3, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds_bud", "--guard-mode", "rootless", "--json"], env9_high)
            assert rc_p3 == 0
            assert open(os.path.join(out_p3["mount_path"], "must_survive.txt")).read() == "saved-before-budget-stop"
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds_bud", "--json"], env9_high)
            record("M2-G9_r2_class_a_budget", "PASS", {"warning_detected_at": cur_a, "tight_hard_limit": tight_limit, "watchdog_budget_stopped": True, "budget_flushed_cleanly": True, "new_mount_refused_rc": rc_ref, "data_survived_budget_stop": True})
        except Exception as e:
            record("M2-G9_r2_class_a_budget", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-500:]})

    finally:
        # Emergency cleanup of any leftover mounts/processes under wd
        try:
            with open("/proc/mounts") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 2 and wd in parts[1]:
                        subprocess.run(["sudo", "-n", "fusermount3", "-uz", parts[1]], capture_output=True)
                        subprocess.run(["fusermount3", "-uz", parts[1]], capture_output=True)
        except Exception:
            pass
        for pid in os.listdir("/proc"):
            if not pid.isdigit(): continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace")
            except OSError:
                continue
            if wd in cmd and "test_m2_gates" not in cmd:
                subprocess.run(["sudo", "-n", "kill", "-9", pid], capture_output=True)
                try: os.kill(int(pid), signal.SIGKILL)
                except OSError: pass
        rc.kill(); rc.wait(timeout=5); rclog.close()
        subprocess.run(["sudo", "-n", "rm", "-rf", wd], capture_output=True)

        summary = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "total_elapsed_s": round(time.monotonic() - t0, 2),
            "mem_available_mib": lib.read_mem_available_mib(),
            "results": results,
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"\nSaved M2 report to {REPORT_PATH} (elapsed {summary['total_elapsed_s']}s, MemAvailable {summary['mem_available_mib']} MiB)")

    all_pass = all(v["status"] == "PASS" for v in results.values()) and len(results) == 10
    return 0 if all_pass else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

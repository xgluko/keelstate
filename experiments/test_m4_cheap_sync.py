#!/usr/bin/env python3
"""M4 Cheap-Sync regression & bidirectional cross-version compatibility suite (6e4b2f5 <-> cheap-sync)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json, tomllib, os, shutil, signal, socket, sqlite3, subprocess, sys, tempfile, time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
OLD_CTL = "./bin/grailctl"

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def run_ctl(ctl, args, env, timeout=60):
    r = subprocess.run([ctl] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw": r.stdout}
    return r.returncode, out, r.stderr

def main():
    assert os.path.exists(OLD_CTL), f"Missing baseline grailctl at {OLD_CTL}"
    wd = _proc.mkdtemp(prefix="grail-m4-test-")
    s3dir = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    port = free_port()
    rc_proc = _proc.spawn(
        ["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)

    def make_env(host_id, pw="good-password-12345"):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host_id,
            "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{host_id}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{host_id}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{host_id}"),
            "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{port}",
            "GRAIL_R2_BUCKET": "bkt",
            "GRAIL_R2_REGION": "us-east-1",
            "GRAIL_R2_PREFIX": "grail/m4test",
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "ak123456",
            "AWS_SECRET_ACCESS_KEY": "sk123456",
            "ZEROFS_PASSWORD": pw,
        })
        return e

    results = []
    try:
        # 1. Create volume on OLD (6e4b2f5), write file + SQLite DB, flush + unmount
        env_old = make_env("host_old")
        rc, o, err = run_ctl(OLD_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless"], env_old)
        assert rc == 0 and o["epoch"] == 1, (rc, o, err)
        mp_old = o["mount_path"]
        open(os.path.join(mp_old, "from_old.txt"), "w").write("hello-from-6e4b2f5")
        con = sqlite3.connect(os.path.join(mp_old, "state.db"))
        con.execute("CREATE TABLE kv(k TEXT, v TEXT);")
        con.execute("INSERT INTO kv VALUES('origin', '6e4b2f5');")
        con.commit(); con.close()
        rc, o, err = run_ctl(OLD_CTL, ["flush", "--dataset", "xver"], env_old)
        assert rc == 0, (rc, o, err)
        rc, o, err = run_ctl(OLD_CTL, ["unmount", "--dataset", "xver"], env_old)
        assert rc == 0, (rc, o, err)
        results.append(("T1_old_create_and_flush", "PASS"))

        # 2. Legacy fallback wrong password on NEW (cheap-sync) MUST fail with rc=3 and NOT bump epoch (still 1)
        env_new_bad = make_env("host_new", pw="wrong-password-9999")
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless"], env_new_bad)
        assert rc == 3 and o.get("reason") == "invalid_password", (rc, o, err)
        rc_s, os_s, _ = run_ctl(NEW_CTL, ["status", "--dataset", "xver"], make_env("host_new"))
        assert os_s["r2_epoch"] == 1 and os_s["r2_owner"] == "host_old", os_s
        results.append(("T2_old_to_new_wrong_pw_no_epoch_bump", "PASS"))

        # 3. Handover OLD (6e4b2f5) -> NEW (cheap-sync): reads old data, writes new data with ignore_fsync=true, flushes, SIGKILLs!
        env_new = make_env("host_new")
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless", "--profile", "mirror"], env_new)
        assert rc == 0 and o["epoch"] == 2, (rc, o, err)
        assert o["sync_profile"] == "mirror" and o["ignore_fsync"] is True and o["flush_secs"] == 300, o
        mp_new = o["mount_path"]
        assert open(os.path.join(mp_new, "from_old.txt")).read() == "hello-from-6e4b2f5"
        con = sqlite3.connect(os.path.join(mp_new, "state.db"))
        assert con.execute("SELECT v FROM kv WHERE k='origin'").fetchone()[0] == "6e4b2f5"
        con.execute("INSERT INTO kv VALUES('updated_by', 'cheap-sync');")
        con.commit(); con.close()
        open(os.path.join(mp_new, "from_new.txt"), "w").write("hello-from-cheap-sync")

        # Status must show the active mount profile even when status itself is called without --profile.
        _, st_m, _ = run_ctl(NEW_CTL, ["status", "--dataset", "xver"], env_new)
        assert st_m["sync_profile"] == "mirror" and st_m["ignore_fsync"] is True and st_m["flush_secs"] == 300, st_m
        with open(os.path.join(env_new["GRAIL_RUNTIME_DIR"], "workspaces", "xver", "zerofs.toml"), "rb") as f:
            zc = tomllib.load(f)
        assert zc["filesystem"]["ignore_fsync"] is True and zc["lsm"]["flush_interval_secs"] == 300, zc["lsm"]
        rc_x, o_x, _ = run_ctl(NEW_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless", "--reuse-if-owner"], env_new)
        assert rc_x == 2 and o_x.get("reason") == "profile_mismatch", (rc_x, o_x)

        # Test --reuse-if-owner (0 Class A)
        rc_r, o_r, err_r = run_ctl(NEW_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless", "--reuse-if-owner", "--profile", "mirror"], env_new)
        assert rc_r == 0 and o_r.get("reused") is True and o_r["epoch"] == 2, (rc_r, o_r, err_r)
        results.append(("T3_warm_reuse_if_owner", "PASS"))

        # Test --skip-owner-update flush + SIGKILL durability!
        rc_f, o_f, err_f = run_ctl(NEW_CTL, ["flush", "--dataset", "xver", "--skip-owner-update"], env_new)
        assert rc_f == 0 and o_f.get("owner_updated") is False, (rc_f, o_f, err_f)
        # Kill ZeroFS server abruptly right after flush!
        os.kill(int(o["pid"]), signal.SIGKILL)
        time.sleep(0.3)
        run_ctl(NEW_CTL, ["unmount", "--dataset", "xver"], env_new)
        results.append(("T4_ignore_fsync_flush_sigkill", "PASS"))

        # 4. Fast pw_verifier wrong-password rejection on NEW (0 S3 writes, epoch stays 2!)
        rc_b, o_b, _ = run_ctl(NEW_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless"], make_env("host_new2", pw="wrong-password-9999"))
        assert rc_b == 3 and o_b.get("reason") == "invalid_password", (rc_b, o_b)
        _, os_s2, _ = run_ctl(NEW_CTL, ["status", "--dataset", "xver"], env_new)
        assert os_s2["r2_epoch"] == 2 and os_s2["r2_owner"] == "host_new", os_s2
        results.append(("T5_fast_pw_verifier_rejects_wrong_pw_0_writes", "PASS"))

        # 5. Handover NEW (cheap-sync) -> OLD (6e4b2f5): verifies full backwards compatibility!
        rc, o, err = run_ctl(OLD_CTL, ["promote", "--dataset", "xver", "--guard-mode", "rootless"], env_old)
        assert rc == 0 and o["epoch"] == 3, (rc, o, err)
        mp_old2 = o["mount_path"]
        assert open(os.path.join(mp_old2, "from_old.txt")).read() == "hello-from-6e4b2f5"
        assert open(os.path.join(mp_old2, "from_new.txt")).read() == "hello-from-cheap-sync"
        con = sqlite3.connect(os.path.join(mp_old2, "state.db"))
        rows = dict(con.execute("SELECT k, v FROM kv").fetchall())
        con.close()
        assert rows == {"origin": "6e4b2f5", "updated_by": "cheap-sync"}, rows
        run_ctl(OLD_CTL, ["unmount", "--dataset", "xver"], env_old)
        results.append(("T6_new_to_old_handover_and_sigkill_recovery", "PASS"))

        # 6. Default profile: an acknowledged fsync survives SIGKILL without grailctl flush.
        log = os.path.join(wd, "flush-calls.log")
        wrapper = os.path.join(wd, "zerofs-wrapper")
        with open(wrapper, "w") as f:
            f.write("#!/usr/bin/env python3\nimport os, sys\n"
                    f"if len(sys.argv) > 1 and sys.argv[1] == 'flush':\n"
                    f"    mounts = open('/proc/self/mountinfo').read()\n"
                    f"    with open({log!r}, 'a') as l:\n"
                    f"        l.write(('mounted' if {os.path.join(wd, 'run-host_prof', 'workspaces', 'prof', 'mnt')!r} in mounts else 'unmounted') + '\\n')\n"
                    f"os.execv({os.path.join(WT, 'bin', 'zerofs')!r}, [{os.path.join(WT, 'bin', 'zerofs')!r}] + sys.argv[1:])\n")
        os.chmod(wrapper, 0o755)
        env_p = make_env("host_prof")
        env_p["GRAIL_ZEROFS_BIN"] = wrapper

        def ok(args, env=env_p):
            rc, out, err = run_ctl(NEW_CTL, args[:1] + ["--dataset", "prof"] + args[1:], env)
            assert rc == 0, (args, rc, out, err)
            return out

        def flush_calls():
            if not os.path.exists(log):
                return []
            with open(log) as f:
                return f.read().splitlines()

        o_d = ok(["promote", "--guard-mode", "rootless"])
        assert o_d["sync_profile"] == "default" and o_d["ignore_fsync"] is False and o_d["flush_secs"] == 10, o_d
        st_d = ok(["status"])
        assert st_d["sync_profile"] == "default" and st_d["ignore_fsync"] is False and st_d["flush_secs"] == 10, st_d
        with open(os.path.join(env_p["GRAIL_RUNTIME_DIR"], "workspaces", "prof", "zerofs.toml"), "rb") as f:
            zc = tomllib.load(f)
        assert not zc.get("filesystem", {}).get("ignore_fsync", False)
        assert zc["lsm"]["flush_interval_secs"] == 10
        assert zc["cache"]["warm_metadata"] == "off"
        with open(os.path.join(o_d["mount_path"], "fsynced.txt"), "w") as f:
            f.write("fsync-is-durable-by-default")
            f.flush()
            os.fsync(f.fileno())
            os.kill(int(o_d["pid"]), signal.SIGKILL)
            time.sleep(0.3)
        run_ctl(NEW_CTL, ["unmount", "--dataset", "prof"], env_p)
        o_d = ok(["promote", "--guard-mode", "rootless"])
        with open(os.path.join(o_d["mount_path"], "fsynced.txt")) as f:
            assert f.read() == "fsync-is-durable-by-default"
        results.append(("T7_default_profile_fsync_survives_sigkill", "PASS"))

        # 7. Unmount: default flushes before and after detaching; mirror flushes once after detaching.
        rc_n, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "prof", "--no-flush"], env_p)
        assert rc_n == 2, rc_n
        with open(os.path.join(o_d["mount_path"], "before_unmount.txt"), "w") as f:
            f.write("default-unmount")
        open(log, "w").close()
        u = ok(["unmount"])
        assert u["flushed"] is True and flush_calls() == ["mounted", "unmounted"], (u, flush_calls())

        cfg_p = os.path.join(wd, "profiles.json")
        with open(cfg_p, "w") as f:
            json.dump({"datasets": [{"id": "prof", "sync_profile": "mirror"}, {"id": "other", "sync_profile": "default"}]}, f)
        o_m = ok(["promote", "--guard-mode", "rootless", "--config", cfg_p])
        assert o_m["sync_profile"] == "mirror" and o_m["ignore_fsync"] is True and o_m["flush_secs"] == 300, o_m
        with open(os.path.join(o_m["mount_path"], "before_unmount.txt")) as f:
            assert f.read() == "default-unmount"

        # Autostart preserves a profile selected only through the CLI.
        ok(["unmount"])
        o_m = ok(["promote", "--guard-mode", "rootless", "--profile", "mirror"])
        # Stop both processes to simulate a lost mount, then autostart.
        actual = o_m["actual_mnt"]
        subprocess.run(["fusermount3", "-u", "-z", actual], capture_output=True)
        for key in ("mnt_pid", "pid"):
            try:
                os.kill(int(o_m[key]), signal.SIGKILL)
            except ProcessLookupError:
                pass
        time.sleep(0.3)
        rec = ok(["reconcile", "--autostart"])
        st_m = ok(["status"])
        assert st_m["mounted"] and st_m["sync_profile"] == "mirror" and st_m["flush_secs"] == 300, (rec, st_m)
        with open(os.path.join(st_m["mount_path"], "mirror_unmount.txt"), "w") as f:
            f.write("mirror-unmount")
        open(log, "w").close()
        u = ok(["unmount"])
        assert u["flushed"] is True and flush_calls() == ["unmounted"], (u, flush_calls())
        results.append(("T8_unmount_flush_order_per_profile_and_config", "PASS"))

        # A plain promote returns to the safe default profile.
        o_d = ok(["promote", "--guard-mode", "rootless"])
        assert o_d["sync_profile"] == "default" and o_d["ignore_fsync"] is False, o_d
        with open(os.path.join(o_d["mount_path"], "mirror_unmount.txt")) as f:
            assert f.read() == "mirror-unmount"
        ok(["unmount"])
        with open(cfg_p, "w") as f:
            json.dump({"datasets": [{"id": "prof", "sync_profile": "typo"}]}, f)
        rc_i, o_i, _ = run_ctl(NEW_CTL, ["promote", "--dataset", "prof", "--guard-mode", "rootless", "--config", cfg_p], env_p)
        assert rc_i == 2 and o_i.get("reason") == "invalid_config", (rc_i, o_i)
        results.append(("T9_plain_promote_restores_default_and_invalid_profile_rejected", "PASS"))

        print(json.dumps({"ok": True, "tests": results}, indent=2))
    finally:
        rc_proc.kill(); rc_proc.wait(timeout=5)
        shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()

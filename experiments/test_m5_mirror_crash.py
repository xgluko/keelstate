#!/usr/bin/env python3
"""M5 Crash-Before-Flush Test: 30 SIGKILL rounds in mirror profile (15 tmp+rename, 15 in-place SQLite backup)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json, os, shutil, signal, socket, sqlite3, subprocess, sys, tempfile, threading, time

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CTL = os.path.join(WT, "bin", "grailctl")

def fp():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def ctl(args, env, check=True):
    r = subprocess.run([CTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=60)
    out = json.loads(r.stdout) if r.stdout.strip() else {}
    if check and r.returncode != 0:
        raise RuntimeError(f"{args} rc={r.returncode}: {out} | {r.stderr[:200]}")
    return r.returncode, out

def main():
    wd = _proc.mkdtemp(prefix="grail-m5-crash-")
    s3dir = os.path.join(wd, "s3"); os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    port = fp()
    rc = _proc.spawn(["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{port}", "--auth-key", "ak123456,sk123456"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)

    env = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
    env.update({
        "GRAIL_HOST_ID": "crash_h1", "GRAIL_R2_CONFIG": "none",
        "GRAIL_REGISTRY_DIR": os.path.join(wd, "reg"),
        "GRAIL_RUNTIME_DIR": os.path.join(wd, "run"),
        "GRAIL_MOUNT_ROOT": os.path.join(wd, "mnt"),
        "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{port}", "GRAIL_R2_BUCKET": "bkt",
        "GRAIL_R2_REGION": "us-east-1", "GRAIL_R2_PREFIX": "grail/m5crash",
        "GRAIL_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "ak123456", "AWS_SECRET_ACCESS_KEY": "sk123456",
        "ZEROFS_PASSWORD": "good-password-12345",
    })

    # Prepare source SQLite DB (~120 KiB so backup takes several pages)
    src_db = os.path.join(wd, "src.db")
    con = sqlite3.connect(src_db)
    con.execute("CREATE TABLE items(id INT PRIMARY KEY, body TEXT)")
    con.executemany("INSERT INTO items VALUES(?, ?)", [(i, f"v0-payload-{i}-" + "x" * 200) for i in range(400)])
    con.commit(); con.close()

    stats = {
        "tmp_rename": {"rounds": 0, "mounted_ok": 0, "baseline_intact": 0, "sqlite_ok": 0, "sqlite_corrupt": 0, "partial_states": {}},
        "in_place": {"rounds": 0, "mounted_ok": 0, "baseline_intact": 0, "sqlite_ok": 0, "sqlite_corrupt": 0, "partial_states": {}},
    }

    try:
        # Seed baseline & flush durably
        _, o0 = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env)
        mp = o0["mount_path"]
        open(os.path.join(mp, "baseline.txt"), "w").write("BASELINE_MUST_NEVER_BE_LOST")
        shutil.copyfile(src_db, os.path.join(mp, "state.db"))
        open(os.path.join(mp, "current.json"), "w").write(json.dumps({"gen": "v0"}))
        ctl(["flush", "--dataset", "ds"], env)
        ctl(["unmount", "--dataset", "ds"], env)

        for r_idx in range(30):
            mode = "tmp_rename" if r_idx < 15 else "in_place"
            st_m = stats[mode]
            st_m["rounds"] += 1

            _, o = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env)
            mp = o["mount_path"]
            srv_pid = int(o["pid"])

            # Spawn writer thread doing files + sqlite backup + receipt WITHOUT calling grailctl flush
            def writer():
                try:
                    for j in range(10):
                        with open(os.path.join(mp, f"unflushed_{r_idx}_{j}.txt"), "w") as f:
                            f.write("u" * 4096); f.flush(); os.fsync(f.fileno())
                    scon = sqlite3.connect(src_db)
                    target = os.path.join(mp, "state.db.tmp") if mode == "tmp_rename" else os.path.join(mp, "state.db")
                    dcon = sqlite3.connect(target)
                    scon.backup(dcon, pages=10)
                    dcon.close(); scon.close()
                    if mode == "tmp_rename":
                        os.replace(target, os.path.join(mp, "state.db"))
                    with open(os.path.join(mp, "current.json.tmp"), "w") as f:
                        json.dump({"gen": f"unflushed_{r_idx}"}, f); f.flush(); os.fsync(f.fileno())
                    os.replace(os.path.join(mp, "current.json.tmp"), os.path.join(mp, "current.json"))
                except Exception:
                    pass

            t = threading.Thread(target=writer, daemon=True)
            t.start()
            # Kill mid-copy (varying delay 2ms..35ms)
            time.sleep(0.002 + (r_idx % 7) * 0.005)
            try:
                os.kill(srv_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            t.join(timeout=2.0)
            time.sleep(0.15)
            ctl(["unmount", "--dataset", "ds"], env, check=False)

            # Remount & verify!
            _, ov = ctl(["promote", "--dataset", "ds", "--guard-mode", "rootless", "--profile", "mirror"], env)
            st_m["mounted_ok"] += 1
            mpv = ov["mount_path"]
            base_ok = open(os.path.join(mpv, "baseline.txt")).read() == "BASELINE_MUST_NEVER_BE_LOST"
            if base_ok:
                st_m["baseline_intact"] += 1
            # Check SQLite integrity
            try:
                c = sqlite3.connect(os.path.join(mpv, "state.db"))
                ic = c.execute("PRAGMA integrity_check").fetchone()[0]
                cnt = c.execute("SELECT COUNT(*) FROM items").fetchone()[0]
                c.close()
                if ic == "ok" and cnt == 400:
                    st_m["sqlite_ok"] += 1
                else:
                    st_m["sqlite_corrupt"] += 1
            except Exception as ex:
                st_m["sqlite_corrupt"] += 1
                ic = f"err:{type(ex).__name__}"
            cur_gen = json.load(open(os.path.join(mpv, "current.json"))).get("gen")
            extra_files = [fn for fn in os.listdir(mpv) if fn.startswith("unflushed_") or fn.endswith(".tmp")]
            pstate = f"gen={cur_gen},extra={len(extra_files)},db={ic}"
            st_m["partial_states"][pstate] = st_m["partial_states"].get(pstate, 0) + 1
            ctl(["unmount", "--dataset", "ds"], env)

        out = {"ok": True, "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "stats": stats}
        with open(os.path.join(WT, "experiments", "m5-mirror-crash-report.json"), "w") as f:
            json.dump(out, f, indent=2)
        print(json.dumps(out, indent=2))
    finally:
        rc.kill(); rc.wait(timeout=5)
        shutil.rmtree(wd, ignore_errors=True)

if __name__ == "__main__":
    with _proc.session():
        main()

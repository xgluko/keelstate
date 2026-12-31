#!/usr/bin/env python3
"""
End-to-End Regression Suite (R13-R16) for bot-ws Workspace Manager CLI.
Single-command run: python3 ./experiments/test_bot_ws_e2e.py
Outputs JSON report to ./experiments/bot-ws-e2e-report.json
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback

TREE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BOT_WS = os.path.join(TREE_ROOT, "bin", "bot-ws")
RCLONE = "rclone"
REPORT_PATH = os.path.join(TREE_ROOT, "experiments", "bot-ws-e2e-report.json")

AK = "e2eak"
SK = "e2esk"
PW = "e2e-test-pw-99999"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def read_mem_available_gib() -> float:
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return round(int(line.split()[1]) / (1024 * 1024), 2)
    return 0.0


def is_mounted(mnt: str) -> bool:
    mnt = os.path.abspath(mnt)
    with open("/proc/mounts") as f:
        return any(line.split()[1] == mnt for line in f if len(line.split()) >= 2)


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def run_bot_ws(args: list, env: dict, check: bool = True, timeout: float = 60.0):
    r = subprocess.run([BOT_WS] + args, env=env, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"bot-ws {' '.join(args)} failed (rc={r.returncode}):\nSTDOUT: {r.stdout}\nSTDERR: {r.stderr}")
    parsed = None
    if r.stdout.strip().startswith("{"):
        try:
            parsed = json.loads(r.stdout)
        except Exception:
            pass
    return r.returncode, parsed, r.stdout, r.stderr


def main() -> int:
    t0 = time.monotonic()
    workdir = _proc.mkdtemp(prefix="zfs-s3-e2e-")
    s3_dir = os.path.join(workdir, "s3data")
    os.makedirs(os.path.join(s3_dir, "e2ebucket"), exist_ok=True)
    s3_port = find_free_port()
    s3_endpoint = f"http://127.0.0.1:{s3_port}"

    state_a = os.path.join(workdir, "state_a")
    state_b = os.path.join(workdir, "state_b")
    state_c = os.path.join(workdir, "state_c")

    base_env = os.environ.copy()
    base_env.update({
        "BOT_WS_S3_URL": "s3://e2ebucket",
        "BOT_WS_S3_ENDPOINT": s3_endpoint,
        "BOT_WS_ACCESS_KEY": AK,
        "BOT_WS_SECRET_KEY": SK,
        "BOT_WS_PASSWORD": PW,
        "BOT_WS_ALLOW_HTTP": "true",
        "BOT_WS_ALLOW_EXPERIMENTAL_BRANCHES": "1",
        "BOT_WS_RUNTIME_DIR": os.path.join(workdir, "runtime"),
    })
    env_a = {**base_env, "BOT_WS_STATE_DIR": state_a}
    env_b = {**base_env, "BOT_WS_STATE_DIR": state_b}
    env_c = {**base_env, "BOT_WS_STATE_DIR": state_c}

    rclone_log = open(os.path.join(workdir, "rclone.log"), "w")
    rclone_p = _proc.spawn(
        [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{s3_port}", "--auth-key", f"{AK},{SK}"],
        stdout=rclone_log, stderr=subprocess.STDOUT,
    )

    results = {}

    def record(name: str, status: str, details: dict):
        results[name] = {"status": status, **details}
        print(f"[{status}] {name}: {json.dumps(details)}", flush=True)

    try:
        # Wait for rclone S3 port
        for _ in range(50):
            try:
                with socket.create_connection(("127.0.0.1", s3_port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)

        mnt_a = os.path.join(workdir, "mnt_a")
        mnt_b = os.path.join(workdir, "mnt_b")
        mnt_c = os.path.join(workdir, "mnt_c")
        mnt_bra = os.path.join(workdir, "mnt_bra")
        mnt_brb = os.path.join(workdir, "mnt_brb")
        mnt_brb_restored = os.path.join(workdir, "mnt_brb_restored")

        # ==================== R13: Account-Loss Handover + Watchdog ====================
        try:
            _, m_a, _, _ = run_bot_ws(
                ["mount", "ws1", "--mnt", mnt_a, "--flush-secs", "5", "--mem-gb", "0.125", "--disk-gb", "0.5", "--watchdog", "--json"],
                env_a,
            )

            # Populate git repo + SQLite WAL + regular files on Bot A
            repo_a = os.path.join(mnt_a, "repo")
            os.makedirs(repo_a, exist_ok=True)
            subprocess.run(["git", "init", "-q"], cwd=repo_a, check=True)
            subprocess.run(["git", "config", "user.email", "bot@test.local"], cwd=repo_a, check=True)
            subprocess.run(["git", "config", "user.name", "Bot A"], cwd=repo_a, check=True)
            for i in range(3):
                with open(os.path.join(repo_a, f"file_{i}.txt"), "w") as f:
                    f.write(f"commit {i} payload\n")
                subprocess.run(["git", "add", "."], cwd=repo_a, check=True)
                subprocess.run(["git", "commit", "-q", "-m", f"c{i}"], cwd=repo_a, check=True)

            db_a = os.path.join(mnt_a, "app.db")
            con = sqlite3.connect(db_a)
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
            con.executemany("INSERT INTO items(val) VALUES (?)", [(f"row-{i}",) for i in range(100)])
            con.commit()
            con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            con.close()

            payload_bytes = b"critical-bot-a-state-" + os.urandom(4096)
            payload_sha = sha256_bytes(payload_bytes)
            with open(os.path.join(mnt_a, "state.bin"), "wb") as f:
                f.write(payload_bytes)
                f.flush()
                os.fsync(f.fileno())

            # Flush Bot A to S3 before Bot B takes over (simulating committed TXG)
            run_bot_ws(["checkpoint", "create", "ws1", "pre-handover", "--json"], env_a)

            # Bot B performs cold-start handover while Bot A is still running!
            _, m_b, _, _ = run_bot_ws(
                ["handover", "ws1", "--mnt", mnt_b, "--flush-secs", "5", "--mem-gb", "0.125", "--disk-gb", "0.5", "--watchdog", "--json"],
                env_b,
            )

            # Force Bot A to attempt a write/flush so SlateDB CAS fences Bot A!
            def _trigger_fence():
                try:
                    with open(os.path.join(mnt_a, "fenced_write.txt"), "w") as f:
                        f.write("should-be-fenced\n")
                        f.flush()
                        os.fsync(f.fileno())
                except Exception:
                    pass
                subprocess.run(
                    [os.path.join(TREE_ROOT, "bin", "zerofs"), "flush", "-c", os.path.join(state_a, "workspaces", "ws1", "zerofs.toml")],
                    capture_output=True, timeout=6,
                )

            try:
                subprocess.run(
                    [sys.executable, "-c",
                     f"import os, subprocess\n"
                     f"try:\n"
                     f"  f=open({os.path.join(mnt_a, 'fenced_write.txt')!r},'w'); f.write('x'); f.flush(); os.fsync(f.fileno()); f.close()\n"
                     f"except Exception: pass\n"
                     f"subprocess.run([{os.path.join(TREE_ROOT,'bin','zerofs')!r},'flush','-c',{os.path.join(state_a,'workspaces','ws1','zerofs.toml')!r}])\n"],
                    capture_output=True, timeout=10,
                )
            except subprocess.TimeoutExpired:
                pass

            # Wait up to 8s for Bot A watchdog to detect fencing and auto-clean mnt_a!
            t_wd = time.monotonic()
            wd_cleaned = False
            a_status = None
            for _ in range(40):
                if not is_mounted(mnt_a):
                    st_a = json.load(open(os.path.join(state_a, "workspaces", "ws1", "state.json")))
                    a_status = st_a.get("status")
                    if a_status in ("fenced", "crashed"):
                        wd_cleaned = True
                        break
                time.sleep(0.2)
            wd_elapsed = round(time.monotonic() - t_wd, 2)

            # Verify Bot B recovered 100% of git + SQLite + binary file
            fsck = subprocess.run(["git", "fsck", "--full"], cwd=os.path.join(mnt_b, "repo"), capture_output=True, text=True)
            con_b = sqlite3.connect(os.path.join(mnt_b, "app.db"))
            ic = con_b.execute("PRAGMA integrity_check").fetchone()[0]
            cnt = con_b.execute("SELECT COUNT(*) FROM items").fetchone()[0]
            con_b.close()
            got_sha = sha256_bytes(open(os.path.join(mnt_b, "state.bin"), "rb").read())

            r13_ok = (
                wd_cleaned
                and (not is_mounted(mnt_a))
                and m_b["time_to_ready_s"] < 2.0
                and fsck.returncode == 0
                and ic == "ok"
                and cnt == 100
                and got_sha == payload_sha
            )
            record("R13", "PASS" if r13_ok else "FAIL", {
                "handover_time_to_ready_s": m_b["time_to_ready_s"],
                "watchdog_auto_cleaned_mnt_a": wd_cleaned,
                "bot_a_final_status": a_status,
                "watchdog_cleanup_s": wd_elapsed,
                "git_fsck_rc": fsck.returncode,
                "sqlite_integrity": ic,
                "sqlite_rows": cnt,
                "binary_sha_match": got_sha == payload_sha,
            })
        except Exception as e:
            record("R13", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ==================== R14: Swarm Split-Brain + Branch Crash + Restore ====================
        try:
            os.makedirs(os.path.join(mnt_b, "docs"), exist_ok=True)
            with open(os.path.join(mnt_b, "docs/shared.txt"), "w") as f:
                f.write("line1-base\nline2-base\nline3-base\nline4-base\nline5-base\n")
            with open(os.path.join(mnt_b, "docs/conflict.txt"), "w") as f:
                f.write("header\nvalue=base\nfooter\n")
            with open(os.path.join(mnt_b, "docs/moddel.txt"), "w") as f:
                f.write("to be modified or deleted\n")
            with open(os.path.join(mnt_b, "docs/oldname.txt"), "w") as f:
                f.write("rename target content\n")
            with open(os.path.join(mnt_b, "asset.bin"), "wb") as f:
                f.write(b"\x00\x01BASE_BINARY\xff")

            run_bot_ws(["checkpoint", "create", "ws1", "c0", "--json"], env_b)

            _, ba_res, _, _ = run_bot_ws(["branch", "create", "ws1", "br-a", "--from", "c0", "--mnt", mnt_bra, "--json"], env_b)
            _, bb_res, _, _ = run_bot_ws(["branch", "create", "ws1", "br-b", "--from", "c0", "--mnt", mnt_brb, "--json"], env_b)

            # Edits in Branch A
            with open(os.path.join(mnt_bra, "docs/only_a.txt"), "w") as f:
                f.write("created in A\n")
            with open(os.path.join(mnt_bra, "docs/shared.txt"), "w") as f:
                f.write("line1-EDITED-BY-A\nline2-base\nline3-base\nline4-base\nline5-base\n")
            with open(os.path.join(mnt_bra, "docs/conflict.txt"), "w") as f:
                f.write("header\nvalue=branchA\nfooter\n")
            with open(os.path.join(mnt_bra, "docs/moddel.txt"), "w") as f:
                f.write("modified by A\n")
            os.rename(os.path.join(mnt_bra, "docs/oldname.txt"), os.path.join(mnt_bra, "docs/renamed_by_a.txt"))
            with open(os.path.join(mnt_bra, "asset.bin"), "wb") as f:
                f.write(b"\x00\x01BRANCH_A_BIN\xaa")

            # Edits in Branch B (including whiteout delete of docs/moddel.txt)
            with open(os.path.join(mnt_brb, "docs/only_b.txt"), "w") as f:
                f.write("created in B\n")
            with open(os.path.join(mnt_brb, "docs/shared.txt"), "w") as f:
                f.write("line1-base\nline2-base\nline3-base\nline4-base\nline5-EDITED-BY-B\n")
            with open(os.path.join(mnt_brb, "docs/conflict.txt"), "w") as f:
                f.write("header\nvalue=branchB\nfooter\n")
            os.unlink(os.path.join(mnt_brb, "docs/moddel.txt"))
            with open(os.path.join(mnt_brb, "docs/oldname.txt"), "w") as f:
                f.write("rename target content\nmodified-by-B\n")
            with open(os.path.join(mnt_brb, "asset.bin"), "wb") as f:
                f.write(b"\x00\x01BRANCH_B_BIN\xbb")

            # Sync both branches to S3
            _, sync_a, _, _ = run_bot_ws(["branch", "sync", "ws1", "br-a", "--json"], env_b)
            _, sync_b, _, _ = run_bot_ws(["branch", "sync", "ws1", "br-b", "--json"], env_b)

            # Simulate crash + complete local disk wipe of Branch B!
            subprocess.run(["sudo", "-n", "umount", "-l", mnt_brb], check=True)
            subprocess.run(["sudo", "-n", "rm", "-rf", os.path.join(state_b, "branches", "ws1", "br-b")], check=True)

            # Restore Branch B from S3 on fresh mountpoint
            _, rest_b, _, _ = run_bot_ws(
                ["branch", "restore", "ws1", "br-b", "--from", "c0", "--mnt", mnt_brb_restored, "--json"],
                env_b,
            )

            r14_ok = (
                ba_res["time_s"] < 2.0
                and bb_res["time_s"] < 1.0
                and os.path.exists(os.path.join(mnt_brb_restored, "docs/only_b.txt"))
                and open(os.path.join(mnt_brb_restored, "docs/only_b.txt")).read().strip() == "created in B"
                and not os.path.exists(os.path.join(mnt_brb_restored, "docs/moddel.txt"))  # whiteout survived!
                and "line5-EDITED-BY-B" in open(os.path.join(mnt_brb_restored, "docs/shared.txt")).read()
                and open(os.path.join(mnt_brb_restored, "asset.bin"), "rb").read() == b"\x00\x01BRANCH_B_BIN\xbb"
            )
            record("R14", "PASS" if r14_ok else "FAIL", {
                "branch_a_create_s": ba_res["time_s"],
                "branch_b_create_s": bb_res["time_s"],
                "sync_b_files": sync_b["files_count"],
                "sync_b_whiteouts": sync_b["whiteouts_count"],
                "restore_b_s": rest_b["time_s"],
                "whiteout_deletion_survived": not os.path.exists(os.path.join(mnt_brb_restored, "docs/moddel.txt")),
            })
        except Exception as e:
            record("R14", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ==================== R15: Agentic 3-Way Merge + Crash-Safe Publish ====================
        try:
            # 1. Dry merge detects exact conflicts
            rc_dry, dry_res, _, _ = run_bot_ws(
                ["merge", "ws1", "--base", "c0", "--branches", "br-a,br-b", "--json"],
                env_b, check=False,
            )
            conflict_types = sorted([c["type"] for c in dry_res["conflicts"]])

            # 2. Publish without resolutions must be rejected (rc == 2)
            rc_rej, rej_res, _, _ = run_bot_ws(
                ["merge", "ws1", "--base", "c0", "--branches", "br-a,br-b", "--publish", "--json"],
                env_b, check=False,
            )

            # 3. Supply agentic resolutions JSON and --publish
            resolutions = {
                "docs/conflict.txt": {"action": "custom_file", "content": "header\nvalue=agent_merged_A_and_B\nfooter\n"},
                "docs/moddel.txt": {"action": "delete"},
                "docs/oldname.txt": {"action": "keep_a"},
                "asset.bin": {"action": "keep_b"},
            }
            res_path = os.path.join(workdir, "resolutions.json")
            with open(res_path, "w") as f:
                json.dump(resolutions, f, indent=2)

            rc_pub, pub_res, _, _ = run_bot_ws(
                ["merge", "ws1", "--base", "c0", "--branches", "br-a,br-b", "--resolutions", res_path, "--publish", "--json"],
                env_b, check=False,
            )

            # 4. SIGKILL Bot B's main zerofs server immediately after publish!
            st_b = json.load(open(os.path.join(state_b, "workspaces", "ws1", "state.json")))
            os.kill(st_b["srv_pid"], signal.SIGKILL)
            # Wait for Bot B's watchdog to clean up mnt_b
            for _ in range(30):
                if not is_mounted(mnt_b):
                    break
                time.sleep(0.2)

            # 5. Cold-start handover on Bot C (brand-new cache!)
            _, m_c, _, _ = run_bot_ws(
                ["handover", "ws1", "--mnt", mnt_c, "--flush-secs", "5", "--mem-gb", "0.125", "--disk-gb", "0.5", "--watchdog", "--json"],
                env_c,
            )

            shared_c = open(os.path.join(mnt_c, "docs/shared.txt")).read()
            conflict_c = open(os.path.join(mnt_c, "docs/conflict.txt")).read()
            asset_c = open(os.path.join(mnt_c, "asset.bin"), "rb").read()
            meta_exists = os.path.exists(os.path.join(mnt_c, ".bot-ws-merge-meta.json"))

            r15_ok = (
                rc_dry == 1
                and set(conflict_types) == {"binary_conflict", "content_conflict", "modify_delete", "rename_modify_conflict"}
                and rc_rej == 2
                and rc_pub == 0
                and pub_res["published"] is True
                and pub_res["clean"] is True
                and "line1-EDITED-BY-A" in shared_c and "line5-EDITED-BY-B" in shared_c
                and "value=agent_merged_A_and_B" in conflict_c
                and not os.path.exists(os.path.join(mnt_c, "docs/moddel.txt"))
                and os.path.exists(os.path.join(mnt_c, "docs/renamed_by_a.txt"))
                and not os.path.exists(os.path.join(mnt_c, "docs/oldname.txt"))
                and asset_c == b"\x00\x01BRANCH_B_BIN\xbb"
                and os.path.exists(os.path.join(mnt_c, "docs/only_a.txt"))
                and os.path.exists(os.path.join(mnt_c, "docs/only_b.txt"))
                and meta_exists
            )
            record("R15", "PASS" if r15_ok else "FAIL", {
                "dry_merge_rc": rc_dry,
                "detected_conflict_types": conflict_types,
                "unresolved_publish_rejected_rc": rc_rej,
                "resolved_publish_rc": rc_pub,
                "post_merge_checkpoint": pub_res.get("publish_info", {}).get("post_merge_checkpoint") if pub_res else None,
                "bot_c_handover_s": m_c["time_to_ready_s"],
                "all_resolutions_survived_sigkill": r15_ok,
            })
        except Exception as e:
            record("R15", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

        # ==================== R16: status + doctor --fix + Clean Teardown ====================
        try:
            _, st_c_out, _, _ = run_bot_ws(["status", "--json"], env_c)
            run_bot_ws(["branch", "rm", "ws1", "br-a", "--json"], env_b)
            run_bot_ws(["branch", "rm", "ws1", "br-b", "--json"], env_b)
            run_bot_ws(["unmount", "ws1", "--json"], env_c)

            doc_results = {}
            for label, e in [("state_a", env_a), ("state_b", env_b), ("state_c", env_c)]:
                _, d_out, _, _ = run_bot_ws(["doctor", "--fix", "--json"], e, check=False)
                doc_results[label] = d_out

            # Stop rclone
            rclone_p.terminate()
            try:
                rclone_p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                rclone_p.kill()
                rclone_p.wait(timeout=5)

            subprocess.run(["sudo", "-n", "rm", "-rf", workdir], check=False)

            with open("/proc/mounts") as f:
                leftover_mounts = [line.strip() for line in f if workdir in line]
            ps_out = subprocess.run(["ps", "-eo", "pid,args"], capture_output=True, text=True).stdout
            leftover_procs = [line.strip() for line in ps_out.splitlines() if workdir in line]
            avail_gib = read_mem_available_gib()

            r16_ok = (
                len(leftover_mounts) == 0
                and len(leftover_procs) == 0
                and (not os.path.exists(workdir))
                and avail_gib >= 3.0
                and all(d and d.get("ok") for d in doc_results.values())
            )
            record("R16", "PASS" if r16_ok else "FAIL", {
                "bot_c_status_rss_mib": st_c_out["workspaces"][0]["rss_mib"] if st_c_out and st_c_out.get("workspaces") else None,
                "doctor_all_ok": all(d and d.get("ok") for d in doc_results.values()),
                "leftover_mounts": leftover_mounts,
                "leftover_procs": leftover_procs,
                "workdir_removed": not os.path.exists(workdir),
                "mem_available_gib": avail_gib,
            })
        except Exception as e:
            record("R16", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-800:]})

    finally:
        rclone_log.close()
        if rclone_p.poll() is None:
            rclone_p.kill()
        # Emergency cleanup if anything was left behind
        with open("/proc/mounts") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 3 and workdir in parts[1]:
                    if parts[2] == "overlay":
                        subprocess.run(["sudo", "-n", "umount", "-l", parts[1]], capture_output=True)
                    else:
                        subprocess.run(["fusermount3", "-uz", parts[1]], capture_output=True)
        subprocess.run(["sudo", "-n", "rm", "-rf", workdir], capture_output=True)

        summary = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "total_elapsed_s": round(time.monotonic() - t0, 2),
            "results": results,
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"\nSaved report to {REPORT_PATH} (elapsed {summary['total_elapsed_s']}s)")

    all_pass = all(v["status"] == "PASS" for v in results.values()) and len(results) == 4
    return 0 if all_pass else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

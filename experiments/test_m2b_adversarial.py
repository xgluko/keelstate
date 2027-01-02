#!/usr/bin/env python3
"""
Adversarial & Milestone 2b regression test suite (ADV-1 .. ADV-12).
Strictly scoped to its own temp dir; never touches live R2 or external processes.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GRAILCTL = os.path.join(ROOT, "bin", "grailctl")
BOT_WS = os.path.join(ROOT, "bin", "bot-ws")
DRILL_PY = os.path.join(ROOT, "experiments", "r2_live_drill.py")
RCLONE = shutil.which("rclone") or "rclone"
REPORT_PATH = os.path.join(ROOT, "experiments", "m2b-adversarial-report.json")

sys.path.insert(0, os.path.join(ROOT, "lib"))
import bot_ws_lib as lib
import r2_usage
import s3_epoch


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


def main() -> int:
    t0 = time.monotonic()
    wd = _proc.mkdtemp(prefix="grail-m2b-adv-")
    s3_dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3_dir, "advbkt"), exist_ok=True)
    port = free_port()
    ak, sk = "advak12345", "advsk12345"
    rclog = open(os.path.join(wd, "rclone.log"), "w")
    rc_proc = _proc.spawn(
        [RCLONE, "serve", "s3", s3_dir, "--addr", f"127.0.0.1:{port}", "--auth-key", f"{ak},{sk}"],
        stdout=rclog, stderr=subprocess.STDOUT,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)

    endpoint = f"http://127.0.0.1:{port}"
    results = {}

    def make_env(host_id: str, extra: dict = None) -> dict:
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host_id,
            "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg_{host_id}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run_{host_id}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt_{host_id}"),
            "GRAIL_R2_ENDPOINT": endpoint,
            "GRAIL_R2_BUCKET": "advbkt",
            "GRAIL_R2_REGION": "us-east-1",
            "GRAIL_R2_PREFIX": "grail/adv",
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": ak,
            "AWS_SECRET_ACCESS_KEY": sk,
            "ZEROFS_PASSWORD": "good-password-12345",
        })
        if extra:
            e.update(extra)
        return e

    def record(name: str, status: str, detail: dict):
        results[name] = {"status": status, **detail}
        print(f"[{status}] {name}: {json.dumps(detail)}")

    try:
        # ADV-1: Wrong password must NOT bump epoch or evict live owner
        try:
            envA = make_env("adv1_a")
            envB_bad = make_env("adv1_b", {"ZEROFS_PASSWORD": "WRONG-password-99999"})
            rc1, out1, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds1", "--guard-mode", "rootless", "--json"], envA)
            assert rc1 == 0 and out1["epoch"] == 1
            with open(os.path.join(out1["mount_path"], "alive.txt"), "w") as f:
                f.write("before-bad-promote"); f.flush(); os.fsync(f.fileno())
            rc_fl0, _, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds1", "--json"], envA)
            assert rc_fl0 == 0

            rc_bad, out_bad, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds1", "--guard-mode", "rootless", "--json"], envB_bad)
            assert rc_bad == 3 and out_bad.get("reason") == "invalid_password", (rc_bad, out_bad)

            # Live owner A must STILL own epoch 1 and flush cleanly!
            rc_st, out_st, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds1", "--json"], envA)
            assert out_st["r2_owner"] == "adv1_a" and out_st["r2_epoch"] == 1 and not out_st["fenced"], out_st
            with open(os.path.join(out1["mount_path"], "after.txt"), "w") as f:
                f.write("still-owner"); f.flush(); os.fsync(f.fileno())
            rc_fl1, out_fl1, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds1", "--json"], envA)
            assert rc_fl1 == 0 and out_fl1["confirmed_epoch"] == 1, (rc_fl1, out_fl1)
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds1", "--json"], envA)
            record("ADV-1_wrong_password_preserves_live_owner", "PASS", {"bad_rc": rc_bad, "owner_after": out_st["r2_owner"], "epoch_after": out_st["r2_epoch"]})
        except Exception as e:
            record("ADV-1_wrong_password_preserves_live_owner", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-2: Crash between epoch CAS and ZeroFS start -> reconcile --autostart recovers
        try:
            env2 = make_env("adv2_a")
            cli = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1")
            store = s3_epoch.EpochStore(cli, base_prefix="grail/adv")
            rec, _ = store.promote_epoch("ds2", "adv2_a", expect_epoch=0)
            spath = os.path.join(env2["GRAIL_REGISTRY_DIR"], "workspaces", "ds2", "state.json")
            lib.write_json_atomic(spath, {
                "workspace": "ds2",
                "host_id": "adv2_a",
                "epoch": rec["epoch"],
                "generation": rec["generation"],
                "guard_mode": "rootless",
                "status": "promoting",
                "desired_mounted": True,
            })
            rc_r, out_r, _, _ = run_cmd([GRAILCTL, "reconcile", "--dataset", "ds2", "--autostart", "--json"], env2)
            assert rc_r == 0 and out_r["actions"][0]["action"] == "restarted", (rc_r, out_r)
            rc_s, out_s, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds2", "--json"], env2)
            assert out_s["mounted"] and out_s["srv_alive"], out_s
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds2", "--json"], env2)
            record("ADV-2_crash_between_cas_and_start_recovers", "PASS", {"reconcile_action": out_r["actions"][0]["action"]})
        except Exception as e:
            record("ADV-2_crash_between_cas_and_start_recovers", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-3: Slow promoter that won epoch 1 then stalls while Host B wins epoch 2 must NOT fence Host B
        try:
            env3a = make_env("adv3_a", {"GRAIL_TEST_DELAY_BEFORE_SPAWN_SECS": "2.5"})
            env3b = make_env("adv3_b")
            res_a = {}
            def run_slow_a():
                res_a["out"] = run_cmd([GRAILCTL, "promote", "--dataset", "ds3", "--expect-epoch", "0", "--guard-mode", "rootless", "--json"], env3a)
            ta = threading.Thread(target=run_slow_a)
            ta.start()
            # Wait until Host A has written epoch 1 to S3
            cli = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1")
            store = s3_epoch.EpochStore(cli, base_prefix="grail/adv")
            for _ in range(40):
                r, _ = store.get_owner("ds3")
                if r and r.get("epoch") == 1:
                    break
                time.sleep(0.05)
            # Now Host B promotes epoch 2 while Host A is stalled before spawn!
            rc_b, out_b, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds3", "--expect-epoch", "1", "--guard-mode", "rootless", "--json"], env3b)
            assert rc_b == 0 and out_b["epoch"] == 2, (rc_b, out_b)
            ta.join(timeout=20)
            rc_a, out_a, _, _ = res_a["out"]
            assert rc_a == 4 and out_a.get("reason") == "fenced_before_spawn", (rc_a, out_a)
            # Verify Host B was NEVER fenced and can write & flush!
            with open(os.path.join(out_b["mount_path"], "b_data.txt"), "w") as f:
                f.write("host-b-intact"); f.flush(); os.fsync(f.fileno())
            rc_fb, out_fb, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds3", "--json"], env3b)
            assert rc_fb == 0 and out_fb["confirmed_epoch"] == 2, (rc_fb, out_fb)
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds3", "--json"], env3b)
            record("ADV-3_slow_promoter_no_fence", "PASS", {"slow_a_rc": rc_a, "slow_a_reason": out_a.get("reason"), "host_b_flush_epoch": out_fb["confirmed_epoch"]})
        except Exception as e:
            record("ADV-3_slow_promoter_no_fence", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-4: Ambiguous S3 timeout on conditional PUT disambiguates cleanly via promote_id
        try:
            real_cli = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1")
            class TimeoutAfterPutClient(s3_epoch.S3Client):
                def __init__(self, inner):
                    self._inner = inner
                    self.dropped_once = False
                def request(self, method, key="", body=b"", query=None, extra_headers=None):
                    st, et, data = self._inner.request(method, key, body, query, extra_headers)
                    if method == "PUT" and not self.dropped_once:
                        self.dropped_once = True
                        raise s3_epoch.S3RemoteTimeoutError("simulated response timeout after server accepted PUT")
                    return st, et, data
            flaky = TimeoutAfterPutClient(real_cli)
            store4 = s3_epoch.EpochStore(flaky, base_prefix="grail/adv")
            rec4, _ = store4.promote_epoch("ds4", "adv4_a", expect_epoch=0)
            assert flaky.dropped_once and rec4["epoch"] == 1 and rec4["owner"] == "adv4_a", rec4
            # Also test flush timeout disambiguation
            flaky.dropped_once = False
            rec4f = store4.record_flush("ds4", "adv4_a", 1)
            assert flaky.dropped_once and rec4f["generation"] == 2, rec4f
            record("ADV-4_ambiguous_put_timeout_disambiguation", "PASS", {"epoch": rec4["epoch"], "flush_gen": rec4f["generation"]})
        except Exception as e:
            record("ADV-4_ambiguous_put_timeout_disambiguation", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-5: Stale idle host (no Fenced in srv.log yet) detected & cleaned by reconcile
        try:
            env5a = make_env("adv5_a")
            env5b = make_env("adv5_b")
            rc5a, out5a, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds5", "--guard-mode", "rootless", "--json"], env5a)
            assert rc5a == 0
            # Host B promotes while Host A sits completely idle
            rc5b, out5b, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds5", "--guard-mode", "rootless", "--json"], env5b)
            assert rc5b == 0 and out5b["epoch"] == 2
            # Reconcile --autostart on stale Host A must refuse steal (rc=4) and unmount stale mount!
            rc5r, out5r, _, _ = run_cmd([GRAILCTL, "reconcile", "--dataset", "ds5", "--autostart", "--json"], env5a)
            assert rc5r == 4 and out5r["actions"][0]["action"] == "refused_autostart", (rc5r, out5r)
            rc5s, out5s, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds5", "--json"], env5a)
            assert not out5s["mounted"] and not out5s["srv_alive"], out5s
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds5", "--json"], env5b)
            record("ADV-5_stale_idle_host_fenced_by_reconcile", "PASS", {"reconcile_rc": rc5r, "stale_unmounted": not out5s["mounted"]})
        except Exception as e:
            record("ADV-5_stale_idle_host_fenced_by_reconcile", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-6: SIGKILL of watchdog alone -> status degraded, reconcile respawns watchdog & resumes metering
        try:
            env6 = make_env("adv6_a")
            rc6, out6, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds6", "--guard-mode", "rootless", "--json"], env6)
            assert rc6 == 0
            old_wd = out6["watchdog_pid"]
            os.kill(old_wd, signal.SIGKILL)
            time.sleep(0.3)
            _, st_deg, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds6", "--json"], env6)
            assert not st_deg["watchdog_alive"] and st_deg["degraded"] is True, st_deg
            rc6r, out6r, _, _ = run_cmd([GRAILCTL, "reconcile", "--dataset", "ds6", "--json"], env6)
            assert rc6r == 0 and out6r["actions"][0]["action"] == "watchdog_restarted", (rc6r, out6r)
            time.sleep(0.4)
            u_before = r2_usage.get_month_usage(env6["GRAIL_REGISTRY_DIR"], dataset="ds6")["dataset"]["class_a"]
            with open(os.path.join(out6["mount_path"], "after_wd_respawn.txt"), "w") as f:
                f.write("metered-again"); f.flush()
            run_cmd([GRAILCTL, "flush", "--dataset", "ds6", "--json"], env6)
            time.sleep(0.6)
            u_after = r2_usage.get_month_usage(env6["GRAIL_REGISTRY_DIR"], dataset="ds6")["dataset"]["class_a"]
            assert u_after > u_before, (u_before, u_after)
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds6", "--json"], env6)
            record("ADV-6_watchdog_sigkill_respawn_and_metering", "PASS", {"old_wd": old_wd, "new_wd": out6r["actions"][0]["watchdog_pid"], "ops_after_respawn": u_after - u_before})
        except Exception as e:
            record("ADV-6_watchdog_sigkill_respawn_and_metering", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-7: Busy mount at budget stop -> data still flushed cleanly and survives!
        try:
            env7 = make_env("adv7_a", {"GRAIL_R2_CLASS_A_HARD_LIMIT": "10000"})
            rc7, out7, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds7", "--guard-mode", "rootless", "--json"], env7)
            assert rc7 == 0
            mp7 = out7["mount_path"]
            # Hold an open file handle inside mp7 via a child process
            holder = _proc.spawn(
                [sys.executable, "-c", f"import time; f=open({os.path.join(mp7, 'held.lock')!r},'w'); f.write('lock'); f.flush(); time.sleep(30)"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            time.sleep(0.4)
            # Lower budget hard limit right below next write and write must_survive
            cur_a = r2_usage.get_month_usage(env7["GRAIL_REGISTRY_DIR"], dataset="ds7")["total"]["class_a"]
            spath7 = os.path.join(env7["GRAIL_REGISTRY_DIR"], "workspaces", "ds7", "state.json")
            st7 = lib.read_json_safe(spath7)
            st7["budget_hard_limit"] = cur_a + 1
            lib.write_json_atomic(spath7, st7)
            with open(os.path.join(mp7, "busy_must_survive.txt"), "w") as f:
                f.write("survived-busy-budget-stop"); f.flush()
            run_cmd([GRAILCTL, "flush", "--dataset", "ds7", "--json"], env7)
            # Wait for watchdog budget_stopped
            stopped = False
            for _ in range(40):
                st_now = lib.read_json_safe(spath7) or {}
                if st_now.get("status") == "budget_stopped":
                    stopped = True
                    break
                time.sleep(0.25)
            holder.kill(); holder.wait(timeout=3)
            assert stopped and st_now.get("budget_flushed_cleanly") is True, st_now
            # Remount with higher limit and verify data survived
            env7_hi = make_env("adv7_a", {"GRAIL_R2_CLASS_A_HARD_LIMIT": "100000"})
            rc7p, out7p, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds7", "--guard-mode", "rootless", "--json"], env7_hi)
            assert rc7p == 0
            got = open(os.path.join(out7p["mount_path"], "busy_must_survive.txt")).read()
            assert got == "survived-busy-budget-stop", got
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds7", "--json"], env7_hi)
            record("ADV-7_busy_mount_budget_stop_survives", "PASS", {"budget_unmount_busy": st_now.get("budget_unmount_busy"), "flushed_cleanly": st_now.get("budget_flushed_cleanly")})
        except Exception as e:
            record("ADV-7_busy_mount_budget_stop_survives", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-8: Direct bot-ws mount/handover blocked on grailctl-managed dataset
        try:
            env8 = make_env("adv8_a")
            rc8, out8, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds8", "--guard-mode", "rootless", "--json"], env8)
            assert rc8 == 0
            bw_env = dict(env8)
            bw_env["BOT_WS_S3_URL"] = "s3://advbkt/grail/adv"
            bw_env["BOT_WS_S3_ENDPOINT"] = endpoint
            bw_env["BOT_WS_STATE_DIR"] = os.path.join(wd, "bw_state8")
            rc_bw, _, _, bw_err = run_cmd([BOT_WS, "handover", "ds8", "--mnt", os.path.join(wd, "bw_mnt8"), "--json"], bw_env)
            assert rc_bw == 4 and "managed_by_grailctl" in bw_err, (rc_bw, bw_err)
            # Host A must still be unfenced
            rc8f, _, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds8", "--json"], env8)
            assert rc8f == 0
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds8", "--json"], env8)
            record("ADV-8_bot_ws_ownership_guard", "PASS", {"direct_bot_ws_rc": rc_bw})
        except Exception as e:
            record("ADV-8_bot_ws_ownership_guard", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-9: Drill shared CapTracker + prefix confinement
        try:
            cap = s3_epoch.CapTracker(max_requests=3, max_bytes=1024 * 1024)
            c1 = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1", cap_tracker=cap)
            c2 = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1", cap_tracker=cap)
            c1.request("PUT", "grail/adv/cap1", b"a")
            c2.request("PUT", "grail/adv/cap2", b"b")
            c1.request("PUT", "grail/adv/cap3", b"c")
            hit_cap = False
            try:
                c2.request("PUT", "grail/adv/cap4", b"d")
            except s3_epoch.S3RemoteTimeoutError:
                hit_cap = True
            assert hit_cap and cap.request_count == 3
            rc_bad_pref, out_bp, _, _ = run_cmd([sys.executable, DRILL_PY, "--local-s3", "--prefix", "grail/v1"], make_env("adv9"))
            assert rc_bad_pref == 2, (rc_bad_pref, out_bp)
            record("ADV-9_drill_caps_and_prefix_confinement", "PASS", {"cap_enforced_at": cap.request_count, "unsafe_prefix_rc": rc_bad_pref})
        except Exception as e:
            record("ADV-9_drill_caps_and_prefix_confinement", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-10: Configurable r2-config.json (secret-store item) + zero hardcoded accounts in engine code
        try:
            r2_cfg_path = os.path.join(wd, "custom-r2-config.json")
            with open(r2_cfg_path, "w") as f:
                json.dump({
                    "endpoint": endpoint,
                    "region": "auto",
                    "prefix": "grail/custom",
                    "planned_buckets": {"prod_personal": "advbkt"},
                    "proton_pass": {
                        "vault": "<VAULT>",
                        "item": "<SECRET_ITEM_NAME>",
                        "fields": {"access_key_id": "access_key_id", "secret_access_key": "secret_access_key"},
                    },
                }, f)
            e10 = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
            e10.update({
                "GRAIL_HOST_ID": "adv10_host",
                "GRAIL_REGISTRY_DIR": os.path.join(wd, "reg10"),
                "GRAIL_RUNTIME_DIR": os.path.join(wd, "run10"),
                "GRAIL_MOUNT_ROOT": os.path.join(wd, "mnt10"),
                "AWS_ACCESS_KEY_ID": ak,
                "AWS_SECRET_ACCESS_KEY": sk,
                "ZEROFS_PASSWORD": "good-password-12345",
            })
            rc10, out10, _, _ = run_cmd([GRAILCTL, "preflight", "--r2-config", r2_cfg_path, "--dataset", "ds10", "--guard-mode", "rootless", "--json"], e10)
            assert rc10 == 0 and out10["r2_ok"] is True, (rc10, out10)
            # Confirm no hardcoded personal account names in bin/grailctl or lib/*.py
            for rel in ("bin/grailctl", "lib/grailctl_cli.py", "bin/bot-ws", "lib/bot_ws_lib.py", "lib/s3_epoch.py", "lib/r2_usage.py"):
                txt = open(os.path.join(ROOT, rel)).read().lower()
                assert not re.search(r"[0-9a-f]{32}\.r2\.cloudflarestorage", txt), f"Hardcoded account found in {rel}"
            record("ADV-10_r2_config_json_no_hardcoded_account", "PASS", {"preflight_ok": out10["ok"], "r2_ok": out10["r2_ok"]})
        except Exception as e:
            record("ADV-10_r2_config_json_no_hardcoded_account", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-11: Safe idle auto-unmount (never unmounts with open fd or cwd; unmounts once idle & unbusy)
        try:
            env11 = make_env("adv11_a", {"GRAIL_IDLE_UNMOUNT_SECS": "3"})
            rc11, out11, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds11", "--guard-mode", "rootless", "--json"], env11)
            assert rc11 == 0
            mp11 = out11["mount_path"]
            # Hold cwd inside mp11
            cwd_holder = _proc.spawn(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                cwd=mp11, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            time.sleep(4.5)
            _, st_busy, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds11", "--json"], env11)
            assert st_busy["mounted"] and st_busy["srv_alive"], f"Unmounted while cwd was inside! {st_busy}"
            cwd_holder.kill(); cwd_holder.wait(timeout=3)
            # Now wait for idle auto-unmount
            auto_unmounted = False
            for _ in range(30):
                _, st_idle, _, _ = run_cmd([GRAILCTL, "status", "--dataset", "ds11", "--json"], env11)
                if not st_idle["mounted"] and st_idle["mount_state"] == "idle_unmounted":
                    auto_unmounted = True
                    break
                time.sleep(0.5)
            assert auto_unmounted, st_idle
            record("ADV-11_safe_idle_auto_unmount", "PASS", {"stayed_mounted_when_cwd_busy": True, "auto_unmounted_when_idle": True})
        except Exception as e:
            record("ADV-11_safe_idle_auto_unmount", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-12: Monthly S3 usage aggregation across two hosts
        try:
            env12a = make_env("adv12_hostA")
            env12b = make_env("adv12_hostB")
            r2_usage.record_ops(env12a["GRAIL_REGISTRY_DIR"], "ds_a", {"class_a": 100, "put": 100, "class_b": 20})
            r2_usage.record_ops(env12b["GRAIL_REGISTRY_DIR"], "ds_b", {"class_a": 250, "put": 250, "class_b": 30})
            rc12a, out12a, _, _ = run_cmd([GRAILCTL, "usage", "--aggregate", "--json"], env12a)
            rc12b, out12b, _, _ = run_cmd([GRAILCTL, "usage", "--aggregate", "--json"], env12b)
            assert rc12a == 0 and rc12b == 0
            ft = out12b["fleet"]["fleet_total"]
            assert out12b["fleet"]["hosts_reporting"] == 2 and ft["class_a"] >= 350 and ft["class_b"] >= 50, out12b["fleet"]
            record("ADV-12_s3_fleet_usage_aggregation", "PASS", {"hosts": out12b["fleet"]["hosts_reporting"], "fleet_class_a": ft["class_a"]})
        except Exception as e:
            record("ADV-12_s3_fleet_usage_aggregation", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})


        # ADV-13: ER-1 deterministic password derivation (pinned vector) + GRAIL_BUNDLE + sanitized child env
        try:
            # Pinned test vector: HMAC-SHA256("test-master-key-01", "grail-zerofs-v1:canary")[:32]
            vec_got = lib.derive_volume_password("test-master-key-01", "canary")
            vec_exp = "4af8d1cfdd23a4b346398e721cea1d71"
            assert vec_got == vec_exp, f"ER-1 vector drift: {vec_got} != {vec_exp}"
            assert lib.derive_volume_password("test-master-key-01", "bot-a") != lib.derive_volume_password("test-master-key-01", "bot-b")

            # End-to-end promote + flush + unmount using ONLY GRAIL_BUNDLE (no AWS_*, no ZEROFS_PASSWORD)
            e13 = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
            e13.update({
                "GRAIL_HOST_ID": "adv13_host",
                "GRAIL_R2_CONFIG": "none",
                "GRAIL_REGISTRY_DIR": os.path.join(wd, "reg13"),
                "GRAIL_RUNTIME_DIR": os.path.join(wd, "run13"),
                "GRAIL_MOUNT_ROOT": os.path.join(wd, "mnt13"),
                "GRAIL_R2_ENDPOINT": endpoint,
                "GRAIL_R2_BUCKET": "advbkt",
                "GRAIL_R2_REGION": "us-east-1",
                "GRAIL_R2_PREFIX": "grail/adv",
                "GRAIL_ALLOW_HTTP": "true",
                "GRAIL_BUNDLE": f"{ak}:{sk}:test-master-key-01",
            })
            rc13, out13, _, err13 = run_cmd([GRAILCTL, "promote", "--dataset", "ds13", "--guard-mode", "rootless", "--json"], e13)
            assert rc13 == 0 and out13["ok"], (rc13, out13, err13)
            # Verify GRAIL_BUNDLE did NOT leak into zerofs or watchdog /proc/<pid>/environ
            for pid_k in ("pid", "watchdog_pid"):
                env_bytes = open(f"/proc/{out13[pid_k]}/environ", "rb").read()
                assert b"GRAIL_BUNDLE" not in env_bytes and b"test-master-key-01" not in env_bytes, f"Master secret leaked to {pid_k}!"
            with open(os.path.join(out13["mount_path"], "er1.txt"), "w") as f:
                f.write("bundle-ok"); f.flush(); os.fsync(f.fileno())
            rc13f, _, _, _ = run_cmd([GRAILCTL, "flush", "--dataset", "ds13", "--json"], e13)
            assert rc13f == 0
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds13", "--json"], e13)
            # Remount with explicit derived ZEROFS_PASSWORD (proving compatibility with interim wrapper!)
            e13_exp = make_env("adv13_host2", {"ZEROFS_PASSWORD": lib.derive_volume_password("test-master-key-01", "ds13")})
            rc13b, out13b, _, _ = run_cmd([GRAILCTL, "promote", "--dataset", "ds13", "--guard-mode", "rootless", "--json"], e13_exp)
            assert rc13b == 0 and open(os.path.join(out13b["mount_path"], "er1.txt")).read() == "bundle-ok"
            run_cmd([GRAILCTL, "unmount", "--dataset", "ds13", "--json"], e13_exp)
            record("ADV-13_er1_bundle_and_pinned_vector", "PASS", {"vector_ok": True, "child_env_clean": True, "wrapper_compat": True})
        except Exception as e:
            record("ADV-13_er1_bundle_and_pinned_vector", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

        # ADV-14: B3 safe retry on TLS EOF before server receives PUT (succeeds on retry without error)
        try:
            real_cli14 = s3_epoch.S3Client(endpoint, "advbkt", ak, sk, region="us-east-1")
            class DropBeforePutClient(s3_epoch.S3Client):
                def __init__(self, inner):
                    self._inner = inner
                    self.put_calls = 0
                def request(self, method, key="", body=b"", query=None, extra_headers=None):
                    if method == "PUT":
                        self.put_calls += 1
                        if self.put_calls == 1:
                            raise s3_epoch.S3RemoteTimeoutError("simulated SSL: UNEXPECTED_EOF_WHILE_READING before server saw PUT")
                    return self._inner.request(method, key, body, query, extra_headers)
            flaky14 = DropBeforePutClient(real_cli14)
            store14 = s3_epoch.EpochStore(flaky14, base_prefix="grail/adv")
            rec14, _ = store14.promote_epoch("ds14", "adv14_a", expect_epoch=0)
            assert flaky14.put_calls == 2 and rec14["epoch"] == 1 and rec14["owner"] == "adv14_a", (flaky14.put_calls, rec14)
            record("ADV-14_b3_tls_eof_safe_put_retry", "PASS", {"put_attempts": flaky14.put_calls, "epoch": rec14["epoch"]})
        except Exception as e:
            record("ADV-14_b3_tls_eof_safe_put_retry", "FAIL", {"error": str(e), "trace": traceback.format_exc()[-400:]})

    finally:
        # Strictly scoped cleanup to wd ONLY
        try:
            with open("/proc/mounts") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 2 and wd in parts[1]:
                        subprocess.run(["fusermount3", "-uz", parts[1]], capture_output=True)
        except Exception:
            pass
        for pid in os.listdir("/proc"):
            if not pid.isdigit(): continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace")
            except OSError:
                continue
            if wd in cmd and "test_m2b_adversarial" not in cmd:
                try: os.kill(int(pid), signal.SIGKILL)
                except OSError: pass
        rc_proc.kill(); rc_proc.wait(timeout=5); rclog.close()
        shutil.rmtree(wd, ignore_errors=True)

        summary = {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "total_elapsed_s": round(time.monotonic() - t0, 2),
            "mem_available_mib": lib.read_mem_available_mib(),
            "results": results,
        }
        with open(REPORT_PATH, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"\nSaved M2b adversarial report to {REPORT_PATH} (elapsed {summary['total_elapsed_s']}s)")

    all_pass = all(v["status"] == "PASS" for v in results.values()) and len(results) == 14
    return 0 if all_pass else 1


if __name__ == "__main__":
    with _proc.session():
        sys.exit(main())

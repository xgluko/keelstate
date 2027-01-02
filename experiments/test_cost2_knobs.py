#!/usr/bin/env python3
"""Cost2 regression, compatibility, crash, fencing & wire-level ground-truth metering suite."""
import os, sys
from pathlib import Path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import _cost2  # noqa: E402
import contextlib
import http.client
import http.server
import json
import os
import shutil
import signal
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from collections import Counter

WT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NEW_CTL = os.path.join(WT, "bin", "grailctl")
STOCK_ZEROFS = os.path.join(WT, "bin", "zerofs")
PATCHED_ZEROFS = os.path.join(WT, "bin", "zerofs-patched")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class CountingS3Proxy:
    """Transparent HTTP reverse proxy in front of rclone serve s3 that counts exact wire-level R2 ops."""

    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.port = free_port()
        self.lock = threading.Lock()
        self.counts = Counter()
        self.list_prefixes = Counter()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _forward(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(length) if length > 0 else b""
                method = self.command.upper()
                path = self.path
                # Classify exact R2 operation class
                if method == "PUT":
                    cls = ("class_a", "put")
                elif method == "POST":
                    cls = ("class_a", "post")
                elif method == "DELETE":
                    cls = ("delete", "delete")
                elif method == "HEAD":
                    cls = ("class_b", "head")
                elif method == "GET":
                    if "list-type=" in path or "prefix=" in path or "delimiter=" in path or path.rstrip("/").count("/") <= 1:
                        cls = ("class_a", "list")
                    else:
                        cls = ("class_b", "get")
                else:
                    cls = ("class_b", method.lower())
                with parent.lock:
                    parent.counts[cls[0]] += 1
                    parent.counts[cls[1]] += 1
                    if cls[1] == "list":
                        # extract prefix param for diagnostics
                        import urllib.parse
                        qs = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
                        pfx = (qs.get("prefix") or [""])[0]
                        parent.list_prefixes[pfx] += 1

                conn = http.client.HTTPConnection("127.0.0.1", parent.upstream_port, timeout=30)
                fwd_headers = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive", "proxy-connection", "transfer-encoding")}
                fwd_headers["Connection"] = "close"
                conn.request(method, path, body=body if body else None, headers=fwd_headers)
                resp = conn.getresponse()
                resp_body = resp.read()
                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    if k.lower() in ("transfer-encoding", "connection", "keep-alive", "content-length"):
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if method != "HEAD" and resp_body:
                    self.wfile.write(resp_body)
                conn.close()

            do_GET = _forward
            do_PUT = _forward
            do_POST = _forward
            do_HEAD = _forward
            do_DELETE = _forward

            def log_message(self, *args):
                pass

        class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.srv = ThreadedHTTPServer(("127.0.0.1", self.port), Handler)
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()

    def snapshot(self) -> dict:
        with self.lock:
            return {k: int(self.counts.get(k, 0)) for k in ("class_a", "put", "list", "post", "class_b", "get", "head", "delete")}

    def reset_prefixes(self) -> dict:
        with self.lock:
            out = dict(self.list_prefixes)
            self.list_prefixes.clear()
            return out

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def diff_c(a: dict, b: dict) -> dict:
    return {k: int(b.get(k, 0)) - int(a.get(k, 0)) for k in ("class_a", "put", "list", "class_b", "get", "head", "delete")}


def run_ctl(ctl: str, args: list, env: dict, timeout: int = 90):
    r = subprocess.run([ctl] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
    try:
        out = json.loads(r.stdout) if r.stdout.strip() else {}
    except Exception:
        out = {"raw": r.stdout}
    return r.returncode, out, r.stderr


def main() -> int:
    with contextlib.ExitStack() as stack:
        return _main(stack)


def _main(stack) -> int:
    options, has_patched = _cost2.setup()
    # Fail before running the long measurements if the pinned baseline is missing.
    _cost2.resolve_baseline()
    BASELINE_CTL = stack.enter_context(_cost2.Baseline())
    target_bin = PATCHED_ZEROFS if has_patched else STOCK_ZEROFS
    target_args = ["--cost-tuning"] if has_patched else []

    wd = _proc.mkdtemp(prefix="grail-cost2-test-")
    s3dir = os.path.join(wd, "s3")
    os.makedirs(os.path.join(s3dir, "bkt"), exist_ok=True)
    rc_port = free_port()
    rc_proc = _proc.spawn(
        ["rclone", "serve", "s3", s3dir, "--addr", f"127.0.0.1:{rc_port}", "--auth-key", "ak123456,sk123456"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", rc_port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.05)

    proxy = CountingS3Proxy(rc_port)
    port = proxy.port

    def make_env(host_id: str, zerofs_bin: str, pw: str = "cost2-test-password-999"):
        e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "AWS_", "ZEROFS_"))}
        e.update({
            "GRAIL_HOST_ID": host_id,
            "GRAIL_R2_CONFIG": "none",
            "GRAIL_REGISTRY_DIR": os.path.join(wd, f"reg-{host_id}"),
            "GRAIL_RUNTIME_DIR": os.path.join(wd, f"run-{host_id}"),
            "GRAIL_MOUNT_ROOT": os.path.join(wd, f"mnt-{host_id}"),
            "GRAIL_ZEROFS_BIN": zerofs_bin,
            "GRAIL_R2_ENDPOINT": f"http://127.0.0.1:{port}",
            "GRAIL_R2_BUCKET": "bkt",
            "GRAIL_R2_REGION": "us-east-1",
            "GRAIL_R2_PREFIX": "grail/cost2",
            "GRAIL_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "ak123456",
            "AWS_SECRET_ACCESS_KEY": "sk123456",
            "ZEROFS_PASSWORD": pw,
        })
        return e

    report = {"tests": {}, "wire_metrics": {}}
    try:
        # ---- C2-01: mirror flush_secs isolation even when top-level config has flush_secs=10 ----
        cfg_file = os.path.join(wd, "prod-like.json")
        with open(cfg_file, "w") as f:
            json.dump({
                "schema_version": 1,
                "host_id": "h-c201",
                "registry_dir": os.path.join(wd, "reg-c201"),
                "runtime_dir": os.path.join(wd, "run-c201"),
                "mount_root": os.path.join(wd, "mnt-c201"),
                "zerofs_bin": STOCK_ZEROFS,
                "r2": {"endpoint": f"http://127.0.0.1:{port}", "bucket": "bkt", "prefix": "grail/cost2", "region": "us-east-1", "allow_http": True},
                "flush_secs": 10,
            }, f)
        env1 = make_env("h-c201", STOCK_ZEROFS)
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--config", cfg_file, "--dataset", "ds-mirror", "--guard-mode", "rootless", "--profile", "mirror"], env1)
        assert rc == 0, (rc, o, err)
        toml_m = tomllib.loads(open(os.path.join(env1["GRAIL_RUNTIME_DIR"], "workspaces/ds-mirror/zerofs.toml")).read())
        assert toml_m["lsm"]["flush_interval_secs"] == 300, toml_m
        assert toml_m["lsm"]["max_concurrent_compactions"] == 2, toml_m
        assert toml_m["reclaim"]["repack_min_dead_percent"] == 35, toml_m
        assert toml_m["reclaim"]["max_concurrent_repacks"] == 1, toml_m
        assert toml_m["filesystem"]["ignore_fsync"] is True, toml_m
        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--config", cfg_file, "--dataset", "ds-mirror"], env1)
        assert rc == 0

        rc, o, err = run_ctl(NEW_CTL, ["promote", "--config", cfg_file, "--dataset", "ds-default", "--guard-mode", "rootless", "--profile", "default"], env1)
        assert rc == 0, (rc, o, err)
        toml_d = tomllib.loads(open(os.path.join(env1["GRAIL_RUNTIME_DIR"], "workspaces/ds-default/zerofs.toml")).read())
        assert toml_d["lsm"]["flush_interval_secs"] == 10, toml_d
        assert "filesystem" not in toml_d, toml_d
        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--config", cfg_file, "--dataset", "ds-default"], env1)
        assert rc == 0
        report["tests"]["C2-01_mirror_flush_isolation"] = "PASS"
        print("[PASS] C2-01_mirror_flush_isolation")

        # ---- C2-02 & C2-03: Wire-level ground truth Stock vs Patched (first init + 65s idle + cold remount) ----
        # Stock ZeroFS: first init + write + flush + 65s idle + unmount
        proxy.reset_prefixes()
        c0 = proxy.snapshot()
        env_stock = make_env("h-stock", STOCK_ZEROFS)
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-stock-idle", "--guard-mode", "rootless", "--profile", "mirror"], env_stock)
        assert rc == 0, (rc, o, err)
        open(os.path.join(o["mount_path"], "seed.txt"), "w").write("stock-seed")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-stock-idle", "--skip-owner-update"], env_stock)
        assert rc == 0, err
        time.sleep(5)
        ci0 = proxy.snapshot()
        time.sleep(65)
        ci1 = proxy.snapshot()
        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-stock-idle"], env_stock)
        assert rc == 0
        c1 = proxy.snapshot()
        stock_first = diff_c(c0, c1)
        stock_idle = diff_c(ci0, ci1)

        # Stock cold remount + 1 write + flush + unmount
        cr0 = proxy.snapshot()
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-stock-idle", "--guard-mode", "rootless", "--profile", "mirror", "--reuse-if-owner"], env_stock)
        assert rc == 0, (rc, o, err)
        open(os.path.join(o["mount_path"], "upd.txt"), "w").write("stock-upd")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-stock-idle", "--skip-owner-update"], env_stock)
        assert rc == 0, err
        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-stock-idle"], env_stock)
        assert rc == 0
        cr1 = proxy.snapshot()
        stock_cold = diff_c(cr0, cr1)

        if has_patched:
            # Patched ZeroFS (--cost-tuning): first init + write + flush + 65s idle + unmount
            proxy.reset_prefixes()
            p0 = proxy.snapshot()
            env_patch = make_env("h-patch", PATCHED_ZEROFS)
            rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-patch-idle", "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning"], env_patch)
            assert rc == 0, (rc, o, err)
            open(os.path.join(o["mount_path"], "seed.txt"), "w").write("patch-seed")
            rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-patch-idle", "--skip-owner-update"], env_patch)
            assert rc == 0, err
            time.sleep(5)
            pi0 = proxy.snapshot()
            time.sleep(65)
            pi1 = proxy.snapshot()
            rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-patch-idle"], env_patch)
            assert rc == 0
            p1 = proxy.snapshot()
            patch_first = diff_c(p0, p1)
            patch_idle = diff_c(pi0, pi1)

            # Patched cold remount (with cached compat marker!) + 1 write + flush + unmount
            pr0 = proxy.snapshot()
            rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-patch-idle", "--guard-mode", "rootless", "--profile", "mirror", "--cost-tuning", "--reuse-if-owner"], env_patch)
            assert rc == 0, (rc, o, err)
            srv_log = open(os.path.join(env_patch["GRAIL_REGISTRY_DIR"], "workspaces/ds-patch-idle/srv.log")).read()
            assert "Skipping storage compatibility probe (ZEROFS_SKIP_COMPAT_CHECK=1)" in srv_log, srv_log[-1000:]
            open(os.path.join(o["mount_path"], "upd.txt"), "w").write("patch-upd")
            rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-patch-idle", "--skip-owner-update"], env_patch)
            assert rc == 0, err
            rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-patch-idle"], env_patch)
            assert rc == 0
            pr1 = proxy.snapshot()
            patch_cold = diff_c(pr0, pr1)

            report["wire_metrics"] = {
                "stock_first_init_plus_idle": stock_first,
                "patched_first_init_plus_idle": patch_first,
                "stock_idle_65s": stock_idle,
                "patched_idle_65s": patch_idle,
                "stock_cold_remount_sync": stock_cold,
                "patched_cold_remount_sync": patch_cold,
            }
            for k, v in report["wire_metrics"].items():
                print(f"  [WIRE] {k:30s}: {v}")

            # Stock listing assertion is checked below for both modes.
            assert patch_first["list"] <= 15, f"Expected patched first init <= 15 LISTs, got {patch_first}"
            report["tests"]["C2-02_orphan_sweep_single_list"] = "PASS"
            print("[PASS] C2-02_orphan_sweep_single_list")

            assert patch_idle["class_b"] < stock_idle["class_b"] / 4, (stock_idle, patch_idle)
            report["tests"]["C2-03_idle_class_b_polling_reduced"] = "PASS"
            print("[PASS] C2-03_idle_class_b_polling_reduced")

            assert patch_cold["class_a"] < stock_cold["class_a"], (stock_cold, patch_cold)

        assert stock_first["list"] >= 256, f"Expected stock first init >= 256 LISTs, got {stock_first}"
        if not has_patched:
            report["wire_metrics"] = {
                "stock_first_init_plus_idle": stock_first,
                "stock_idle_65s": stock_idle,
                "stock_cold_remount_sync": stock_cold,
            }
            for k, v in report["wire_metrics"].items():
                print(f"  [WIRE] {k:30s}: {v}")
            rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-stock-idle", "--guard-mode", "rootless", "--profile", "mirror"], env_stock)
            assert rc == 0, (rc, o, err)
            stock_path = Path(o["mount_path"])
            assert (stock_path / "seed.txt").read_text() == "stock-seed"
            assert (stock_path / "upd.txt").read_text() == "stock-upd"
            rc, _, err = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-stock-idle"], env_stock)
            assert rc == 0, err
            for name in ("C2-02_orphan_sweep_single_list", "C2-03_idle_class_b_polling_reduced"):
                report["tests"][name] = "SKIP"
                print(f"[SKIP] {name}: requires patched ZeroFS")

        # ---- C2-04: Broken CAS mock server MUST fail closed with rc=3 ----
        bad_port = free_port()
        bad_store = {}
        class BadCasHandler(http.server.BaseHTTPRequestHandler):
            def do_PUT(self):
                n = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(n) if n else b""
                bad_store[self.path] = body
                self.send_response(200)
                self.send_header("ETag", '"always-ok"')
                self.end_headers()
            def do_GET(self):
                if self.path in bad_store:
                    b = bad_store[self.path]
                    self.send_response(200)
                    self.send_header("ETag", '"always-ok"')
                    self.send_header("Content-Length", str(len(b)))
                    self.end_headers()
                    self.wfile.write(b)
                else:
                    self.send_response(404); self.end_headers()
            def do_DELETE(self):
                bad_store.pop(self.path, None)
                self.send_response(204); self.end_headers()
            def log_message(self, *a): pass
        srv = http.server.HTTPServer(("127.0.0.1", bad_port), BadCasHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        env_bad = make_env("h-badcas", target_bin)
        env_bad["GRAIL_R2_ENDPOINT"] = f"http://127.0.0.1:{bad_port}"
        # The controller performs this probe before starting either engine.
        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-badcas", "--guard-mode", "rootless", "--cost-tuning"], env_bad)
        srv.shutdown()
        assert rc == 3 and o.get("reason") == "cas_probe_failed", (rc, o, err)
        report["tests"]["C2-04_compat_skip_gated_and_fail_closed"] = "PASS"
        print("[PASS] C2-04_compat_skip_gated_and_fail_closed")

        # ---- C2-05: Two-way compatibility between pinned v0.1.2 and current controller ----
        env_f467 = make_env("h-f467", STOCK_ZEROFS)
        env_c2 = make_env("h-c2", target_bin)
        rc, o, err = run_ctl(BASELINE_CTL, ["promote", "--dataset", "ds-compat", "--guard-mode", "rootless", "--profile", "mirror"], env_f467)
        assert rc == 0, (rc, o, err)
        open(os.path.join(o["mount_path"], "a.txt"), "w").write("from-f46765f-stock")
        con = sqlite3.connect(os.path.join(o["mount_path"], "db.sqlite"))
        con.execute("PRAGMA journal_mode=WAL;")
        con.executescript("CREATE TABLE t(x TEXT); INSERT INTO t VALUES ('f46765f');")
        con.commit(); con.close()
        rc, _, err = run_ctl(BASELINE_CTL, ["flush", "--dataset", "ds-compat", "--skip-owner-update"], env_f467)
        assert rc == 0, err
        rc, _, err = run_ctl(BASELINE_CTL, ["unmount", "--dataset", "ds-compat"], env_f467)
        assert rc == 0, err

        rc, o, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-compat", "--guard-mode", "rootless", "--profile", "mirror"] + target_args, env_c2)
        assert rc == 0, (rc, o, err)
        assert open(os.path.join(o["mount_path"], "a.txt")).read() == "from-f46765f-stock"
        con = sqlite3.connect(os.path.join(o["mount_path"], "db.sqlite"))
        assert con.execute("PRAGMA integrity_check;").fetchone()[0] == "ok"
        assert con.execute("SELECT x FROM t").fetchall() == [("f46765f",)]
        con.execute("INSERT INTO t VALUES ('cost2-patched');")
        con.commit(); con.close()
        open(os.path.join(o["mount_path"], "b.txt"), "w").write("from-cost2-patched")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-compat", "--skip-owner-update"], env_c2)
        assert rc == 0, err
        rc, _, err = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-compat"], env_c2)
        assert rc == 0, err

        rc, o, err = run_ctl(BASELINE_CTL, ["promote", "--dataset", "ds-compat", "--guard-mode", "rootless", "--profile", "default"], env_f467)
        assert rc == 0, (rc, o, err)
        assert open(os.path.join(o["mount_path"], "a.txt")).read() == "from-f46765f-stock"
        assert open(os.path.join(o["mount_path"], "b.txt")).read() == "from-cost2-patched"
        con = sqlite3.connect(os.path.join(o["mount_path"], "db.sqlite"))
        assert con.execute("PRAGMA integrity_check;").fetchone()[0] == "ok"
        assert con.execute("SELECT x FROM t ORDER BY x").fetchall() == [("cost2-patched",), ("f46765f",)]
        con.close()
        rc, _, _ = run_ctl(BASELINE_CTL, ["unmount", "--dataset", "ds-compat"], env_f467)
        assert rc == 0
        report["tests"]["C2-05_two_way_compat_v012_and_current"] = "PASS"
        print("[PASS] C2-05_two_way_compat_v012_and_current")

        # ---- C2-06: Crash (SIGKILL after flush) + active fencing ----
        env_a = make_env("h-fence-a", target_bin)
        env_b = make_env("h-fence-b", target_bin)
        rc, oa, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-fence", "--guard-mode", "rootless", "--profile", "mirror"] + target_args, env_a)
        assert rc == 0, (rc, oa, err)
        open(os.path.join(oa["mount_path"], "committed.txt"), "w").write("durable-before-crash")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-fence", "--skip-owner-update"], env_a)
        assert rc == 0, err

        rc, ob, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-fence", "--guard-mode", "rootless", "--profile", "mirror"] + target_args, env_b)
        assert rc == 0 and ob["epoch"] == 2, (rc, ob, err)
        assert open(os.path.join(ob["mount_path"], "committed.txt")).read() == "durable-before-crash"

        try:
            open(os.path.join(oa["mount_path"], "stale.txt"), "w").write("should-be-fenced")
        except OSError:
            pass
        rc_fa, ofa, _ = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-fence", "--skip-owner-update"], env_a)
        assert rc_fa == 4, f"Expected Host A flush to fail with rc=4 (fenced), got rc={rc_fa} out={ofa}"

        run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-fence"], env_a)
        open(os.path.join(ob["mount_path"], "after_takeover.txt"), "w").write("survived-sigkill")
        rc, _, err = run_ctl(NEW_CTL, ["flush", "--dataset", "ds-fence", "--skip-owner-update"], env_b)
        assert rc == 0, err
        st_b = json.loads(open(os.path.join(env_b["GRAIL_REGISTRY_DIR"], "workspaces/ds-fence/state.json")).read())
        os.kill(int(st_b["srv_pid"]), signal.SIGKILL)
        time.sleep(0.5)

        rc, oa2, err = run_ctl(NEW_CTL, ["promote", "--dataset", "ds-fence", "--guard-mode", "rootless", "--profile", "default"], env_a)
        assert rc == 0 and oa2["epoch"] == 3, (rc, oa2, err)
        assert open(os.path.join(oa2["mount_path"], "committed.txt")).read() == "durable-before-crash"
        assert open(os.path.join(oa2["mount_path"], "after_takeover.txt")).read() == "survived-sigkill"
        assert not os.path.exists(os.path.join(oa2["mount_path"], "stale.txt"))
        rc, _, _ = run_ctl(NEW_CTL, ["unmount", "--dataset", "ds-fence"], env_a)
        assert rc == 0
        run_ctl(NEW_CTL, ["reconcile"], env_b)
        report["tests"]["C2-06_crash_sigkill_and_active_fencing"] = "PASS"
        print("[PASS] C2-06_crash_sigkill_and_active_fencing")

        report["engine"] = "patched" if has_patched else "stock"
        _cost2.save_report(options, report)
        passed = sum(v == "PASS" for v in report["tests"].values())
        skipped = sum(v == "SKIP" for v in report["tests"].values())
        print(f"COST2 LOCAL TESTS: {passed} passed, {skipped} skipped ({report['engine']})")
        return 0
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

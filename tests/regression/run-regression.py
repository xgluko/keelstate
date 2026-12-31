#!/usr/bin/env python3
"""Black-box offline regression suite for Grail rollout tools.

Usage: run-regression.sh --tools DIR [--work DIR] [--json OUT]
Runs only against local directories; watch-sync cases run inside a private user+mount
namespace with a local rclone FUSE mount (shadow guard requires fuse) and a fake grailctl.
Exit code: 0 if all tests pass, 1 otherwise.
"""
import argparse, json, os, shutil, sqlite3, subprocess, sys, time, signal
from pathlib import Path

HERE = Path(__file__).resolve().parent
FAKE = HERE / "fake-grailctl"
INJECT = HERE / "inject"
HOST = "host-a"

def sh(cmd, env=None, timeout=120):
    e = dict(os.environ)
    e.pop("PYTHONPATH", None)
    # Never let the tools under test write their journal/flush markers into live rollout state.
    iso = Path(os.environ.get("GRAIL_SUITE_STATE", "/tmp/keelstate-suite-state"))
    (iso / "export-journal").mkdir(parents=True, exist_ok=True)
    (iso / "flush-pending").mkdir(parents=True, exist_ok=True)
    e["GRAIL_EXPORT_JOURNAL_DIR"] = str(iso / "export-journal")
    e["GRAIL_FLUSH_PENDING_DIR"] = str(iso / "flush-pending")
    if env:
        e.update(env)
    try:
        p = subprocess.run(cmd, env=e, capture_output=True, text=True, timeout=timeout)
        return p.returncode, p.stdout, p.stderr
    except subprocess.TimeoutExpired as ex:
        return 124, ex.stdout or "", "timeout"

class Ctx:
    def __init__(self, tools, work):
        self.tools = Path(tools).resolve()
        self.work = Path(work).resolve()
        self.n = 0

    def case(self, name):
        self.n += 1
        d = self.work / f"{self.n:02d}-{name}"
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True)
        return d

    def migrate(self, *args, env=None):
        return sh([sys.executable, str(self.tools / "keelstate-migrate.py"), *map(str, args)], env=env)

def manifest(path, src, dest_rel="ws", profile="working_data", sqlite_dbs=None, extra=None):
    ds = {"dataset_id": "ds1", "sources": [{"path": str(src), "dest_rel": dest_rel, "filter_profile": profile}],
          "sqlite_dbs": sqlite_dbs or []}
    m = {"filter_rules": {}, "datasets": [ds]}
    if extra:
        m.update(extra)
    Path(path).write_text(json.dumps(m))
    return path

def current(mnt):
    return Path(mnt) / "ds1" / "data" / "current"

def setup_basic(d, files):
    src = d / "src"
    src.mkdir()
    for k, v in files.items():
        p = src / k
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(v)
    mnt = d / "mnt"
    (mnt / "ds1" / "data").mkdir(parents=True)
    mf = manifest(d / "manifest.json", src)
    return src, mnt, mf

def export(ctx, mf, mnt, *extra, env=None):
    return ctx.migrate("export", "--manifest", mf, "--target-root", mnt, "--allow-local-dir", *extra, env=env)

def verify(ctx, mf, mnt):
    return ctx.migrate("verify", "--manifest", mf, "--target-root", mnt)

def rollback(ctx, mf, mnt):
    return ctx.migrate("rollback", "--manifest", mf, "--target-root", mnt, "--allow-local-dir")

def jload(out):
    try:
        return json.loads(out.strip().splitlines()[-1])
    except Exception:
        return {}

RESULTS = []
def record(tid, title, ok, detail, kind="bug"):
    RESULTS.append({"id": tid, "title": title, "pass": bool(ok), "detail": detail, "kind": kind})

# ---------------- migrate tests ----------------

def t_sanity(ctx):
    d = ctx.case("sanity")
    src, mnt, mf = setup_basic(d, {"a.txt": "v1"})
    rc, out, err = export(ctx, mf, mnt)
    ok = rc == 0 and (current(mnt) / "ws" / "a.txt").exists()
    record("S0", "sanity: export copies a file into local target", ok, f"rc={rc} {out.strip()[:200]} {err.strip()[-200:]}", "sanity")

def t_missing_root(ctx):
    d = ctx.case("missing-root")
    src, mnt, mf = setup_basic(d, {"a.txt": "a", "b.txt": "b"})
    export(ctx, mf, mnt)
    src.rename(d / "src.away")
    rc, out, err = export(ctx, mf, mnt)
    left = sorted(p.name for p in (current(mnt) / "ws").glob("*")) if (current(mnt) / "ws").exists() else []
    vrc, vout, _ = verify(ctx, mf, mnt)
    ok = left == ["a.txt", "b.txt"]
    record("M1", "missing source root must not delete replica files", ok,
           f"export rc={rc}; replica files after={left}; verify rc={vrc}")

def _wal_db(path, rows, hold):
    code = f"""
import sqlite3, time
c = sqlite3.connect({str(path)!r})
c.execute('pragma journal_mode=wal')
c.execute('create table t(x)')
for i in range({rows}):
    c.execute('insert into t values (?)', (i,)); c.commit()
print('ready', flush=True)
time.sleep({hold})
"""
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
    p.stdout.readline()
    return p

def _count(db):
    try:
        c = sqlite3.connect(f"file:{db}?mode=ro&immutable=1", uri=True)
        n = c.execute("select count(*) from t").fetchone()[0]
        c.close()
        return n
    except Exception as e:
        return f"err:{e}"

def t_sqlite_wal_unlisted(ctx):
    d = ctx.case("sqlite-wal")
    src = d / "src"; src.mkdir()
    holder = _wal_db(src / "work.db", 2, 120)
    try:
        mnt = d / "mnt"; (mnt / "ds1" / "data").mkdir(parents=True)
        mf = manifest(d / "manifest.json", src)
        rc, out, err = export(ctx, mf, mnt)
        n = _count(current(mnt) / "ws" / "work.db")
        vrc, vout, _ = verify(ctx, mf, mnt)
        ok = n == 2
        record("M2", "unlisted SQLite WAL database must be copied with WAL contents", ok,
               f"export rc={rc}; replica rows={n} (source 2); verify rc={vrc}")
    finally:
        holder.kill()

def t_noop_rollback(ctx):
    d = ctx.case("noop-rollback")
    src, mnt, mf = setup_basic(d, {"a.txt": "v1"})
    export(ctx, mf, mnt)
    (src / "a.txt").write_text("v2")
    export(ctx, mf, mnt)
    export(ctx, mf, mnt)  # no-op
    rollback(ctx, mf, mnt)
    val = (current(mnt) / "ws" / "a.txt").read_text()
    ok = val == "v1"
    record("M3", "no-op export must not destroy previous delta rollback", ok, f"a.txt after rollback={val!r} (expected 'v1')")

def t_crash_mid_export(ctx):
    d = ctx.case("crash-mid-export")
    src, mnt, mf = setup_basic(d, {f"f{i}.txt": f"v1-{i}" for i in range(6)})
    export(ctx, mf, mnt)
    for i in range(6):
        (src / f"f{i}.txt").write_text(f"v2-{i}")
    rc, out, err = export(ctx, mf, mnt, env={"PYTHONPATH": str(INJECT), "GRAIL_TEST_KILL_AFTER_COPIES": "3"})
    # recovery: rollback should restore a consistent previous generation, or refuse loudly
    rrc, rout, rerr = rollback(ctx, mf, mnt)
    vals = sorted((current(mnt) / "ws" / p.name).read_text() for p in (current(mnt) / "ws").glob("f*.txt"))
    consistent_old = all(v.startswith("v1-") for v in vals)
    consistent_new = all(v.startswith("v2-") for v in vals)
    refused = rrc != 0
    ok = consistent_old or consistent_new or refused
    record("M4", "crash mid-export: rollback must restore a consistent state or fail loudly", ok,
           f"killed export rc={rc}; rollback rc={rrc}; files={vals}")

def t_pointer_flushed(ctx):
    d = ctx.case("pointer-flushed")
    src, mnt, mf = setup_basic(d, {"a.txt": "v1"})
    rc, out, err = export(ctx, mf, mnt, "--flush-cmd", "false")
    ptr = json.loads((mnt / "ds1" / "data" / ".grail-current.json").read_text())
    ok = rc != 0 and ptr.get("flushed") is not True
    record("M5", "pointer must not claim flushed:true when flush barrier failed", ok,
           f"export rc={rc}; pointer flushed={ptr.get('flushed')}")

def t_retry_after_failed_flush(ctx):
    d = ctx.case("retry-flush")
    src, mnt, mf = setup_basic(d, {"a.txt": "v1"})
    export(ctx, mf, mnt, "--flush-cmd", "true")
    (src / "a.txt").write_text("v2")
    rc1, _, _ = export(ctx, mf, mnt, "--flush-cmd", "false")
    log = d / "flush.log"
    rc2, out, _ = export(ctx, mf, mnt, "--flush-cmd", f"echo RAN >> {log}")
    ran = log.exists() and "RAN" in log.read_text()
    ok = rc1 == 5 and (ran or rc2 != 0)
    record("M6", "retry after failed flush must flush again (or fail), not report success", ok,
           f"failed flush rc={rc1}; retry rc={rc2}; flush ran on retry={ran}")

def t_verify_missing_source(ctx):
    d = ctx.case("verify-missing-source")
    src, mnt, mf = setup_basic(d, {"a.txt": "v1"})
    export(ctx, mf, mnt)
    src.rename(d / "src.away")
    rc, out, _ = verify(ctx, mf, mnt)
    ok = rc == 0
    record("M7", "verify of intact replica must not fail only because source path is absent (standby)", ok,
           f"verify rc={rc}; {out.strip()[:240]}")

def _secret_case(ctx, profile):
    d = ctx.case(f"secrets-{profile}")
    src = d / "src"; src.mkdir()
    tok = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"
    (src / "deploy-script").write_text(f"#!/bin/sh\nexport T={tok}\n")
    (src / "big.json").write_text('{"pad": "' + "x" * 5000 + '", "token": "' + tok + '"}\n')
    (src / "id_ed25519_handoff").write_text("-----BEGIN OPENSSH PRIVATE KEY-----\nZHVtbXk=\n-----END OPENSSH PRIVATE KEY-----\n")
    (src / "normal.txt").write_text("hello\n")
    g = src / ".git"; (g / "objects").mkdir(parents=True)
    (g / "config").write_text("[remote]\n url = https://u:" + tok + "@example.invalid/r\n")
    mnt = d / "mnt"; (mnt / "ds1" / "data").mkdir(parents=True)
    mf = manifest(d / "manifest.json", src, profile=profile)
    rc, out, err = export(ctx, mf, mnt)
    copied = sorted(str(p.relative_to(current(mnt))) for p in current(mnt).rglob("*") if p.is_file()) if current(mnt).exists() else []
    leaked = [c for c in copied if not c.endswith("normal.txt")]
    return rc, copied, leaked

def t_secrets(ctx):
    rc, copied, leaked = _secret_case(ctx, "working_data")
    record("M8", "credential-like files (extensionless token, token after col 4096, id_ed25519_*, .git) must not be copied",
           not leaked, f"export rc={rc}; leaked={leaked}; copied={copied}")

def t_secrets_agent(ctx):
    rc, copied, leaked = _secret_case(ctx, "agent_data")
    record("M9", "same secret exclusions under agent_data profile", not leaked, f"export rc={rc}; leaked={leaked}", "extra")

def t_listed_db_inside_sources(ctx):
    d = ctx.case("listed-db")
    src = d / "src"; src.mkdir()
    c = sqlite3.connect(src / "store.db"); c.execute("create table t(x)"); c.execute("insert into t values (1)"); c.commit(); c.close()
    (src / "a.txt").write_text("a")
    mnt = d / "mnt"; (mnt / "ds1" / "data").mkdir(parents=True)
    mf = manifest(d / "manifest.json", src, sqlite_dbs=[{"source": str(src / "store.db"), "dest_rel": "ws/store.db"}])
    export(ctx, mf, mnt)
    rc, out, _ = verify(ctx, mf, mnt)
    record("M10", "manifest sqlite_dbs located inside a sources dir must verify", rc == 0, f"verify rc={rc}; {out.strip()[:240]}", "extra")

def t_sqlite_sidecar_repeat(ctx):
    d = ctx.case("sqlite-sidecar")
    src = d / "src"; src.mkdir()
    holder = _wal_db(src / "foo.sqlite", 2, 120)
    try:
        mnt = d / "mnt"; (mnt / "ds1" / "data").mkdir(parents=True)
        mf = manifest(d / "manifest.json", src)
        export(ctx, mf, mnt)
        export(ctx, mf, mnt)
        rc, out, _ = verify(ctx, mf, mnt)
        n = _count(current(mnt) / "ws" / "foo.sqlite")
        record("M11", "repeated export of .sqlite WAL db keeps verify green and rows intact", rc == 0 and n == 2,
               f"verify rc={rc}; rows={n}; {out.strip()[:200]}", "extra")
    finally:
        holder.kill()

def t_crash_then_reexport(ctx):
    d = ctx.case("crash-reexport")
    src, mnt, mf = setup_basic(d, {f"f{i}.txt": f"v1-{i}" for i in range(6)})
    export(ctx, mf, mnt)
    for i in range(6):
        (src / f"f{i}.txt").write_text(f"v2-{i}")
    export(ctx, mf, mnt, env={"PYTHONPATH": str(INJECT), "GRAIL_TEST_KILL_AFTER_COPIES": "3"})
    rc, out, err = export(ctx, mf, mnt)
    vrc, vout, _ = verify(ctx, mf, mnt)
    vals = sorted(p.read_text() for p in (current(mnt) / "ws").glob("f*.txt"))
    ok = rc == 0 and vrc == 0 and all(v.startswith("v2-") for v in vals)
    record("M12", "after crash mid-export, a normal re-export repairs replica and verify passes", ok,
           f"re-export rc={rc}; verify rc={vrc}; files={vals}", "recovery")

# ---------------- watch-sync tests (fake grailctl, FUSE target) ----------------

class Watch:
    def __init__(self, ctx, d):
        self.ctx = ctx
        self.d = d
        self.under = d / "under"; self.under.mkdir()
        self.mnt = d / "mnt"; self.mnt.mkdir()
        (self.under / "ds1" / "data").mkdir(parents=True)
        self.src = d / "src"; self.src.mkdir()
        (self.src / "a.txt").write_text("v1")
        self.mf = manifest(d / "manifest.json", self.src)
        self.cfg = d / "config.json"; self.cfg.write_text(json.dumps({"host_id": HOST}))
        self.state = d / "state.json"
        self.log = d / "grailctl.log"
        self.ctl = d / "ctl.json"; self.ctl.write_text("{}")
        self.mounted = False

    def mount(self):
        rc, out, err = sh(["rclone", "mount", str(self.under), str(self.mnt), "--daemon",
                           "--cache-dir", str(self.d / "rcache"), "--vfs-cache-mode", "off"])
        for _ in range(50):
            if f" {self.mnt} " in Path("/proc/self/mountinfo").read_text():
                self.mounted = True
                return True
            time.sleep(0.1)
        return False

    def umount(self):
        if self.mounted:
            sh(["fusermount3", "-u", str(self.mnt)])
            self.mounted = False

    def set_ctl(self, kw):
        self.ctl.write_text(json.dumps(kw))

    def run(self, *extra, timeout=120):
        env = {"GRAIL_BUNDLE": "dummy:dummy:" + "x" * 48, "GRAIL_HOST_ID": HOST,
               "FAKE_LOG": str(self.log), "FAKE_CTL": str(self.ctl)}
        return sh([sys.executable, str(self.ctx.tools / "keelstate-watch-sync.py"), "--manifest", str(self.mf),
                   "--config", str(self.cfg), "--target-root", str(self.mnt), "--state-file", str(self.state),
                   "--grailctl", str(FAKE), "--migrate-script", str(self.ctx.tools / "keelstate-migrate.py"),
                   "--pp-bin", "/bin/false", *map(str, extra)], env=env, timeout=timeout)

    def calls(self):
        if not self.log.exists():
            return []
        return [json.loads(l) for l in self.log.read_text().splitlines() if l.strip()]

    def st(self):
        return json.loads(self.state.read_text()).get("datasets", {}).get("ds1", {}) if self.state.exists() else {}

    def replica(self):
        p = self.under / "ds1" / "data" / "current" / "ws" / "a.txt"
        return p.read_text() if p.exists() else None

def with_watch(ctx, name, fn):
    d = ctx.case(name)
    w = Watch(ctx, d)
    if not w.mount():
        return None, "fuse mount failed"
    try:
        return fn(w), None
    finally:
        w.umount()

def t_watch_sanity(ctx):
    def f(w):
        rc, out, err = w.run("--mode", "once")
        return rc, out, err, w.replica(), w.calls()
    res, e = with_watch(ctx, "watch-sanity", f)
    if e:
        record("S1", "sanity: watch-sync once syncs via fake grailctl on FUSE target", False, e, "sanity"); return
    rc, out, err, rep, calls = res
    record("S1", "sanity: watch-sync once syncs via fake grailctl on FUSE target", rc == 0 and rep == "v1",
           f"rc={rc}; replica={rep!r}; calls={[c[0] for c in calls]}; {out.strip()[-200:]} {err.strip()[-300:]}", "sanity")

def t_fp_during_export(ctx):
    def f(w):
        w.run("--mode", "once")
        (w.src / "a.txt").write_text("v2")
        # flush hook runs at the end of export; change the source there to simulate a write during export
        w.set_ctl({})
        hook = w.d / "hook.sh"
        # use fake flush: emulate by modifying source before export ends is hard; instead modify during export via flush wrapper
        return None
    # custom approach below

def t_fingerprint_during_export(ctx):
    d = ctx.case("fp-during-export")
    w = Watch(ctx, d)
    if not w.mount():
        record("W1", "change made during export must be synced later", False, "fuse mount failed"); return
    try:
        w.run("--mode", "once")
        (w.src / "a.txt").write_text("v2")
        # wrapper grailctl: on flush, change source to v3 (a write that lands during export)
        wrapper = d / "grailctl-wrap"
        wrapper.write_text(f"""#!/bin/bash
if [ "$1" = flush ] && [ ! -f {d}/changed ]; then echo v3 > {w.src}/a.txt; touch {d}/changed; fi
exec {FAKE} "$@"
""")
        wrapper.chmod(0o755)
        env_save = FAKE
        orig = globals()["FAKE"]
        globals()["FAKE"] = wrapper
        try:
            w.run("--mode", "once")
        finally:
            globals()["FAKE"] = orig
        rep_after = w.replica()
        w.run("--mode", "once")
        w.run("--mode", "once")
        rep_final = w.replica()
        ok = (rep_final or "").strip() == "v3"
        record("W1", "change made during export must be synced by a later run", ok,
               f"replica after export={rep_after!r}; after two more runs={rep_final!r} (source v3)")
    finally:
        w.umount()

def t_resume(ctx):
    def f(w):
        w.run("--mode", "once")
        s = json.loads(w.state.read_text())
        s["datasets"]["ds1"]["paused_reason"] = "epoch_moved_externally:known=3,r2=5"
        s["datasets"]["ds1"]["known_epoch"] = 3
        w.state.write_text(json.dumps(s))
        w.set_ctl({"epoch": 5})
        (w.src / "a.txt").write_text("v2")
        rc, out, err = w.run("--mode", "once", "--resume-dataset", "ds1")
        return rc, w.st(), w.replica(), out
    res, e = with_watch(ctx, "resume", f)
    if e:
        record("W2", "--resume-dataset must let sync proceed after operator resume", False, e); return
    rc, st, rep, out = res
    ok = not st.get("paused_reason") and rep == "v2"
    record("W2", "--resume-dataset must let sync proceed after operator resume", ok,
           f"rc={rc}; paused_reason={st.get('paused_reason')!r}; known_epoch={st.get('known_epoch')}; replica={rep!r}")

def t_transient(ctx):
    def f(w):
        w.run("--mode", "once")
        (w.src / "a.txt").write_text("v2")
        w.set_ctl({"status_fail": True})
        w.run("--mode", "once")
        paused_after_fail = w.st().get("paused_reason")
        w.set_ctl({})
        # A transient error may schedule a bounded backoff; wait it out (max 120 s) before judging.
        nr = float(w.st().get("next_retry_ts") or 0)
        wait = max(0.0, min(120.0, nr - time.time() + 1))
        if wait:
            time.sleep(wait)
        w.run("--mode", "once")
        return paused_after_fail, w.st(), w.replica()
    res, e = with_watch(ctx, "transient", f)
    if e:
        record("W3", "transient status failure must not permanently pause dataset", False, e); return
    paused, st, rep = res
    ok = not st.get("paused_reason") and rep == "v2"
    record("W3", "transient status failure must not permanently pause dataset", ok,
           f"paused after failure={paused!r}; paused after recovery={st.get('paused_reason')!r}; replica={rep!r}")

def t_expect_epoch(ctx):
    def f(w):
        w.run("--mode", "once")
        promotes = [c for c in w.calls() if c and c[0] == "promote"]
        return promotes
    res, e = with_watch(ctx, "expect-epoch", f)
    if e:
        record("W4", "watch-sync promote must pass --expect-epoch", False, e); return
    ok = bool(res) and all("--expect-epoch" in c for c in res)
    record("W4", "watch-sync promote must pass --expect-epoch", ok, f"promote calls={res}")

def t_budget_fail_open(ctx):
    def f(w):
        w.set_ctl({"usage_fail": True})
        rc, out, err = w.run("--mode", "once", "--abort-class-a", "1")
        return rc, w.replica(), out
    res, e = with_watch(ctx, "budget-fail-open", f)
    if e:
        record("W5", "budget check must not allow sync when usage cannot be read", False, e); return
    rc, rep, out = res
    ok = rep is None
    record("W5", "budget check must not allow sync when usage cannot be read", ok, f"rc={rc}; replica={rep!r}")

def t_debounce(ctx):
    def f(w):
        w.run("--mode", "once")
        before = len([c for c in w.calls() if c and c[0] == "flush"])
        (w.src / "a.txt").write_text("v2")
        env = {"GRAIL_BUNDLE": "dummy:dummy:" + "x" * 48, "GRAIL_HOST_ID": HOST, "FAKE_LOG": str(w.log), "FAKE_CTL": str(w.ctl)}
        e = dict(os.environ); e.update(env)
        p = subprocess.Popen([sys.executable, str(ctx.tools / "keelstate-watch-sync.py"), "--manifest", str(w.mf), "--config", str(w.cfg),
                              "--target-root", str(w.mnt), "--state-file", str(w.state), "--grailctl", str(FAKE),
                              "--migrate-script", str(ctx.tools / "keelstate-migrate.py"), "--pp-bin", "/bin/false",
                              "--mode", "watch", "--poll-secs", "1", "--debounce-secs", "2", "--max-dirty-age-secs", "40",
                              "--min-sync-interval-secs", "0"], env=e, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        t0 = time.time(); synced_at = None
        try:
            while time.time() - t0 < 20:
                if w.replica() == "v2":
                    synced_at = time.time() - t0
                    break
                time.sleep(0.5)
        finally:
            p.send_signal(signal.SIGTERM)
            try: p.wait(5)
            except Exception: p.kill()
        return synced_at
    res, e = with_watch(ctx, "debounce", f)
    if e:
        record("W6", "single change must sync after debounce, not only after max_dirty_age", False, e); return
    ok = res is not None and res < 15
    record("W6", "single change must sync after debounce, not only after max_dirty_age", ok,
           f"synced after {res} s (debounce 2 s, max_dirty_age 40 s, poll 1 s)")

def t_failed_export_backoff(ctx):
    def f(w):
        w.run("--mode", "once")
        (w.src / "a.txt").write_text("v2")
        w.set_ctl({"flush_fail": True})
        r1 = w.run("--mode", "once")
        n1 = len([c for c in w.calls() if c and c[0] == "flush"])
        w.run("--mode", "once")
        n2 = len([c for c in w.calls() if c and c[0] == "flush"])
        return r1[0], n1, n2
    res, e = with_watch(ctx, "failed-export", f)
    if e:
        record("W7", "info: repeated failed export attempts", False, e, "info"); return
    rc, n1, n2 = res
    record("W7", "info: flush attempts on two consecutive runs while flush keeps failing", True,
           f"first rc={rc}; flush calls after run1={n1}, after run2={n2}", "info")

def _prio_manifest(w):
    m = json.loads(w.mf.read_text())
    m["datasets"][0]["priority"] = True
    m["datasets"][0]["total_files"] = 1
    w.mf.write_text(json.dumps(m))

def _prio_state(w):
    return json.loads(w.state.read_text()).get("priority_cadence", {}) if w.state.exists() else {}

def t_priority_cadence(ctx):
    def f(w):
        _prio_manifest(w)
        out = {}
        for mode in ("ok", "missing", "pause"):
            w.set_ctl({"cadence": mode, "cadence_interval": 30})
            rc, o, e = w.run("--mode", "once")
            out[mode] = (rc, _prio_state(w), [c[0] for c in w.calls() if c])
            if w.log.exists():
                w.log.unlink()
            if mode == "pause":
                out["pause_stdout"] = o
        return out
    res, e = with_watch(ctx, "priority-cadence", f)
    if e:
        record("W8", "priority interval comes from keelstate cadence, falls back to 90 s, rc=7 pauses", False, e); return
    ok_rc, ok_st, ok_calls = res["ok"]
    fb_rc, fb_st, fb_calls = res["missing"]
    pz_rc, pz_st, pz_calls = res["pause"]
    ok = (ok_st.get("status") == "ok" and ok_st.get("interval_secs") == 30 and "cadence" in ok_calls
          and fb_st.get("status") == "fallback" and fb_st.get("interval_secs") == 90
          and pz_st.get("status") == "paused" and "flush" not in pz_calls and "promote" not in pz_calls
          and "skipped_priority_cadence_paused" in res["pause_stdout"])
    record("W8", "priority interval comes from keelstate cadence, falls back to 90 s, rc=7 pauses",
           ok, f"ok={ok_st}; missing={fb_st}; pause={pz_st}; pause calls={pz_calls}")

def t_priority_watch_interval(ctx):
    """In watch mode a warm priority dataset syncs on the cadence interval (5 s here), not after 90 s."""
    def f(w):
        _prio_manifest(w)
        w.set_ctl({"cadence": "ok", "cadence_interval": 5, "cadence_debounce": 1, "cadence_max_dirty": 5})
        w.run("--mode", "once")
        # The fake grailctl does not mount anything; mark ds1 as a live FUSE mount so the
        # priority lane (warm mounted datasets only) applies.
        ds_mnt = w.mnt / "ds1"; ds_mnt.mkdir(exist_ok=True)
        sh(["rclone", "mount", str(w.under / "ds1"), str(ds_mnt), "--allow-non-empty", "--daemon",
            "--cache-dir", str(w.d / "rcache2"), "--vfs-cache-mode", "off"])
        for _ in range(50):
            if f" {ds_mnt} " in Path("/proc/self/mountinfo").read_text():
                break
            time.sleep(0.1)
        (w.src / "a.txt").write_text("v2")
        env = dict(os.environ, GRAIL_BUNDLE="dummy:dummy:" + "x" * 48, GRAIL_HOST_ID=HOST,
                   FAKE_LOG=str(w.log), FAKE_CTL=str(w.ctl))
        p = subprocess.Popen([sys.executable, str(ctx.tools / "keelstate-watch-sync.py"), "--manifest", str(w.mf),
                              "--config", str(w.cfg), "--target-root", str(w.mnt), "--state-file", str(w.state),
                              "--grailctl", str(FAKE), "--migrate-script", str(ctx.tools / "keelstate-migrate.py"),
                              "--pp-bin", "/bin/false", "--mode", "watch", "--poll-secs", "1",
                              "--debounce-secs", "1", "--min-sync-interval-secs", "300"],
                             env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        t0 = time.time(); synced_at = None
        try:
            while time.time() - t0 < 40:
                if w.replica() == "v2":
                    synced_at = time.time() - t0
                    break
                time.sleep(0.5)
        finally:
            p.send_signal(signal.SIGTERM)
            try: p.wait(5)
            except Exception: p.kill()
            sh(["fusermount3", "-u", str(ds_mnt)])
        return synced_at, _prio_state(w)
    res, e = with_watch(ctx, "priority-watch", f)
    if e:
        record("W9", "warm priority dataset syncs on the cadence interval in watch mode", False, e); return
    synced_at, st = res
    ok = synced_at is not None and synced_at < 30 and st.get("interval_secs") == 5
    record("W9", "warm priority dataset syncs on the cadence interval in watch mode", ok,
           f"synced after {synced_at} s (cadence interval 5 s, min interval 300 s, debounce 1 s); cadence={st}")

TESTS = [t_sanity, t_missing_root, t_sqlite_wal_unlisted, t_noop_rollback, t_crash_mid_export, t_pointer_flushed,
         t_retry_after_failed_flush, t_verify_missing_source, t_secrets, t_secrets_agent, t_listed_db_inside_sources,
         t_sqlite_sidecar_repeat, t_crash_then_reexport, t_watch_sanity, t_fingerprint_during_export, t_resume,
         t_transient, t_expect_epoch, t_budget_fail_open, t_debounce, t_failed_export_backoff,
         t_priority_cadence, t_priority_watch_interval]

def in_private_ns():
    return os.environ.get("GRAIL_SUITE_NS") == "1"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tools", required=True)
    ap.add_argument("--work", default=None)
    ap.add_argument("--json", default=None)
    a = ap.parse_args()
    if not in_private_ns():
        env = dict(os.environ); env["GRAIL_SUITE_NS"] = "1"
        os.execvpe("unshare", ["unshare", "-Urm", "--propagation", "private", sys.executable, __file__, *sys.argv[1:]], env)
    work = Path(a.work or f"/tmp/keelstate-suite-{os.getpid()}").resolve()
    work.mkdir(parents=True, exist_ok=True)
    ctx = Ctx(a.tools, work)
    for t in TESTS:
        try:
            t(ctx)
        except Exception as ex:
            record(t.__name__, "test crashed", False, repr(ex), "error")
    bugs = [r for r in RESULTS if r["kind"] in ("bug", "extra", "recovery")]
    summary = {"tools": str(ctx.tools), "passed": sum(r["pass"] for r in RESULTS), "total": len(RESULTS),
               "failed_ids": [r["id"] for r in RESULTS if not r["pass"]], "results": RESULTS}
    for r in RESULTS:
        print(f"{'PASS' if r['pass'] else 'FAIL'} {r['id']:4s} [{r['kind']}] {r['title']} :: {r['detail']}")
    print(f"SUMMARY {summary['passed']}/{summary['total']} passed; failed: {', '.join(summary['failed_ids']) or '-'}")
    if a.json:
        Path(a.json).write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if all(r["pass"] for r in RESULTS) else 1

if __name__ == "__main__":
    sys.exit(main())

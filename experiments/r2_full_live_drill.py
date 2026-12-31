#!/usr/bin/env python3
"""Live R2 drill for Keelstate engine (commit 6173162 export). Runs inside pp run; never prints secrets."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import os, sys, json, time, signal, subprocess, hashlib, sqlite3, threading, secrets, shutil, re, socket, errno
from concurrent.futures import ThreadPoolExecutor

SRC = "/tmp/zfs-s3-live/src"
sys.path.insert(0, os.path.join(SRC, "lib"))
import s3_epoch

ENDPOINT = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
BUCKET = "<CANARY_BUCKET>"
REGION = "auto"
PREFIX = os.environ["DRILL_PREFIX"]
RUN = os.environ.get("DRILL_RUN", "/tmp/zfs-s3-live/run")
OUT = os.environ.get("DRILL_OUT", "/tmp/zfs-s3-live/results")
os.makedirs(RUN, exist_ok=True); os.makedirs(OUT, exist_ok=True)
AK = os.environ["AWS_ACCESS_KEY_ID"]; SK = os.environ["AWS_SECRET_ACCESS_KEY"]
PWF = "/tmp/zfs-s3-live/drill.pw"
if not os.path.exists(PWF):
    fd = os.open(PWF, os.O_WRONLY | os.O_CREAT, 0o600)
    os.write(fd, secrets.token_urlsafe(18).encode()); os.close(fd)
PW = open(PWF).read().strip()
assert BUCKET == "<CANARY_BUCKET>" and PREFIX.startswith("grail/drill-")

BUDGET_A = 20000
BUDGET_BYTES = 300 * 1024 * 1024
direct = {"class_a": int(os.environ.get("DIRECT_A0", "1")), "class_b": int(os.environ.get("DIRECT_B0", "0")), "delete": 0, "other": 0, "by_op": {}}  # 1 LIST already done by probe

def classify(method, query):
    q = query or {}
    if method in ("PUT", "POST"):
        return "class_a"
    if method == "GET":
        return "class_a" if ("list-type" in q or "uploads" in q) else "class_b"
    if method == "HEAD":
        return "class_b"
    if method == "DELETE":
        return "delete"
    return "other"

class CountingClient(s3_epoch.S3Client):
    def request(self, method, key, body=b"", extra_headers=None, query=None, **kw):
        c = classify(method, query)
        direct[c] = direct.get(c, 0) + 1
        op = f"{method}{'?list' if query and 'list-type' in query else ''}"
        direct["by_op"][op] = direct["by_op"].get(op, 0) + 1
        last = None
        for attempt in range(4):
            try:
                return super().request(method, key, body, extra_headers=extra_headers, query=query, **kw)
            except s3_epoch.S3RemoteTimeoutError as e:
                last = e; direct["transient_retries"] = direct.get("transient_retries", 0) + 1
                direct["transient_errors"] = direct.get("transient_errors", []) + [str(e)[:160]]
                time.sleep(0.5 * (attempt + 1))
        raise last

def cli():
    return CountingClient(endpoint=ENDPOINT, bucket=BUCKET, access_key=AK, secret_key=SK, region=REGION, timeout=30)

def pct(xs, p):
    if not xs: return None
    s = sorted(xs); k = (len(s) - 1) * p / 100.0
    f = int(k); c = min(f + 1, len(s) - 1)
    return round(s[f] + (s[c] - s[f]) * (k - f), 2)

def stats(xs):
    return {"n": len(xs), "min_ms": round(min(xs), 2) if xs else None, "p50_ms": pct(xs, 50), "p95_ms": pct(xs, 95), "max_ms": round(max(xs), 2) if xs else None}

def list_prefix(prefix=PREFIX):
    c = cli(); objs = []; token = None
    while True:
        q = {"list-type": "2", "prefix": prefix + "/", "max-keys": "1000"}
        if token: q["continuation-token"] = token
        st, _, body = c.request("GET", "", query=q)
        if st != 200: raise RuntimeError(f"list HTTP {st}")
        t = body.decode(errors="replace")
        for m in re.finditer(r"<Contents>(.*?)</Contents>", t, re.S):
            k = re.search(r"<Key>([^<]+)</Key>", m.group(1)).group(1)
            s = int(re.search(r"<Size>(\d+)</Size>", m.group(1)).group(1))
            objs.append((k, s))
        if "<IsTruncated>true</IsTruncated>" in t:
            token = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", t).group(1)
        else:
            break
    return objs

def engine_usage():
    tot = {"class_a": 0, "class_b": 0, "delete": 0}
    per = {}
    for d in sorted(os.listdir(RUN)):
        p = os.path.join(RUN, d, "r2_usage.json")
        if d.startswith("reg_") and os.path.exists(p):
            try: led = json.load(open(p))
            except Exception: continue
            for month, mv in led.get("months", {}).items():
                t = mv.get("total", mv)
                for k in tot:
                    v = int(t.get(k, 0) or 0); tot[k] += v
                for ds, dv in (mv.get("by_volume") or mv.get("datasets") or {}).items():
                    per.setdefault(d + ":" + ds, {k: 0 for k in tot})
                    for k in tot: per[d + ":" + ds][k] += int(dv.get(k, 0) or 0)
    return tot, per

report = {"started_msk": time.strftime("%Y-%m-%d %H:%M:%S %Z"), "bucket": BUCKET, "prefix": PREFIX, "engine_commit": "6173162",
          "steps": {}, "budget_log": [], "notes": []}
T0 = time.monotonic()

def budget(label, with_list=True):
    eng, per = engine_usage()
    stored = None; nobj = None
    if with_list:
        try:
            objs = list_prefix(); stored = sum(s for _, s in objs); nobj = len(objs)
        except Exception as e:
            report["notes"].append(f"list failed at {label}: {e}")
    total_a = direct["class_a"] + eng["class_a"]
    rec = {"label": label, "t_s": round(time.monotonic() - T0, 1), "direct_class_a": direct["class_a"], "direct_class_b": direct["class_b"],
           "engine_class_a": eng["class_a"], "engine_class_b": eng["class_b"], "total_class_a": total_a,
           "total_class_b": direct["class_b"] + eng["class_b"], "stored_bytes": stored, "objects": nobj}
    report["budget_log"].append(rec)
    print(json.dumps(rec), flush=True)
    if total_a > BUDGET_A * 0.8 or (stored or 0) > BUDGET_BYTES * 0.8:
        raise RuntimeError(f"budget guard tripped at {label}")
    return rec

def save():
    with open(os.path.join(OUT, "live-drill-raw.json"), "w") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

HOSTS = {}
def host_env(host, guard="rootless", pw=PW, prefix=PREFIX):
    base = os.path.join(RUN, host)
    e = {k: v for k, v in os.environ.items() if not k.startswith(("BOT_WS_", "GRAIL_", "ZEROFS_"))}
    e.pop("DRILL_PREFIX", None)
    e.update({
        "GRAIL_HOST_ID": host,
        "GRAIL_REGISTRY_DIR": os.path.join(RUN, f"reg_{host}"),
        "GRAIL_RUNTIME_DIR": os.path.join(RUN, f"run_{host}"),
        "GRAIL_MOUNT_ROOT": os.path.join(RUN, f"mnt_{host}"),
        "GRAIL_R2_ENDPOINT": ENDPOINT, "GRAIL_R2_BUCKET": BUCKET, "GRAIL_R2_REGION": REGION,
        "GRAIL_R2_PREFIX": prefix, "GRAIL_ALLOW_HTTP": "false", "GRAIL_GUARD_MODE": guard,
        "ZEROFS_PASSWORD": pw,
        "GRAIL_ZEROFS_BIN": os.path.join(SRC, "bin", "zerofs"),
    })
    return e

GRAILCTL = os.path.join(SRC, "bin", "grailctl")
def gctl(host, args, timeout=180, guard="rootless", pw=PW, prefix=PREFIX):
    env = host_env(host, guard, pw, prefix)
    t0 = time.monotonic()
    try:
        p = subprocess.run([sys.executable, GRAILCTL] + args + ["--json"], env=env, capture_output=True, text=True, timeout=timeout)
        rc, out, err = p.returncode, p.stdout, p.stderr
    except subprocess.TimeoutExpired as ex:
        rc, out, err = -9, (ex.stdout or b"").decode() if isinstance(ex.stdout, bytes) else (ex.stdout or ""), "TIMEOUT"
    ms = round((time.monotonic() - t0) * 1000, 1)
    try: j = json.loads(out.strip()) if out.strip() else {}
    except Exception: j = {"raw": out[-500:]}
    return rc, j, ms, err[-800:]

def data_path(j):
    return j.get("data_path") or j.get("mount_path")

def kill_host_volume(host, ds):
    """SIGKILL the zerofs server of ds on host (simulates host/process crash)."""
    sp = os.path.join(RUN, f"reg_{host}", "workspaces", ds, "state.json")
    if not os.path.exists(sp):
        # find state file
        for root, _, files in os.walk(os.path.join(RUN, f"reg_{host}")):
            for fn in files:
                if fn.endswith(".json"):
                    try:
                        st = json.load(open(os.path.join(root, fn)))
                        if isinstance(st, dict) and st.get("workspace") == ds and "srv_pid" in st:
                            sp = os.path.join(root, fn)
                    except Exception: pass
    st = json.load(open(sp))
    killed = []
    for key in ("srv_pid", "mnt_pid"):
        pid = st.get(key)
        if pid:
            try: os.kill(int(pid), signal.SIGKILL); killed.append(key)
            except OSError: pass
    return killed, st

def sha_file(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()

def step(name, fn):
    t0 = time.monotonic()
    try:
        res = fn()
    except Exception as e:
        import traceback
        res = {"status": "ERROR", "error": repr(e)[:500], "tb": traceback.format_exc()[-1500:]}
    res["elapsed_s"] = round(time.monotonic() - t0, 2)
    report["steps"][name] = res
    print(f"== {name}: {res.get('status')} ({res['elapsed_s']}s)", flush=True)
    save()
    budget(name)
    save()

# ---------------- steps ----------------
def s_r0():
    c = cli()
    assert c.check_bucket_access()
    cas_lat = []; trials = []; passed = 0
    for t in range(10):
        key = f"{PREFIX}/_cas_probe/race-{t}"
        codes = [None] * 8
        bar = threading.Barrier(8)
        def w(i):
            cc = cli(); bar.wait()
            ts0 = time.monotonic()
            st, _, _ = cc.request("PUT", key, f"w{i}".encode(), extra_headers={"If-None-Match": "*"})
            cas_lat.append((time.monotonic() - ts0) * 1000.0); codes[i] = st
        ths = [threading.Thread(target=w, args=(i,)) for i in range(8)]
        [x.start() for x in ths]; [x.join() for x in ths]
        ok = sum(1 for x in codes if x and 200 <= x < 300) == 1 and sum(1 for x in codes if x in (409, 412)) == 7
        passed += ok; trials.append({"trial": t, "codes": codes, "ok": ok})
    # If-Match on existing object
    k = f"{PREFIX}/_cas_probe/ifmatch"
    st1, et1, _ = c.request("PUT", k, b"v1", extra_headers={"If-None-Match": "*"})
    et1 = (et1 or "").strip('"')
    st2, et2, _ = c.request("PUT", k, b"v2", extra_headers={"If-Match": f'"{et1}"'})
    st3, _, _ = c.request("PUT", k, b"v3", extra_headers={"If-Match": f'"{et1}"'})  # stale etag
    st4, _, _ = c.request("PUT", k, b"v4", extra_headers={"If-Match": '"deadbeef"'})
    st5, _, b5 = c.request("GET", k)
    # concurrent If-Match race: 8 threads update with same etag
    im_race = []
    for t in range(5):
        kk = f"{PREFIX}/_cas_probe/ifmatch-race-{t}"
        _, e0, _ = c.request("PUT", kk, b"v0", extra_headers={"If-None-Match": "*"})
        e0 = (e0 or "").strip('"')
        codes = [None] * 8; bar = threading.Barrier(8)
        def w2(i):
            cc = cli(); bar.wait()
            st, _, _ = cc.request("PUT", kk, f"u{i}".encode(), extra_headers={"If-Match": f'"{e0}"'})
            codes[i] = st
        ths = [threading.Thread(target=w2, args=(i,)) for i in range(8)]
        [x.start() for x in ths]; [x.join() for x in ths]
        im_race.append({"trial": t, "codes": codes, "ok": sum(1 for x in codes if x and 200 <= x < 300) == 1 and sum(1 for x in codes if x in (409, 412)) == 7})
    im_ok = 200 <= st1 < 300 and 200 <= st2 < 300 and st3 in (409, 412) and st4 in (409, 412) and b5 == b"v2"
    return {"status": "PASS" if passed == 10 and im_ok and all(r["ok"] for r in im_race) else "FAIL",
            "trials_passed": passed, "trials_total": 10, "threads": 8, "trials": trials,
            "if_none_match_create": st1, "if_match_correct": st2, "if_match_stale_etag": st3, "if_match_bogus": st4,
            "get_after": b5.decode(errors="replace"), "if_match_race_8threads": im_race,
            "cas_put_latency": stats(cas_lat)}

def s_latency():
    c = cli(); put = []; get = []; put4k = []
    for i in range(30):
        b = os.urandom(1024)
        t0 = time.monotonic(); st, _, _ = c.request("PUT", f"{PREFIX}/_latency/obj-{i}", b); put.append((time.monotonic() - t0) * 1000)
        assert 200 <= st < 300, st
    for i in range(30):
        b = os.urandom(4096)
        t0 = time.monotonic(); st, _, _ = c.request("PUT", f"{PREFIX}/_latency/obj4k-{i}", b); put4k.append((time.monotonic() - t0) * 1000)
    for i in range(30):
        t0 = time.monotonic(); st, _, body = c.request("GET", f"{PREFIX}/_latency/obj-{i}"); get.append((time.monotonic() - t0) * 1000)
        assert st == 200 and len(body) == 1024
    return {"status": "PASS", "put_1k": stats(put), "put_4k": stats(put4k), "get_1k": stats(get)}

DS = "canary_drill"
CUR = {"host": None, "epoch": None, "data": None, "pid": None}

def promote(host, expect, ds=DS, guard="rootless", pw=PW):
    rc, j, ms, err = gctl(host, ["promote", "--dataset", ds, "--expect-epoch", str(expect), "--guard-mode", guard], guard=guard, pw=pw)
    return rc, j, ms, err

def s_mount_and_latency():
    rc, pf, ms_pf, err = gctl("host_a", ["preflight", "--dataset", DS, "--guard-mode", "rootless"])
    rc1, j, ms, err1 = promote("host_a", 0)
    if rc1 != 0: return {"status": "FAIL", "preflight": pf, "promote_rc": rc1, "promote": j, "err": err1}
    CUR.update(host="host_a", epoch=j["epoch"], data=data_path(j), pid=j["pid"])
    d = CUR["data"]
    fs = []
    for i in range(20):
        t0 = time.monotonic()
        with open(os.path.join(d, f"fs_{i}.txt"), "w") as f:
            f.write(f"row-{i}\n"); f.flush(); os.fsync(f.fileno())
        fs.append((time.monotonic() - t0) * 1000)
    fl = []; fl_rc = []
    for i in range(10):
        rc, jj, ms, _ = gctl("host_a", ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
        fl.append(ms); fl_rc.append(rc)
    # git
    g = os.path.join(d, "repo"); os.makedirs(g, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=g, check=True, timeout=60)
    gi = []; gc = []
    for i in range(10):
        open(os.path.join(g, f"f{i}.txt"), "w").write(f"commit {i}\n")
        t0 = time.monotonic()
        subprocess.run(["git", "add", "."], cwd=g, check=True, timeout=60)
        subprocess.run(["git", "-c", "user.name=drill", "-c", "user.email=d@d", "commit", "-q", "-m", f"c{i}"], cwd=g, check=True, timeout=60)
        gi.append((time.monotonic() - t0) * 1000)
        t0 = time.monotonic()
        subprocess.run(["git", "-c", "user.name=drill", "-c", "user.email=d@d", "commit", "-q", "--allow-empty", "-m", f"e{i}"], cwd=g, check=True, timeout=60)
        gc.append((time.monotonic() - t0) * 1000)
    # sqlite wal
    dbp = os.path.join(d, "app.db")
    con = sqlite3.connect(dbp); jm = con.execute("PRAGMA journal_mode=WAL").fetchone()[0]
    con.execute("PRAGMA synchronous=FULL")
    con.execute("CREATE TABLE ops(id INTEGER PRIMARY KEY, val TEXT)")
    con.commit()
    tx = []; txb = []
    for i in range(30):
        t0 = time.monotonic(); con.execute("INSERT INTO ops(val) VALUES(?)", (f"tx-{i}",)); con.commit(); tx.append((time.monotonic() - t0) * 1000)
    for i in range(10):
        t0 = time.monotonic(); con.executemany("INSERT INTO ops(val) VALUES(?)", [(f"b-{i}-{k}",) for k in range(100)]); con.commit(); txb.append((time.monotonic() - t0) * 1000)
    t0 = time.monotonic(); con.execute("PRAGMA wal_checkpoint(TRUNCATE)"); ck = (time.monotonic() - t0) * 1000
    rows = con.execute("SELECT count(*) FROM ops").fetchone()[0]
    con.close()
    # small file write latency (no fsync)
    wr = []
    for i in range(20):
        t0 = time.monotonic(); open(os.path.join(d, f"w_{i}.txt"), "w").write("x" * 100); wr.append((time.monotonic() - t0) * 1000)
    rd = []
    for i in range(20):
        t0 = time.monotonic(); open(os.path.join(d, f"w_{i}.txt")).read(); rd.append((time.monotonic() - t0) * 1000)
    rc, jj, ms, _ = gctl("host_a", ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
    return {"status": "PASS" if all(r == 0 for r in fl_rc) and rc == 0 else "FAIL",
            "preflight_rc": rc_pf if (rc_pf := None) is None else rc_pf, "preflight": {k: pf.get(k) for k in ("ok", "guard_mode", "reason") if k in pf}, "preflight_ms": ms_pf,
            "promote_ms": ms, "epoch": CUR["epoch"], "guard_mode": j.get("guard_mode"), "data_path_is_symlink": os.path.islink(j.get("mount_path", "")),
            "fsync_small_file": stats(fs), "grailctl_flush": stats(fl), "flush_rcs": fl_rc,
            "git_add_commit": stats(gi), "git_commit_empty": stats(gc),
            "sqlite_journal_mode": jm, "sqlite_commit_1row": stats(tx), "sqlite_commit_100rows": stats(txb), "sqlite_wal_checkpoint_ms": round(ck, 2), "sqlite_rows": rows,
            "write_small_no_fsync": stats(wr), "read_small_cached": stats(rd), "final_flush_ms": ms}

MARK = {}  # round -> sha
def write_marker(d, tag, flush_db=True):
    blob = os.urandom(64 * 1024)
    p = os.path.join(d, f"marker_{tag}.bin")
    with open(p, "wb") as f:
        f.write(blob); f.flush(); os.fsync(f.fileno())
    con = sqlite3.connect(os.path.join(d, "app.db"))
    con.execute("INSERT INTO ops(val) VALUES(?)", (f"marker-{tag}",)); con.commit(); con.close()
    g = os.path.join(d, "repo")
    open(os.path.join(g, f"m_{tag}.txt"), "w").write(tag + "\n")
    subprocess.run(["git", "add", "."], cwd=g, check=True, timeout=60)
    subprocess.run(["git", "-c", "user.name=drill", "-c", "user.email=d@d", "commit", "-q", "-m", f"marker {tag}"], cwd=g, check=True, timeout=60)
    MARK[tag] = hashlib.sha256(blob).hexdigest()

def verify_markers(d):
    missing = [t for t, s in MARK.items() if not os.path.exists(os.path.join(d, f"marker_{t}.bin")) or sha_file(os.path.join(d, f"marker_{t}.bin")) != s]
    con = sqlite3.connect(os.path.join(d, "app.db"))
    integ = con.execute("PRAGMA integrity_check").fetchone()[0]
    vals = {r[0] for r in con.execute("SELECT val FROM ops WHERE val LIKE 'marker-%'")}
    rows = con.execute("SELECT count(*) FROM ops").fetchone()[0]
    con.close()
    sql_missing = [t for t in MARK if f"marker-{t}" not in vals]
    g = os.path.join(d, "repo")
    fsck = subprocess.run(["git", "fsck", "--full"], cwd=g, capture_output=True, timeout=120).returncode
    log = subprocess.run(["git", "log", "--format=%s"], cwd=g, capture_output=True, text=True, timeout=60).stdout
    git_missing = [t for t in MARK if f"marker {t}" not in log.splitlines()]
    return {"ok": not missing and not sql_missing and not git_missing and integ == "ok" and fsck == 0,
            "markers_expected": len(MARK), "file_missing": missing, "sqlite_missing": sql_missing, "git_missing": git_missing,
            "sqlite_integrity": integ, "sqlite_rows": rows, "git_fsck_rc": fsck}

def s_cold_handover_sigkill():
    rounds = []
    hosts = ["host_a", "host_b"]
    n = 10
    for r in range(n):
        cur = CUR["host"]; other = "host_b" if cur == "host_a" else "host_a"
        tag = f"k{r}"
        write_marker(CUR["data"], tag)
        rc_fl, jf, ms_fl, _ = gctl(cur, ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
        killed, st = kill_host_volume(cur, DS)
        time.sleep(1.0)
        rc, j, ms, err = promote(other, CUR["epoch"])
        rec = {"round": r, "from": cur, "to": other, "flush_rc": rc_fl, "flush_ms": ms_fl, "killed": killed,
               "promote_rc": rc, "cold_handover_ms": ms, "new_epoch": j.get("epoch")}
        if rc != 0:
            rec.update(status="FAIL", promote=j, err=err); rounds.append(rec); break
        CUR.update(host=other, epoch=j["epoch"], data=data_path(j), pid=j["pid"])
        v = verify_markers(CUR["data"]); rec["verify"] = v
        # stale old host flush must be refused
        rc_st, js, _, _ = gctl(cur, ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"] - 1)])
        rec["stale_flush_rc"] = rc_st; rec["stale_flush_reason"] = js.get("reason")
        # stale expect-epoch promote from old host must be refused
        rc_sp, jsp, _, _ = promote(cur, CUR["epoch"] - 1)
        rec["stale_expect_promote_rc"] = rc_sp; rec["stale_expect_promote_reason"] = jsp.get("reason")
        rec["status"] = "PASS" if v["ok"] and rc_fl == 0 and rc_st != 0 and rc_sp == 4 else "FAIL"
        rounds.append(rec)
        print("  round", json.dumps({k: rec[k] for k in rec if k != "verify"}), flush=True)
    ch = [x["cold_handover_ms"] for x in rounds if x.get("promote_rc") == 0]
    fl = [x["flush_ms"] for x in rounds if x.get("flush_rc") == 0]
    return {"status": "PASS" if len(rounds) == n and all(x["status"] == "PASS" for x in rounds) else "FAIL",
            "rounds": rounds, "cold_handover": stats(ch), "flush_before_kill": stats(fl), "final_epoch": CUR["epoch"], "final_host": CUR["host"]}

def s_unflushed_sigkill():
    """Write + fsync locally but NO grailctl flush, then SIGKILL: what survives?"""
    out = []
    for r in range(3):
        cur = CUR["host"]; other = "host_b" if cur == "host_a" else "host_a"
        tag = f"nof{r}"
        write_marker(CUR["data"], tag)
        killed, _ = kill_host_volume(cur, DS)
        time.sleep(1.0)
        rc, j, ms, err = promote(other, CUR["epoch"])
        if rc != 0:
            out.append({"round": r, "promote_rc": rc, "promote": j, "err": err}); break
        CUR.update(host=other, epoch=j["epoch"], data=data_path(j), pid=j["pid"])
        present = os.path.exists(os.path.join(CUR["data"], f"marker_{tag}.bin"))
        v = verify_markers(CUR["data"])
        out.append({"round": r, "marker_survived_without_flush": present, "verify_all": v, "cold_handover_ms": ms})
        if not present or not v.get("ok"):
            MARK.pop(tag, None)
    surv = [x.get("marker_survived_without_flush") for x in out]
    return {"status": "INFO", "rounds": out, "survived": surv}

def s_stale_writer_fencing():
    """Old writer stays alive while the other host promotes; old writer must not corrupt/overwrite."""
    cur = CUR["host"]; other = "host_b" if cur == "host_a" else "host_a"
    d_old = CUR["data"]
    tag = "fence_before"
    write_marker(d_old, tag)
    rc_fl, _, ms_fl, _ = gctl(cur, ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
    old_epoch = CUR["epoch"]
    rc, j, ms, err = promote(other, old_epoch)
    if rc != 0: return {"status": "FAIL", "promote_rc": rc, "promote": j, "err": err}
    CUR.update(host=other, epoch=j["epoch"], data=data_path(j), pid=j["pid"])
    d_new = CUR["data"]
    res = {"old_host": cur, "new_host": other, "old_epoch": old_epoch, "new_epoch": CUR["epoch"], "handover_ms": ms}
    # new owner writes its own marker
    write_marker(d_new, "fence_new_owner")
    rc_fn, _, _, _ = gctl(other, ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
    # stale writer attempts
    attempts = {}
    try:
        with open(os.path.join(d_old, "stale_write.bin"), "wb") as f:
            f.write(b"stale" * 1000); f.flush(); os.fsync(f.fileno())
        attempts["stale_write_fsync"] = "ok"
    except OSError as e:
        attempts["stale_write_fsync"] = f"OSError errno={e.errno} {os.strerror(e.errno)}"
    try:
        with open(os.path.join(d_old, f"marker_{tag}.bin"), "r+b") as f:
            f.seek(0); f.write(b"CORRUPT"); f.flush(); os.fsync(f.fileno())
        attempts["stale_overwrite_marker"] = "ok"
    except OSError as e:
        attempts["stale_overwrite_marker"] = f"OSError errno={e.errno} {os.strerror(e.errno)}"
    try:
        con = sqlite3.connect(os.path.join(d_old, "app.db"), timeout=5)
        con.execute("INSERT INTO ops(val) VALUES('stale-sqlite')"); con.commit(); con.close()
        attempts["stale_sqlite_commit"] = "ok"
    except Exception as e:
        attempts["stale_sqlite_commit"] = f"{type(e).__name__}: {str(e)[:120]}"
    rc_sf, jsf, _, _ = gctl(cur, ["flush", "--dataset", DS, "--epoch", str(old_epoch)])
    attempts["stale_grailctl_flush_rc"] = rc_sf; attempts["stale_grailctl_flush_reason"] = jsf.get("reason")
    # wait for background flush interval of stale writer
    time.sleep(15)
    rc_s2, js2, _, _ = gctl(cur, ["status", "--dataset", DS])
    attempts["stale_status_rc"] = rc_s2
    attempts["stale_status"] = {k: js2.get(k) for k in ("mounted", "local_mounted", "status", "epoch", "r2_epoch", "r2_owner", "fenced", "reason") if k in js2}
    res["stale_attempts"] = attempts
    # new owner still healthy?
    rc_nf, _, ms_nf, _ = gctl(other, ["flush", "--dataset", DS, "--epoch", str(CUR["epoch"])])
    res["new_owner_flush_rc"] = rc_nf
    # cold read by a third check: kill new owner? no; verify from new owner view
    v = verify_markers(d_new)
    res["verify_new_owner_view"] = v
    res["stale_file_visible_on_new"] = os.path.exists(os.path.join(d_new, "stale_write.bin"))
    con = sqlite3.connect(os.path.join(d_new, "app.db"))
    res["stale_sqlite_row_on_new"] = con.execute("SELECT count(*) FROM ops WHERE val='stale-sqlite'").fetchone()[0]
    con.close()
    # owner record unchanged
    c = cli(); sto = s3_epoch.EpochStore(c, base_prefix=PREFIX); rec, _ = sto.get_owner(DS)
    res["owner_record"] = {k: rec.get(k) for k in ("epoch", "owner", "generation")}
    # stale host unmount (cleanup of fenced instance)
    rc_u, ju, _, _ = gctl(cur, ["unmount", "--dataset", DS])
    res["stale_unmount_rc"] = rc_u
    owner_ok = rec.get("owner") == other and int(rec.get("epoch")) == CUR["epoch"]
    ok = v["ok"] and rc_nf == 0 and rc_sf != 0 and owner_ok and not res["stale_file_visible_on_new"] and res["stale_sqlite_row_on_new"] == 0
    res["status"] = "PASS" if ok else "FAIL"
    return res

def s_epoch_race():
    ds = "race_drill"
    rounds = []
    expect = 0
    for r in range(5):
        bar_hosts = ["host_a", "host_b"]
        results = {}
        def run(h):
            results[h] = promote(h, expect, ds=ds)
        ths = [threading.Thread(target=run, args=(h,)) for h in bar_hosts]
        [t.start() for t in ths]; [t.join() for t in ths]
        rcs = {h: results[h][0] for h in bar_hosts}
        winners = [h for h in bar_hosts if rcs[h] == 0]
        losers = [h for h in bar_hosts if rcs[h] != 0]
        c = cli(); sto = s3_epoch.EpochStore(c, base_prefix=PREFIX); rec, _ = sto.get_owner(ds)
        rec_r = {"round": r, "expect": expect, "rcs": rcs, "winners": winners,
                 "loser_reasons": {h: results[h][1].get("reason") for h in losers},
                 "owner_record": {k: rec.get(k) for k in ("epoch", "owner")} if rec else None,
                 "winner_epoch": results[winners[0]][1].get("epoch") if winners else None}
        # loser must not have a mounted volume
        for h in losers:
            mp = os.path.join(RUN, f"mnt_{h}", ds)
            rec_r.setdefault("loser_mount_state", {})[h] = {"public_is_link": os.path.islink(mp), "accessible": os.path.isdir(mp) and os.access(mp, os.W_OK)}
        ok = len(winners) == 1 and all(rcs[h] == 4 for h in losers) and rec and rec.get("owner") == winners[0] and int(rec.get("epoch")) == expect + 1
        if winners:
            w = winners[0]
            dp = data_path(results[w][1])
            try:
                with open(os.path.join(dp, f"race_{r}.txt"), "w") as f: f.write(w); f.flush(); os.fsync(f.fileno())
                rc_f, _, _, _ = gctl(w, ["flush", "--dataset", ds, "--epoch", str(expect + 1)])
            except Exception as e:
                rc_f = repr(e)
            rc_u, _, _, _ = gctl(w, ["unmount", "--dataset", ds, "--epoch", str(expect + 1)])
            rec_r["winner_flush_rc"] = rc_f; rec_r["winner_unmount_rc"] = rc_u
        for h in losers:
            gctl(h, ["unmount", "--dataset", ds])
        rec_r["status"] = "PASS" if ok else "FAIL"
        rounds.append(rec_r)
        expect += 1
        print("  race", json.dumps(rec_r), flush=True)
    # plain mount/reconcile must not steal: host_b reconcile --autostart while owner is whoever
    rc_rec, jrec, _, err = gctl("host_a", ["reconcile", "--dataset", ds, "--autostart"])
    c = cli(); sto = s3_epoch.EpochStore(c, base_prefix=PREFIX); rec, _ = sto.get_owner(ds)
    gctl("host_a", ["unmount", "--dataset", ds]); gctl("host_b", ["unmount", "--dataset", ds])
    return {"status": "PASS" if all(x["status"] == "PASS" for x in rounds) else "FAIL", "rounds": rounds,
            "reconcile_autostart_host_a": {"rc": rc_rec, "out": {k: jrec.get(k) for k in list(jrec)[:12]}, "owner_after": {k: rec.get(k) for k in ("epoch", "owner")}}}

def s_rootless_guard():
    ds = "rootless_drill"
    rc, j, ms, err = promote("host_c", 0, ds=ds, guard="rootless")
    if rc != 0: return {"status": "FAIL", "promote_rc": rc, "promote": j, "err": err}
    pub = os.path.join(RUN, "mnt_host_c", ds)
    dp = data_path(j)
    r = {"promote_ms": ms, "guard_mode": j.get("guard_mode"), "public_is_symlink": os.path.islink(pub), "public_target": os.readlink(pub) if os.path.islink(pub) else None}
    with open(os.path.join(dp, "rl.txt"), "w") as f: f.write("rootless\n"); f.flush(); os.fsync(f.fileno())
    r["uid_of_file"] = os.stat(os.path.join(dp, "rl.txt")).st_uid
    g = os.path.join(dp, "repo"); os.makedirs(g, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=g, check=True, timeout=60)
    open(os.path.join(g, "a"), "w").write("a")
    subprocess.run(["git", "add", "."], cwd=g, check=True, timeout=60)
    p = subprocess.run(["git", "-c", "user.name=d", "-c", "user.email=d@d", "commit", "-q", "-m", "rl"], cwd=g, capture_output=True, text=True, timeout=60)
    r["git_commit_rc"] = p.returncode
    os.symlink("rl.txt", os.path.join(dp, "lnk"))
    os.chmod(os.path.join(dp, "rl.txt"), 0o755)
    r["symlink_ok"] = os.readlink(os.path.join(dp, "lnk")) == "rl.txt"
    r["exec_bit_ok"] = bool(os.stat(os.path.join(dp, "rl.txt")).st_mode & 0o100)
    rc_f, _, ms_f, _ = gctl("host_c", ["flush", "--dataset", ds, "--epoch", "1"])
    r["flush_rc"] = rc_f; r["flush_ms"] = ms_f
    rc_u, ju, _, _ = gctl("host_c", ["unmount", "--dataset", ds, "--epoch", "1"])
    r["unmount_rc"] = rc_u
    time.sleep(0.5)
    r["after_unmount_public_is_dangling_symlink"] = os.path.islink(pub) and not os.path.exists(pub)
    try:
        with open(os.path.join(pub, "should_fail.txt"), "w") as f: f.write("x")
        r["write_into_unmounted_public"] = "SUCCEEDED (guard failed)"
    except OSError as e:
        r["write_into_unmounted_public"] = f"OSError errno={e.errno} {os.strerror(e.errno)}"
    try:
        os.makedirs(os.path.join(pub, "sub"))
        r["mkdir_into_unmounted_public"] = "SUCCEEDED (guard failed)"
    except OSError as e:
        r["mkdir_into_unmounted_public"] = f"OSError errno={e.errno} {os.strerror(e.errno)}"
    local_leftovers = []
    mr = os.path.join(RUN, "mnt_host_c")
    if os.path.isdir(mr):
        for root, dirs, files in os.walk(mr):
            for x in files:
                fp = os.path.join(root, x)
                if os.path.islink(fp) and os.path.abspath(fp) == os.path.abspath(pub):
                    continue
                local_leftovers.append(fp)
    r["local_files_under_mount_root_after"] = [os.path.relpath(x, mr) for x in local_leftovers]
    # remount via promote and verify persistence
    rc2, j2, ms2, _ = promote("host_c", 1, ds=ds, guard="rootless")
    r["remount_rc"] = rc2; r["remount_ms"] = ms2
    if rc2 == 0:
        dp2 = data_path(j2)
        r["data_persisted"] = open(os.path.join(dp2, "rl.txt")).read() == "rootless\n"
        r["symlink_persisted"] = os.path.islink(os.path.join(dp2, "lnk"))
        r["exec_persisted"] = bool(os.stat(os.path.join(dp2, "rl.txt")).st_mode & 0o100)
        gctl("host_c", ["flush", "--dataset", ds, "--epoch", "2"])
        gctl("host_c", ["unmount", "--dataset", ds, "--epoch", "2"])
    ok = r["public_is_symlink"] and r["git_commit_rc"] == 0 and rc_u == 0 and r["write_into_unmounted_public"].startswith("OSError") and not r["local_files_under_mount_root_after"] and r.get("data_persisted")
    r["status"] = "PASS" if ok else "FAIL"
    return r

def s_sudo_guard():
    ds = "sudo_drill"
    rc, j, ms, err = promote("host_d", 0, ds=ds, guard="sudo")
    if rc != 0: return {"status": "FAIL", "promote_rc": rc, "promote": j, "err": err}
    pub = j.get("mount_path"); dp = data_path(j)
    r = {"promote_ms": ms, "guard_mode": j.get("guard_mode"), "data_path": os.path.relpath(dp, RUN)}
    st = os.stat(dp); r["data_owner_uid"] = st.st_uid; r["data_mode"] = oct(st.st_mode & 0o7777)
    with open(os.path.join(dp, "s.txt"), "w") as f: f.write("sudo\n"); f.flush(); os.fsync(f.fileno())
    r["file_uid"] = os.stat(os.path.join(dp, "s.txt")).st_uid
    g = os.path.join(dp, "repo"); os.makedirs(g, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=g, check=True, timeout=60)
    open(os.path.join(g, "a"), "w").write("a")
    subprocess.run(["git", "add", "."], cwd=g, check=True, timeout=60)
    p = subprocess.run(["git", "-c", "user.name=d", "-c", "user.email=d@d", "commit", "-q", "-m", "s"], cwd=g, capture_output=True, text=True, timeout=60)
    r["git_commit_rc"] = p.returncode; r["git_err"] = p.stderr[-200:]
    con = sqlite3.connect(os.path.join(dp, "s.db")); r["sqlite_jm"] = con.execute("PRAGMA journal_mode=WAL").fetchone()[0]
    con.execute("CREATE TABLE t(x)"); con.execute("INSERT INTO t VALUES(1)"); con.commit()
    r["sqlite_integrity"] = con.execute("PRAGMA integrity_check").fetchone()[0]; con.close()
    os.symlink("s.txt", os.path.join(dp, "lnk")); os.chmod(os.path.join(dp, "s.txt"), 0o755)
    rc_f, _, ms_f, _ = gctl("host_d", ["flush", "--dataset", ds, "--epoch", "1"], guard="sudo")
    r["flush_rc"] = rc_f
    rc_u, _, _, _ = gctl("host_d", ["unmount", "--dataset", ds, "--epoch", "1"], guard="sudo")
    r["unmount_rc"] = rc_u
    time.sleep(0.5)
    pst = os.stat(pub) if os.path.exists(pub) else None
    r["after_unmount_mountpoint"] = {"uid": pst.st_uid, "mode": oct(pst.st_mode & 0o7777)} if pst else None
    try:
        with open(os.path.join(pub, "should_fail.txt"), "w") as f: f.write("x")
        r["write_into_unmounted_public"] = "SUCCEEDED (guard failed)"
    except OSError as e:
        r["write_into_unmounted_public"] = f"OSError errno={e.errno} {os.strerror(e.errno)}"
    rc2, j2, ms2, _ = promote("host_d", 1, ds=ds, guard="sudo")
    r["remount_rc"] = rc2
    if rc2 == 0:
        dp2 = data_path(j2)
        r["data_persisted"] = open(os.path.join(dp2, "s.txt")).read() == "sudo\n"
        r["symlink_persisted"] = os.path.islink(os.path.join(dp2, "lnk"))
        r["exec_persisted"] = bool(os.stat(os.path.join(dp2, "s.txt")).st_mode & 0o100)
        gctl("host_d", ["flush", "--dataset", ds, "--epoch", "2"], guard="sudo")
        gctl("host_d", ["unmount", "--dataset", ds, "--epoch", "2"], guard="sudo")
    ok = rc_u == 0 and r["write_into_unmounted_public"].startswith("OSError") and r.get("data_persisted") and p.returncode == 0
    r["status"] = "PASS" if ok else "FAIL"
    return r

def s_wrong_password():
    ds = "rootless_drill"
    rc, j, ms, err = promote("host_e", 2, ds=ds, guard="rootless", pw="wrong-password-xyz")
    c = cli(); sto = s3_epoch.EpochStore(c, base_prefix=PREFIX); rec, _ = sto.get_owner(ds)
    gctl("host_e", ["unmount", "--dataset", ds], pw="wrong-password-xyz")
    return {"status": "PASS" if rc == 3 else "FAIL", "rc": rc, "out": {k: j.get(k) for k in ("ok", "reason", "error", "message") if k in j},
            "owner_after": {k: rec.get(k) for k in ("epoch", "owner")} if rec else None, "note": "promote advanced epoch before mount; recorded owner_after"}

def s_idle():
    # ensure current volume mounted on CUR host; idle 5 min
    host = CUR["host"]
    rc, st0, _, _ = gctl(host, ["status", "--dataset", DS])
    time.sleep(5)
    samples = []
    eng0, per0 = engine_usage()
    t_start = time.monotonic()
    dur = 300
    while True:
        time.sleep(30)
        eng, per = engine_usage()
        samples.append({"t_s": round(time.monotonic() - t_start), "engine_class_a": eng["class_a"] - eng0["class_a"], "engine_class_b": eng["class_b"] - eng0["class_b"]})
        if time.monotonic() - t_start >= dur: break
    el = time.monotonic() - t_start
    eng1, per1 = engine_usage()
    da = eng1["class_a"] - eng0["class_a"]; db = eng1["class_b"] - eng0["class_b"]
    rc, st1, _, _ = gctl(host, ["status", "--dataset", DS])
    return {"status": "PASS", "idle_secs": round(el), "host": host, "idle_class_a": da, "idle_class_b": db,
            "class_a_per_min": round(da * 60 / el, 2), "class_b_per_min": round(db * 60 / el, 2),
            "projected_class_a_per_month_one_idle_volume": round(da * 60 / el * 60 * 24 * 30),
            "samples": samples, "per_registry_delta": {k: {kk: per1.get(k, {}).get(kk, 0) - per0.get(k, {}).get(kk, 0) for kk in ("class_a", "class_b")} for k in set(per0) | set(per1)}}

def cleanup():
    hosts = ["host_a", "host_b", "host_c", "host_d", "host_e"]
    res = {}
    for h in hosts:
        for ds in (DS, "race_drill", "rootless_drill", "sudo_drill"):
            rc, j, _, _ = gctl(h, ["unmount", "--dataset", ds], timeout=60, guard="sudo" if h == "host_d" else "rootless")
            if rc == 0: res[f"{h}:{ds}"] = rc
    time.sleep(1)
    # kill leftovers belonging to RUN
    left = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit(): continue
        try:
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace").replace("\0", " ")
            env = open(f"/proc/{pid}/environ", "rb").read().decode(errors="replace")
        except OSError: continue
        if (RUN in cmd or RUN in env) and "live_drill" not in cmd:
            left.append((int(pid), cmd[:120]))
    for pid, cmd in left:
        try: os.kill(pid, signal.SIGTERM)
        except OSError:
            subprocess.run(["sudo", "-n", "kill", str(pid)], capture_output=True)
    time.sleep(1)
    for pid, cmd in left:
        try: os.kill(pid, signal.SIGKILL)
        except OSError: pass
    mounts = []
    for line in open("/proc/mounts"):
        p = line.split()
        if len(p) > 1 and (RUN in p[1]):
            mounts.append(p[1])
            subprocess.run(["fusermount3", "-uz", p[1]], capture_output=True)
            subprocess.run(["sudo", "-n", "umount", "-l", p[1]], capture_output=True)
    left2 = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit(): continue
        try:
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(errors="replace").replace("\0", " ")
            env = open(f"/proc/{pid}/environ", "rb").read().decode(errors="replace")
        except OSError: continue
        if (RUN in cmd or RUN in env) and "live_drill" not in cmd:
            left2.append((int(pid), cmd[:120]))
    mounts2 = [l.split()[1] for l in open("/proc/mounts") if RUN in l]
    return {"unmount_ok": res, "leftover_procs_found": left, "mounts_found": mounts, "leftover_procs_after": left2, "mounts_after": mounts2}

def main():
    only = sys.argv[1:] 
    budget("start")
    step("R0_cas_race_gate0", s_r0)
    step("put_get_latency", s_latency)
    step("mount_and_op_latency", s_mount_and_latency)
    if CUR["host"]:
        step("cold_handover_sigkill_10_rounds", s_cold_handover_sigkill)
        step("sigkill_without_flush", s_unflushed_sigkill)
        step("stale_writer_fencing", s_stale_writer_fencing)
    step("cross_host_epoch_race", s_epoch_race)
    step("rootless_mode", s_rootless_guard)
    step("sudo_mode", s_sudo_guard)
    step("wrong_password", s_wrong_password)
    if CUR["host"]:
        step("idle_5min", s_idle)
    report["cleanup"] = cleanup()
    eng, per = engine_usage()
    objs = list_prefix()
    report["final_usage"] = {"direct": direct, "engine": eng, "engine_per_registry_dataset": per,
                             "total_class_a": direct["class_a"] + eng["class_a"], "total_class_b": direct["class_b"] + eng["class_b"],
                             "stored_bytes": sum(s for _, s in objs), "stored_mib": round(sum(s for _, s in objs) / 1048576, 3), "objects": len(objs)}
    by_top = {}
    for k, s in objs:
        top = k[len(PREFIX) + 1:].split("/")[0]
        by_top.setdefault(top, {"objects": 0, "bytes": 0}); by_top[top]["objects"] += 1; by_top[top]["bytes"] += s
    report["final_usage"]["by_subprefix"] = by_top
    report["finished_msk"] = time.strftime("%Y-%m-%d %H:%M:%S %Z")
    report["total_elapsed_s"] = round(time.monotonic() - T0, 1)
    save()
    print(json.dumps(report["final_usage"], indent=1))
    print(json.dumps(report["cleanup"]))

if __name__ == "__main__":
    with _proc.session():
        try:
            main()
        except Exception as e:
            import traceback
            report["fatal"] = traceback.format_exc()[-2000:]
            try: report["cleanup"] = cleanup()
            except Exception: pass
            save()
            print("FATAL", e)

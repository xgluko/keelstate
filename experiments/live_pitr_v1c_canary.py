#!/usr/bin/env python3
"""Live PITR v1c check on <CANARY_BUCKET> under history-v1c-<ts>/ only. Cleans up in finally."""
from __future__ import annotations
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _proc  # noqa: E402
_proc.install()
import hashlib, json, os, shutil, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(ROOT, "lib"))
import bot_ws_lib, s3_epoch, pitr_lib

ENDPOINT = "https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
BUCKET = "<CANARY_BUCKET>"

def tree(root):
    out = {}
    for dp, _, fns in os.walk(root):
        for fn in fns:
            ap = os.path.join(dp, fn)
            out[os.path.relpath(ap, root)] = hashlib.sha256(open(ap, "rb").read()).hexdigest()
    return out

def main():
    ak, sk, mk = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
    prefix = f"history-v1c-{int(time.time())}"
    assert prefix.startswith("history-v1c-")
    client = s3_epoch.S3Client(ENDPOINT, BUCKET, ak, sk, region="auto")
    tmp = _proc.mkdtemp(prefix="hv1c-live-")
    rep = {"bucket": BUCKET, "prefix": prefix, "steps": {}}
    ds = "hv1c"
    mounted = []
    try:
        # Handover with PITR off via grailctl promote.
        hosts = []
        for host in ("host-a", "host-b"):
            h = os.path.join(tmp, host)
            reg, run, mnt = os.path.join(h, "reg"), os.path.join(h, "run"), os.path.join(h, "mnt")
            for d in (reg, run, mnt):
                os.makedirs(d)
            cfg = os.path.join(h, "cfg.json")
            json.dump({
                "host_id": host,
                "r2": {"endpoint": ENDPOINT, "bucket": BUCKET, "prefix": prefix, "region": "auto"},
                "guard_mode": "rootless",
                "registry_dir": reg,
                "runtime_dir": run,
                "mount_root": mnt,
                "zerofs_bin": os.path.join(ROOT, "bin", "zerofs"),
                "mem_gb": 0.125,
                "disk_gb": 0.25,
                "datasets": [{"id": ds}],
            }, open(cfg, "w"))
            env = os.environ.copy()
            env["GRAIL_BUNDLE"] = os.environ["GRAIL_BUNDLE"]
            env["GRAIL_PP_RESOLVED"] = "1"
            env["ZEROFS_PASSWORD"] = "hv1c-live-password"
            hosts.append((cfg, env))
        cfg_a, env_a = hosts[0]
        cfg_b, env_b = hosts[1]
        def ctl(args, env):
            r = subprocess.run([os.path.join(ROOT, "bin", "grailctl")] + args, env=env, capture_output=True, text=True, timeout=120)
            try:
                payload = json.loads(r.stdout) if r.stdout.strip() else {}
            except Exception:
                payload = {"_raw": r.stdout[-400:]}
            return r.returncode, payload, r.stderr[-400:]
        rc, out, err = ctl(["promote", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--profile", "mirror", "--json"], env_a)
        rep["steps"]["promote_a"] = {"rc": rc, "epoch": out.get("epoch"), "err": err if rc else ""}
        assert rc == 0, (rc, out, err)
        mounted.append((cfg_a, env_a))
        rc, out, err = ctl(["unmount", "--config", cfg_a, "--r2-config", cfg_a, "--dataset", ds, "--json"], env_a)
        assert rc == 0, (rc, out, err)
        mounted.clear()
        rc, out, err = ctl(["promote", "--config", cfg_b, "--r2-config", cfg_b, "--dataset", ds, "--profile", "mirror", "--json"], env_b)
        rep["steps"]["handover_pitr_off"] = {"rc": rc, "epoch": out.get("epoch"), "err": err if rc else ""}
        assert rc == 0, (rc, out, err)
        mounted.append((cfg_b, env_b))
        keys = client.list_keys(prefix + "/pitr/", max_keys=100)
        rep["steps"]["handover_pitr_off"]["pitr_objects"] = keys
        assert keys == [], keys
        rc, out, err = ctl(["unmount", "--config", cfg_b, "--r2-config", cfg_b, "--dataset", ds, "--json"], env_b)
        assert rc == 0, (rc, out, err)
        mounted.clear()

        es = s3_epoch.EpochStore(client, base_prefix=prefix)
        owner, _ = es.get_owner(ds)
        epoch = int(owner["epoch"])
        st = pitr_lib.PitrStore(pitr_lib.MeteredS3(client), prefix, ds, mk, owner.get("owner") or "host-b", es)
        ws = os.path.join(tmp, "ws")
        os.makedirs(ws)
        open(os.path.join(ws, "a.txt"), "w").write("snap\n")
        before = tree(ws)
        snap = st.snapshot(ws, expected_epoch=epoch, full=True)
        outdir = os.path.join(tmp, "restore")
        st.restore("latest", to_dir=outdir)
        assert tree(outdir) == before
        rep["steps"]["snapshot_restore"] = {"txg": snap["uberblock"]["txg"], "byte_identical": True, "epoch": epoch}
        rep["status"] = "PASS"
    except Exception as e:
        rep["status"] = "FAIL"
        rep["error"] = f"{type(e).__name__}: {e}"
        raise
    finally:
        for cfg, env in mounted:
            subprocess.run([os.path.join(ROOT, "bin", "grailctl"), "unmount", "--config", cfg, "--r2-config", cfg, "--dataset", ds, "--json"], env=env, capture_output=True, text=True, timeout=60)
        keys = client.list_keys(prefix + "/", max_keys=1000)
        for k in keys:
            client.request("DELETE", k)
        rem = client.list_keys(prefix + "/", max_keys=100)
        rep["cleanup"] = {"deleted_objects": len(keys), "remaining_objects": len(rem)}
        shutil.rmtree(tmp, ignore_errors=True)
        print(json.dumps(rep, indent=2))

if __name__ == "__main__":
    with _proc.session():
        main()

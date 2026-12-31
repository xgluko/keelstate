#!/usr/bin/env python3
"""Short live PITR v1 check on <CANARY_BUCKET> under history-v1b-<ts>/ only. Cleans up in finally."""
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
MSG = "in-place promote disabled in v1; restore into a new path and swap manually after unmount"


def tree(root):
    out = {}
    for dp, _, fns in os.walk(root):
        for fn in fns:
            ap = os.path.join(dp, fn)
            out[os.path.relpath(ap, root)] = hashlib.sha256(open(ap, "rb").read()).hexdigest()
    return out


def main():
    ak, sk, mk = bot_ws_lib.parse_grail_bundle(os.environ["GRAIL_BUNDLE"])
    prefix = f"history-v1b-{int(time.time())}"
    assert prefix.startswith("history-v1b-")
    client = s3_epoch.S3Client(ENDPOINT, BUCKET, ak, sk, region="auto")
    es = s3_epoch.EpochStore(client, base_prefix=prefix)
    tmp = _proc.mkdtemp(prefix="hv1-live-")
    rep = {"bucket": BUCKET, "prefix": prefix, "steps": {}}
    ds = "hv1"
    try:
        es.promote_epoch(ds, "host-a")
        m = pitr_lib.MeteredS3(client)
        st = pitr_lib.PitrStore(m, prefix, ds, mk, "host-a", es)
        ws = os.path.join(tmp, "ws")
        os.makedirs(ws)
        open(os.path.join(ws, "a.txt"), "w").write("v1\n")
        open(os.path.join(ws, "b.bin"), "wb").write(os.urandom(120_000))
        t1 = tree(ws)
        r = st.snapshot(ws, expected_epoch=1)
        rep["steps"]["snapshot_base"] = {"txg": r["uberblock"]["txg"]}
        open(os.path.join(ws, "a.txt"), "w").write("v2\n")
        t2 = tree(ws)
        r = st.snapshot(ws, expected_epoch=1)
        rep["steps"]["snapshot_delta"] = {"txg": r["uberblock"]["txg"]}
        out1 = os.path.join(tmp, "r1")
        st.restore("txg:1", to_dir=out1)
        assert tree(out1) == t1
        out2 = os.path.join(tmp, "r2")
        st.restore("latest", to_dir=out2)
        assert tree(out2) == t2
        rep["steps"]["restore_to_path"] = {"txg1_byte_identical": True, "latest_byte_identical": True}

        env = os.environ.copy()
        env.pop("KEELSTATE_EXPERIMENTAL_PROMOTE", None)
        refused = {}
        for name, cmd in (
            ("keelstate-history", [sys.executable, os.path.join(ROOT, "bin", "keelstate-history"), "restore", ds, "--at", "txg:1", "--promote", "--target", ws]),
            ("grailctl", [sys.executable, os.path.join(ROOT, "bin", "grailctl"), "history", "restore", "--dataset", ds, "--at", "txg:1", "--promote", "--target", ws, "--json"]),
        ):
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
            refused[name] = {"rc": p.returncode, "message": MSG in (p.stdout + p.stderr)}
            assert p.returncode == 2 and refused[name]["message"], (name, p.returncode, p.stdout, p.stderr)
        assert tree(ws) == t2
        rep["steps"]["promote_refused"] = refused

        # R-04 live: handover while the stale owner's snapshot ring PUT is in flight.
        orig = client.request
        state = {"done": False}

        def delayed(method, key="", body=b"", query=None, extra_headers=None):
            h = {k.lower(): v for k, v in (extra_headers or {}).items()}
            if method == "PUT" and key.endswith("ring.json") and "if-match" in h and not state["done"]:
                state["done"] = True
                nb = pitr_lib.PitrStore(m, prefix, ds, mk, "host-b", es)
                nb.prepare_ring_handover()
                es.promote_epoch(ds, "host-b", expect_epoch=1)
                # stale PUT lands here, after epoch advance and before fence
                res = orig(method, key, body, query, extra_headers)
                nb.fence_ring_after_handover()
                return res
            return orig(method, key, body, query, extra_headers)

        open(os.path.join(ws, "a.txt"), "w").write("stale\n")
        client.request = delayed
        try:
            st.snapshot(ws, expected_epoch=1, force=True)
            fenced = False
        except (pitr_lib.EpochFencedError, pitr_lib.RingConflictError) as e:
            fenced = True
            rep_err = type(e).__name__
        finally:
            client.request = orig
        ring = st.read_ring()[0]
        rep["steps"]["r04_deposed_snapshot"] = {"fenced": fenced, "error": rep_err if fenced else None, "head_txg": int(ring["head_txg"])}
        assert fenced and int(ring["head_txg"]) == 2

        ring_key = b_ring = st.ring_key()
        gst, etag, gbody = client.request("GET", ring_key)
        assert gst == 200 and etag, "no etag on ring.json"
        stale_etag = '"00000000000000000000000000000000"'
        pst, _, _ = client.request("PUT", ring_key, gbody, extra_headers={"If-Match": stale_etag, "Content-Type": "application/json"})
        nst, _, _ = client.request("PUT", ring_key, gbody, extra_headers={"If-None-Match": "*", "Content-Type": "application/json"})
        gst2, ghd2, gbody2 = client.request("GET", ring_key)
        rep["steps"]["r2_conditional_put"] = {
            "etag_present": True,
            "stale_if_match_status": pst,
            "if_none_match_star_status": nst,
            "ring_unchanged": gbody2 == gbody,
        }
        assert pst == 412 and nst == 412 and gbody2 == gbody, rep["steps"]["r2_conditional_put"]

        # current owner is host-b epoch 2; prune as host-a must be fenced
        try:
            st.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=0, unsafe_grace=True, expected_epoch=1)
            rep["steps"]["prune_as_deposed"] = "NOT fenced"
            raise AssertionError("deposed prune succeeded")
        except pitr_lib.EpochFencedError:
            rep["steps"]["prune_as_deposed"] = "EpochFencedError"
        b = pitr_lib.PitrStore(m, prefix, ds, mk, "host-b", es)
        pr = b.prune(keep_hot="0s", keep_daily=0, keep_weekly=0, grace_secs=0, unsafe_grace=True, expected_epoch=2)
        rv = b.restore("latest", verify_only=True)
        assert rv["verified"]
        out3 = os.path.join(tmp, "r3")
        b.restore("latest", to_dir=out3)
        assert tree(out3) == t2
        rep["steps"]["prune"] = {"retained_txgs": pr["retained_txgs"], "deleted_packs": len(pr["deleted_packs"]), "latest_still_byte_identical": True}
        rep["status"] = "PASS"
    except Exception as e:
        rep["status"] = "FAIL"
        rep["error"] = f"{type(e).__name__}: {e}"
        raise
    finally:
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

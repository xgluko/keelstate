#!/usr/bin/env python3
"""Round 11: two-process check of in-place restore vs witness enrollment on the pool gate (live ZFS)."""
import os, sys, time, tempfile, subprocess, multiprocessing as mp
sys.path.insert(0, "../lib")
from backends.zfs import SubprocessZfsRunner, ZfsStorageBackend, LocalZfsEpochAuthority, ZfsPitrBackend
from backends.zfs_gate import pool_gate

POOL = "ks_r11"

def storage(tmp):
    return ZfsStorageBackend(pool=POOL, parent_dataset="ks", mount_root=os.path.join(tmp, "m"), runner=SubprocessZfsRunner(use_sudo=True),
                             epoch_authority=LocalZfsEpochAuthority(os.path.join(tmp, "ep")), zfs_cfg={"encryption": {"enabled": False}})

def restore_proc(tmp, started, done, out):
    st = storage(tmp)
    p = ZfsPitrBackend(runner=st.runner, storage=st, epoch_authority=st.epoch_authority, dataset="d1", host_id="A")
    snap = p.snapshot(expected_epoch=1)
    started.set()
    inh = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            tgt = os.readlink("/proc/self/fd/" + fd)
        except OSError:
            continue
        if "keelstate-zfs" in tgt:
            inh.append((fd, tgt))
    out.put(("child_inherited_gate_fds", inh, "start_method", mp.get_start_method()))
    try:
        r = p.restore(snap["short_name"], promote=True, expected_epoch=1)
        out.put(("restore", r.get("mode")))
    except Exception as e:
        out.put(("restore_refused", type(e).__name__, str(e)[:120]))
    done.set()

def main():
    tmp = tempfile.mkdtemp(prefix="ks-r11-")
    subprocess.run(["sudo", "-n", "truncate", "-s", "300M", tmp + "/v.img"], check=True)
    subprocess.run(["sudo", "-n", "zpool", "create", "-f", "-O", "mountpoint=none", POOL, tmp + "/v.img"], check=True)
    subprocess.run(["sudo", "-n", "zfs", "create", "-o", "canmount=off", "-o", "mountpoint=none", POOL + "/ks"], check=True)
    try:
        st = storage(tmp)
        st.epoch_authority.promote_epoch("d1", "A")
        st.promote_mount("d1", "A", 1, "p1", None)
        started, done, out = mp.Event(), mp.Event(), mp.Queue()
        with pool_gate(POOL, st.runner):
            pr = mp.Process(target=restore_proc, args=(tmp, started, done, out))
            pr.start()
            started.wait(20)
            time.sleep(3)
            blocked = not done.is_set()
            # enrollment while restore is waiting for the gate
            subprocess.run(["sudo", "-n", "zfs", "set", "org.keelstate:witness=on", POOL], check=True)
        pr.join(60)
        res = out.get(timeout=5)
        if res[0] == "child_inherited_gate_fds":
            res = out.get(timeout=5)
        print("RESTORE_BLOCKED_WHILE_GATE_HELD", blocked)
        print("RESTORE_RESULT", res)
        print("TWO_PROCESS_RACE_OK", blocked and res[0] == "restore_refused")
    finally:
        subprocess.run(["sudo", "-n", "zpool", "destroy", "-f", POOL])

if __name__ == "__main__":
    main()

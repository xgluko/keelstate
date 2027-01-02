#!/usr/bin/env python3
"""Host-local gated executor (Round 8, fix #2).

Runs on the host that owns the pool, as root when ZFS needs sudo (the caller starts it via
`sudo -n`), so the zfs children are direct children and inherit the lock descriptor. It takes
the fixed pool lock, performs the witness grant check and the provenance check itself, then runs
the mutating zfs commands as children that inherit the lock file descriptor. The lock is
therefore held until the last zfs child exits, even if this helper or its caller dies.

If KS_ZFS_GATE_FD names an inherited descriptor of the pool lock already held by the calling
thread's gate, that descriptor is used instead of opening the lock again (no self-deadlock).

Modes: promote (default), recv (stream on stdin), cmds (plain gated zfs commands).
Request JSON (base64) in argv[1]. Response JSON on stdout; exit code 0 only on success.
"""
from __future__ import annotations

import fcntl
import json
import os
import stat
import subprocess
import sys

GATE_DIR = "/run/lock/keelstate-zfs"
_LOCK_FDS: list = []


def out(obj, code=None):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
    sys.exit((0 if obj.get("ok") else 1) if code is None else code)


def zfs(args, sudo=False, stdin_fd=None):
    argv = (["sudo", "-n"] if sudo else []) + ["zfs", *args]
    kw = {"stdin": stdin_fd} if stdin_fd is not None else {"stdin": subprocess.DEVNULL}
    return subprocess.run(argv, capture_output=True, pass_fds=tuple(_LOCK_FDS), **kw)


def prop(ds, name, sudo):
    r = zfs(["get", "-Hp", "-o", "value", name, ds], sudo)
    return r.stdout.decode().strip() if r.returncode == 0 else None


def read_witness(path, scope):
    p = os.path.join(path, f"{scope}.lease.json")
    try:
        with open(p) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def phase_of(rec):
    if rec.get("released") is True:
        return "released"
    return str(rec.get("phase") or "active")


def grant_ok(rec, host, epoch, promote_id, dataset):
    if rec is None:
        return False
    ph = phase_of(rec)
    ho = rec.get("handover") or {}
    ok = (rec.get("owner") == host and int(rec.get("epoch", -1)) == int(epoch)
          and rec.get("promote_id") == promote_id
          and (ph == "active" or (ph == "handover" and ho.get("stage") == "transferred" and ho.get("dst_host") == host)))
    members = rec.get("datasets")
    if ok and members is not None and dataset not in members:
        return False
    return ok


def binding_error(req, rec, sudo):
    """Round 10: central host -> (pool GUID, parent dataset) binding check for every RW activation."""
    host = req["host"]
    pools = (rec or {}).get("host_pools") or {}
    parents = (rec or {}).get("host_parents") or {}
    argv = (["sudo", "-n"] if sudo else []) + ["zpool", "get", "-Hp", "-o", "value", "guid", req["pool"]]
    r = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, pass_fds=tuple(_LOCK_FDS))
    guid = r.stdout.decode().strip()
    if r.returncode != 0 or not guid.isdigit():
        return f"Cannot read pool GUID of '{req['pool']}'; refusing RW (fail closed)"
    if pools.get(host) != guid:
        return f"Pool GUID {guid} is not bound to witness host '{host}' ({pools.get(host)}); refusing RW"
    parent = req["ds_path"].split("/")[:-1]
    parent = "/".join(parent[1:])
    if parents.get(host) != parent:
        return f"Parent dataset '{parent}' is not bound to witness host '{host}' ({parents.get(host)}); refusing RW"
    return None


def provenance_error(req, rec, sudo):
    ds = req["ds_path"]
    r = zfs(["list", "-H", "-o", "name", ds], sudo)
    if r.returncode != 0:
        return f"Dataset '{ds}' does not exist; refusing RW (fail closed)"
    if prop(ds, "receive_resume_token", sudo) not in ("", "-"):
        return f"Dataset '{ds}' has an incomplete receive; refusing RW"
    mounted, ro = prop(ds, "mounted", sudo), prop(ds, "readonly", sudo)
    lease = str(rec.get("lease_id"))
    if mounted == "yes" and ro == "off":
        if prop(ds, "org.keelstate:lease_id", sudo) == lease:
            return None
        return f"Dataset '{ds}' is writable under a different lease; refusing"
    if mounted != "no" or ro != "on":
        return f"Dataset '{ds}' is in an intermediate mount state; refusing RW"
    if prop(ds, "org.keelstate:lease_id", sudo) == lease:
        return None
    heads = rec.get("heads") or {}
    dataset = req["dataset"]
    prev = rec.get("prev_owner")
    if dataset not in heads and rec.get("bootstrap") is True:
        return None
    if dataset not in heads:
        return f"No witness provenance (heads) for '{dataset}'; refusing RW (fail closed)"
    if prop(ds, "written", sudo) not in ("0", "0B"):
        return f"Replica '{ds}' diverged from its head snapshot; refusing RW"
    lr = zfs(["list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", ds], sudo)
    rows = [l.split("\t") for l in lr.stdout.decode().splitlines() if "\t" in l]
    if lr.returncode != 0 or not rows or rows[-1][1].strip() != str(heads[dataset]):
        return f"Replica '{ds}' head does not match witness provenance {heads[dataset]}"
    return None


def recv_fd(sock_path):
    import array
    import socket
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(sock_path)
    msg, anc, _flags, _addr = s.recvmsg(16, socket.CMSG_LEN(4))
    s.close()
    if msg != b"FD":
        return None
    for level, typ, data in anc:
        if level == socket.SOL_SOCKET and typ == socket.SCM_RIGHTS:
            fds = array.array("i")
            fds.frombytes(data[:4])
            return fds[0]
    return None


def take_lock(pool, passed_fd=None):
    if passed_fd is not None:
        fd = passed_fd
        st = os.fstat(fd)
        want = os.stat(os.path.join(GATE_DIR, f"{pool}.lock"))
        if not stat.S_ISREG(st.st_mode) or (st.st_dev, st.st_ino) != (want.st_dev, want.st_ino):
            raise RuntimeError("KS_ZFS_GATE_FD does not refer to this pool's lock")
    else:
        st = os.stat(GATE_DIR)
        if st.st_uid != 0 or (st.st_mode & 0o022):
            raise RuntimeError(f"{GATE_DIR} must be root-owned and not group/world writable")
        lpath = os.path.join(GATE_DIR, f"{pool}.lock")
        try:
            fd = os.open(lpath, os.O_RDWR)
        except FileNotFoundError:
            if os.geteuid() != 0:
                subprocess.run(["sudo", "-n", "sh", "-c", f"touch {lpath} && chmod 666 {lpath}"],
                               capture_output=True, timeout=30)
                fd = os.open(lpath, os.O_RDWR)
            else:
                fd = os.open(lpath, os.O_RDWR | os.O_CREAT, 0o666)
                os.fchmod(fd, 0o666)
    os.set_inheritable(fd, True)
    _LOCK_FDS.append(fd)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def relay_read():
    line = sys.stdin.readline()
    if not line.strip():
        raise RuntimeError("witness relay closed; refusing (fail closed)")
    obj = json.loads(line)
    if not obj.get("ok"):
        raise RuntimeError(f"witness relay failed: {obj.get('error')}")
    return obj.get("record")


def main():
    import base64
    req = json.loads(base64.b64decode(sys.argv[1]).decode())
    passed = recv_fd(sys.argv[2]) if len(sys.argv) > 2 else None
    take_lock(req["pool"], passed)
    # Root helper runs zfs directly so children inherit the lock fd (sudo closes fds >= 3).
    sudo = bool(req.get("sudo")) and os.geteuid() != 0

    if req.get("mode") == "cmds":
        outputs = []
        for cmd in req["commands"]:
            r = zfs(cmd[1:] if cmd and cmd[0] == "zfs" else cmd, sudo)
            outputs.append({"rc": r.returncode, "stdout": r.stdout.decode(errors="replace"),
                            "stderr": r.stderr.decode(errors="replace")})
        return out({"ok": True, "outputs": outputs})

    if req.get("mode") == "recv":
        ds = req["ds_path"]
        if req.get("witness_file") and read_witness(req["witness_file"], req["scope"]) is None:
            return out({"ok": False, "error": "no witness record; refusing receive"})
        ex = zfs(["list", "-H", "-o", "name", ds], sudo)
        if ex.returncode == 0:
            r0 = zfs(["get", "-Hp", "-o", "value", "mounted,readonly", ds], sudo)
            vals = [v.strip() for v in r0.stdout.decode().splitlines()]
            if r0.returncode != 0 or len(vals) < 2:
                return out({"ok": False, "error": f"Cannot read mount state of '{ds}'; refusing receive (fail closed)"})
            if not (vals[0] == "no" and vals[1] == "on"):
                return out({"ok": False, "error": f"Refusing to receive into '{ds}': not an unmounted readonly standby"})
        elif "does not exist" not in ex.stderr.decode(errors="replace").lower():
            return out({"ok": False, "error": f"Cannot inspect '{ds}'; refusing receive (fail closed)"})
        argv = (["sudo", "-n"] if sudo else []) + list(req["recv_argv"])
        p = subprocess.run(argv, stdin=0, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, pass_fds=tuple(_LOCK_FDS))
        return out({"ok": p.returncode == 0, "error": p.stderr.decode(errors="replace"), "rc": p.returncode})

    relay = req.get("witness_mode") == "relay"
    if relay:
        # S3/remote witness: the controller reads the witness while this helper holds the pool lock.
        sys.stdout.write("KS_LOCKED\n")
        sys.stdout.flush()
        rec = relay_read()
    else:
        rec = read_witness(req["witness_file"], req["scope"]) if req.get("witness_file") else None
    if not grant_ok(rec, req["host"], req["epoch"], req["promote_id"], req["dataset"]):
        return out({"ok": False, "error": f"Witness does not grant RW on '{req['dataset']}' to {req['host']}; record={rec}"})
    err = binding_error(req, rec, sudo) or provenance_error(req, rec, sudo)
    if err:
        return out({"ok": False, "error": err})
    outputs = []
    for cmd in req["commands"]:
        r = zfs(cmd[1:] if cmd and cmd[0] == "zfs" else cmd, sudo)
        outputs.append({"rc": r.returncode, "stderr": r.stderr.decode(errors="replace")})
        if r.returncode != 0:
            zfs(["unmount", "-f", req["ds_path"]], sudo)
            zfs(["set", "readonly=on", req["ds_path"]], sudo)
            return out({"ok": False, "error": f"command failed: {cmd}: {r.stderr.decode(errors='replace')}", "outputs": outputs})
    if relay:
        sys.stdout.write("KS_POST\n")
        sys.stdout.flush()
        post = relay_read()
    else:
        post = read_witness(req["witness_file"], req["scope"])
    if not grant_ok(post, req["host"], req["epoch"], req["promote_id"], req["dataset"]):
        zfs(["unmount", "-f", req["ds_path"]], sudo)
        zfs(["set", "readonly=on", "org.keelstate:role=standby", req["ds_path"]], sudo)
        return out({"ok": False, "error": "Witness grant lost during activation; reverted"})
    zfs(["set", f"org.keelstate:lease_id={rec['lease_id']}", req["ds_path"]], sudo)
    return out({"ok": True, "outputs": outputs, "lease_id": rec.get("lease_id")})


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as e:  # fail closed
        out({"ok": False, "error": f"helper error: {e}"}, 1)

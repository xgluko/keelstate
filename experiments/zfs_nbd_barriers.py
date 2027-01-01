#!/usr/bin/env python3
"""Crash only our own temporary ZeroFS. Requires FUSE, sudo truncate and Keelstate-patched ZeroFS 2.3.7."""
import argparse
import os
import socket
import struct
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


def wait_for(proc, ready):
    for _ in range(600):
        if proc.poll() is not None:
            raise RuntimeError(f"{proc.args[1]} exited with {proc.returncode}")
        if ready():
            return
        time.sleep(0.1)
    raise TimeoutError(proc.args[1])


@contextmanager
def child(*args):
    # Only for the fresh file:// store. LocalFileSystem lacks conditional PUT.
    env = dict(os.environ, ZEROFS_SKIP_COMPAT_CHECK="1")
    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()


def create_export(binary, root):
    mount = root / "mnt"
    mount.mkdir()
    with child(binary, "mount", "--access", "root", f"unix:{root}/9p", mount) as proc:
        try:
            wait_for(proc, mount.is_mount)
            subprocess.run(["sudo", "-n", "truncate", "-s", "16M", mount / ".nbd/probe"], check=True)
        finally:
            if mount.is_mount():
                subprocess.run(["fusermount3", "-u", mount], check=True)


def connect(sock, path):
    sock.settimeout(60)
    sock.connect(str(path))

    def read(n):
        data = sock.recv(n, socket.MSG_WAITALL)
        if len(data) != n:
            raise EOFError("short NBD reply")
        return data

    magic, opts, flags = struct.unpack(">8sQH", read(18))
    if magic != b"NBDMAGIC" or opts != 0x49484156454F5054 or flags & 3 != 3:
        raise RuntimeError("expected fixed newstyle with NO_ZEROES")
    sock.sendall(struct.pack(">IQII", 3, opts, 1, 5) + b"probe")
    size, flags = struct.unpack(">QH", read(10))
    if size != 1 << 24 or flags & 12 != 12:
        raise RuntimeError("expected scratch export with FLUSH and FUA")

    def request(cmd, block=0, data=b"", fua=False):
        length = 0 if cmd == 3 else 4096
        sock.sendall(struct.pack(">IHHQQI", 0x25609513, int(fua), cmd, block,
                                 block * 4096, length) + data)
        if struct.unpack(">IIQ", read(16)) != (0x67446698, 0, block):
            raise RuntimeError(f"NBD request failed for block {block}")
        if cmd == 0:
            return read(length)
    return request


def trial(binary, root, sync, fua):
    root.mkdir()
    (root / "store").mkdir()
    blocks = [os.urandom(4096) for _ in range(2)]
    for boot in range(2):
        config = root / "config.toml"
        config.write_text(f"""
[cache]
dir = "{root}/cache{boot}"
disk_size_gb = 1.0
memory_size_gb = 0.25
[storage]
url = "{(root / 'store').as_uri()}"
encryption_password = "throwaway-local-test-only"
[servers.ninep]
unix_socket = "{root}/9p"
[servers.nbd]
unix_socket = "{root}/nbd{boot}"
[filesystem]
ignore_fsync = false
[lsm]
sync_writes = {str(sync).lower()}
[telemetry]
enabled = false
""")
        path = root / f"nbd{boot}"
        with child(binary, "run", "-c", config) as proc, socket.socket(socket.AF_UNIX) as sock:
            wait_for(proc, path.is_socket)
            if boot == 0:
                create_export(binary, root)
                request = connect(sock, path)
                request(1, 0, blocks[0], fua=fua)
                if not fua:
                    request(3)
                request(1, 1, blocks[1])
                proc.kill()
            else:
                request = connect(sock, path)
                matches = [request(0, i) == b for i, b in enumerate(blocks)]
                barrier = "FUA" if fua else "FLUSH"
                print(f"sync_writes={sync} {barrier}/plain matches={matches}")
                if not matches[0] or (sync and not matches[1]):
                    raise RuntimeError("lost a required durable write")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zerofs", default="zerofs")
    parser.add_argument("--allow-sudo-truncate", action="store_true",
                        help="allow sudo -n truncate on the disposable FUSE export")
    args = parser.parse_args()
    if not args.allow_sudo_truncate:
        parser.error("creating .nbd/probe requires --allow-sudo-truncate")
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        for enabled in (False, True):
            for fua in (False, True):
                trial(args.zerofs, Path(tmp) / f"{enabled}-{fua}", enabled, fua)

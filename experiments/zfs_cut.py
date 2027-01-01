"""Disposable single-connection NBD crash recorder. Run on the box only."""
import hashlib
import os
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path
from struct import pack, unpack

from zfs_nbd_barriers import child, wait_for

SIZE = 256 << 20
OPT = 0x49484156454F5054
FLAGS = 1 | 4 | 8


def read(s, n):
    data = bytearray()
    while len(data) < n:
        chunk = s.recv(n-len(data))
        if not chunk:
            raise EOFError("backend" if s.family == socket.AF_UNIX else "client")
        data.extend(chunk)
    return data


def frontend(s):
    s.sendall(pack(">8sQH", b"NBDMAGIC", OPT, 3))
    flags, = unpack(">I", read(s, 4))
    while True:
        magic, opt, n = unpack(">QII", read(s, 16))
        assert magic == OPT and n < 65536
        read(s, n)
        info = pack(">QH", SIZE, FLAGS)
        if opt == 1:
            s.sendall(info + (b"" if flags & 2 else bytes(124)))
            return
        header = pack(">QI", 0x3e889045565a9, opt)
        if opt == 7:
            s.sendall(header + pack(">IIH", 3, 12, 0) + info + header + pack(">II", 1, 0))
            return
        s.sendall(header + pack(">II", 0x80000001, 0))


def backend(s, path):
    s.settimeout(90)
    s.connect(str(path))
    assert read(s, 18) == pack(">8sQH", b"NBDMAGIC", OPT, 3)
    s.sendall(pack(">IQII", 3, OPT, 1, 5) + b"probe")
    size, flags = unpack(">QH", read(s, 10))
    assert size == SIZE and flags & FLAGS == FLAGS


def serve(root, mode, boot, proc, server, b, blocks, trace):
    if boot:
        bad = []
        for off, (digest, seq) in sorted(blocks.items()):
            b.sendall(pack(">IHHQQI", 0x25609513, 0, 0, seq, off, 4096))
            assert read(b, 16) == pack(">IIQ", 0x67446698, 0, seq)
            got = hashlib.sha256(read(b, 4096)).hexdigest()
            print("READBACK", seq, off, got, file=trace)
            if got != digest:
                bad.append((off, seq))
        print("checked", len(blocks), "mismatch", len(bad), bad[:10], flush=True)
    (root / ("ready" + str(boot))).touch()
    while not (root / "done").exists():
        try:
            s, _ = server.accept()
        except TimeoutError:
            continue
        with s:
            try:
                frontend(s)
                armed = 0
                seq = 0
                while True:
                    magic, flags, cmd, handle, off, n = unpack(">IHHQQI", read(s, 28))
                    if cmd == 2:
                        break
                    assert magic == 0x25609513 and cmd in (0, 1, 3) and n <= 32 << 20
                    data = read(s, n) if cmd == 1 else b""
                    if cmd == 1 and mode == "fua":
                        flags |= 1
                    seq += 1
                    b.sendall(pack(">IHHQQI", magic, flags, cmd, handle, off, n) + data)
                    if not boot and cmd == 1 and (root / "arm").exists():
                        armed += 1
                        if armed == 7:
                            proc.kill()
                            print("CUT", seq, off, n, file=trace)
                            print("cut", seq, off, n, flush=True)
                            return
                    reply = read(b, 16)
                    assert reply == pack(">IIQ", 0x67446698, 0, handle)
                    s.sendall(reply + (read(b, n) if cmd == 0 else b""))
                    if cmd == 1:
                        assert off % 4096 == n % 4096 == 0
                        for i in range(0, n, 4096):
                            digest = hashlib.sha256(data[i:i+4096]).hexdigest()
                            blocks[off+i] = digest, seq
                            print("ACK", seq, flags, off+i, digest, file=trace)
                    elif cmd == 3:
                        print("FLUSH", seq, file=trace)
            except (EOFError, ConnectionError) as err:
                print("disconnect", repr(err), flush=True)
                if proc.poll() is not None:
                    raise


def run(root, mode):
    binary = os.environ["ZEROFS"]
    blocks = {}
    (root / "store").mkdir()
    with (root / "disk").open("wb") as disk:
        disk.truncate(SIZE)
    for boot in range(2):
        path = root / f"sock{boot}"
        cfg = root / "scratch.toml"
        cfg.write_text(f"""
[cache]
dir = "{root}/cache{boot}"
disk_size_gb = 1.0
memory_size_gb = 0.25
[storage]
url = "{(root / 'store').as_uri()}"
encryption_password = "disposable-local-only"
[servers.ninep]
unix_socket = "{root}/nine{boot}"
[servers.nbd]
unix_socket = "{path}"
[filesystem]
ignore_fsync = false
[lsm]
sync_writes = {str(mode == 'sync').lower()}
[telemetry]
enabled = false
""")
        args = [binary, "run", "-c", cfg]
        if mode == "file":
            args = [os.getenv("KIT", "nbdkit"), "-f", "-U", path,
                    os.getenv("PLUGIN", "file"), root / "disk"]
        with child(*args) as proc, socket.socket(socket.AF_UNIX) as b:
            wait_for(proc, path.is_socket)
            subprocess.run(["shred", "-u", cfg], check=True)
            if mode != "file" and not boot:
                mount = root / "mnt"
                mount.mkdir()
                with child(binary, "mount", "--access", "root", f"unix:{root}/nine0", mount) as m:
                    wait_for(m, mount.is_mount)
                    try:
                        subprocess.run(["sudo", "-n", "truncate", "-s", str(SIZE),
                                        mount / ".nbd/probe"], check=True)
                    finally:
                        subprocess.run(["fusermount3", "-u", mount], check=True)
            backend(b, path)
            with socket.create_server(("127.0.0.1", int(os.getenv("PORT", "19861")))) as server, (root / f"trace{boot}").open("w") as trace:
                server.settimeout(.2)
                serve(root, mode, boot, proc, server, b, blocks, trace)
        if not boot:
            time.sleep(1)


if __name__ == "__main__":
    os.umask(0o077)
    directory = Path(sys.argv[1]).resolve()
    try:
        run(directory, sys.argv[2])
    finally:
        if (directory / "scratch.toml").exists():
            subprocess.run(["shred", "-u", directory / "scratch.toml"], check=True)

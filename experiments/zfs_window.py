"""VM-only sparse overlay. Local setup and validation, remote fault window."""
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from struct import pack, unpack

from zfs_cut import FLAGS, OPT, SIZE, frontend, read


def remote(port):
    for _ in range(120):
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=15)
            assert read(s, 18) == pack(">8sQH", b"NBDMAGIC", OPT, 3)
            s.sendall(pack(">IQII", 3, OPT, 1, 5) + b"probe")
            assert read(s, 10) == pack(">QH", SIZE, FLAGS)
            return s
        except (OSError, EOFError):
            time.sleep(.25)
    raise TimeoutError(port)


def serve(server, image, armed, port, stop):
    ranges = []
    upstream = None
    recovered = False
    server.settimeout(.2)
    while not stop.is_set():
        try:
            s, _ = server.accept()
        except TimeoutError:
            continue
        with s:
            frontend(s)
            while True:
                try:
                    header = read(s, 28)
                except EOFError:
                    break
                magic, flags, cmd, handle, off, n = unpack(">IHHQQI", header)
                if cmd == 2:
                    break
                assert magic == 0x25609513 and cmd in (0, 1, 3) and off+n <= SIZE
                data = read(s, n) if cmd == 1 else b""
                ack = pack(">IIQ", 0x67446698, 0, handle)
                if armed.is_set() and not recovered and cmd in (1, 3):
                    if upstream is None:
                        upstream = remote(port)
                    if cmd == 1:
                        ranges.append((off, n))
                    upstream.sendall(header + data)
                    try:
                        assert read(upstream, 16) == ack
                    except (EOFError, ConnectionError):
                        s.close()
                        upstream.close()
                        print("cut ranges", ranges, flush=True)
                        # An interrupted, previously unwritten range can read as zeros.
                        assert not any(image[off:off+n]), "ambiguous nonzero base"
                        with remote(port) as restarted:
                            for i, (start, length) in enumerate(ranges):
                                restarted.sendall(pack(">IHHQQI", magic, 0, 0, i, start, length))
                                assert read(restarted, 16) == pack(">IIQ", 0x67446698, 0, i)
                                image[start:start+length] = read(restarted, length)
                        recovered = True
                        armed.clear()
                        break
                if cmd == 1:
                    image[off:off+n] = data
                s.sendall(ack + (image[off:off+n] if cmd == 0 else b""))


def trial(index, policy):
    def vm(action, wait=True):
        p = subprocess.Popen(["bash", "/tmp/cut.sh", action, policy, str(index)])
        if wait and p.wait():
            raise RuntimeError(action)
        return p

    armed = threading.Event()
    stop = threading.Event()
    with socket.create_server(("127.0.0.1", 20861+index)) as server:
        worker = threading.Thread(target=serve, daemon=True,
                                  args=(server, bytearray(SIZE), armed, 19861+index, stop))
        worker.start()
        vm("start")
        armed.set()
        writer = vm("write", False)
        while armed.is_set():
            if not worker.is_alive() or writer.poll() is not None:
                raise RuntimeError("incomplete window")
            time.sleep(.1)
        vm("recover")
        print("writer exit", writer.wait(), flush=True)
        vm("check")
        stop.set()
        worker.join()


if __name__ == "__main__":
    trial(int(sys.argv[1]), sys.argv[2])

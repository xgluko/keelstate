"""In-process local HTTP S3 CAS server shared by unit and live ZFS tests.

Kept separate from test_zfs_lease_unit so live tests can reuse it without importing that module,
which installs the private hermetic pool gate (live tests must use the system gate that the
root gated helper checks).
"""
from __future__ import annotations

import hashlib
import http.server
import threading
from typing import Dict, Tuple


class LocalS3CasServer:
    """In-process local HTTP S3 server implementing real If-None-Match / If-Match CAS (zero external calls)."""

    def __init__(self) -> None:
        self.objects: Dict[str, Tuple[bytes, str]] = {}
        self.lock = threading.Lock()
        self.partitioned = False
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def do_GET(self):
                if parent.partitioned:
                    self.send_response(503)
                    self.end_headers()
                    return
                with parent.lock:
                    item = parent.objects.get(self.path)
                if item is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                body, etag = item
                self.send_response(200)
                self.send_header("ETag", f'"{etag}"')
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_PUT(self):
                if parent.partitioned:
                    self.send_response(503)
                    self.end_headers()
                    return
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                if_none_match = self.headers.get("If-None-Match")
                if_match = self.headers.get("If-Match")
                with parent.lock:
                    cur = parent.objects.get(self.path)
                    if if_none_match == "*" and cur is not None:
                        self.send_response(412)
                        self.end_headers()
                        return
                    if if_match is not None:
                        want = if_match.strip('"')
                        if cur is None or cur[1] != want:
                            self.send_response(412)
                            self.end_headers()
                            return
                    etag = hashlib.md5(body).hexdigest()
                    parent.objects[self.path] = (body, etag)
                self.send_response(200)
                self.send_header("ETag", f'"{etag}"')
                self.end_headers()

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

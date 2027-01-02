#!/usr/bin/env python3
"""
Cross-host S3 epoch / ownership store for Keelstate (bot-ws / grailctl).
Stdlib-only AWS SigV4 client using conditional PUTs (If-None-Match / If-Match).
Stores ownership records OUTSIDE the ZeroFS prefix at:
  <base_prefix>/_grail_meta/<dataset>/owner.json
And optional monthly fleet usage snapshots at:
  <base_prefix>/_grail_meta/_usage/<YYYY-MM>/<host_id>.json
Never logs or prints credentials.
"""
from bot_ws_lib import WorkspaceBinding, bounded_mutex
import datetime
import hashlib
import hmac
import json
import os
import re
import sys
import threading
import time
import urllib
from typing import Any, Dict, List, Optional, Tuple

# Keep HTTP/TLS imports off local commands.
_ORIG_URLOPEN = getattr(getattr(urllib, "request", None), "urlopen", None)


def _use_urlopen() -> bool:
    if any(os.environ.get(k) for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY")):
        return True
    if not hasattr(urllib, "request"):
        return False
    if getattr(urllib.request, "_opener", None) is not None:
        return True
    opener = urllib.request.urlopen
    if _ORIG_URLOPEN is not None:
        return opener is not _ORIG_URLOPEN
    # urllib.request was imported later, possibly by a caller installing a hook.
    return getattr(opener, "__globals__", None) is not vars(urllib.request)


try:
    import r2_usage
except ImportError:
    r2_usage = None


class S3EpochError(Exception):
    """Base error with grailctl exit_code mapping."""
    exit_code: int = 5


class S3UsageError(S3EpochError):
    """Required usage accounting failed before sending the request."""
    exit_code = 7


class S3ConfigError(S3EpochError):
    exit_code = 2


class S3AuthError(S3EpochError):
    exit_code = 3


class EpochConflictError(S3EpochError):
    exit_code = 4


class _StaleFlushEtag(Exception):
    """Internal: a flush If-Match lost to a non-fencing owner-record change."""

    def __init__(self, status: int) -> None:
        super().__init__(status)
        self.status = status


class S3RemoteTimeoutError(S3EpochError):
    exit_code = 5


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


def parse_s3_url(s3_url: str) -> Tuple[str, str]:
    """Parse 's3://bucket/optional/prefix' -> (bucket, prefix_without_leading_or_trailing_slash)."""
    if not s3_url or not s3_url.startswith("s3://"):
        raise S3ConfigError(f"Invalid s3_url (must start with s3://): {s3_url!r}")
    rest = s3_url[5:].strip("/")
    if not rest:
        raise S3ConfigError(f"Missing bucket in s3_url: {s3_url!r}")
    parts = rest.split("/", 1)
    bucket = parts[0]
    prefix = parts[1].strip("/") if len(parts) > 1 else ""
    return bucket, prefix


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


class CapTracker:
    """Thread-safe shared request and byte cap tracker across multiple S3Client instances."""

    def __init__(self, max_requests: Optional[int] = None, max_bytes: Optional[int] = None) -> None:
        self.max_requests = max_requests
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self.request_count = 0
        self.bytes_transferred = 0
        self._read_reserved = 0

    def reserve(self, body_len: int) -> None:
        with bounded_mutex(self._lock, timeout=0.25):
            if self.max_requests is not None and self.request_count >= self.max_requests:
                raise S3RemoteTimeoutError(f"S3 request cap exceeded ({self.max_requests})")
            if self.max_bytes is not None and (self.bytes_transferred + body_len) > self.max_bytes:
                raise S3RemoteTimeoutError(f"S3 byte cap exceeded ({self.max_bytes})")
            self.request_count += 1
            self.bytes_transferred += body_len

    def remaining_bytes(self) -> Optional[int]:
        with bounded_mutex(self._lock, timeout=0.25):
            if self.max_bytes is None:
                return None
            return max(0, self.max_bytes - self.bytes_transferred - self._read_reserved)

    def claim_read_budget(self) -> Optional[int]:
        """Reserve the currently unreserved byte budget for one in-flight response read.

        Concurrent readers sharing this tracker cannot each consume the same remaining
        budget. Returns None when no byte cap is configured.
        """
        with bounded_mutex(self._lock, timeout=0.25):
            if self.max_bytes is None:
                return None
            claim = max(0, self.max_bytes - self.bytes_transferred - self._read_reserved)
            self._read_reserved += claim
            return claim

    def finish_read(self, claim: Optional[int], n: int) -> bool:
        """Release a read claim and charge the n bytes actually consumed. Returns True if over cap."""
        with bounded_mutex(self._lock, timeout=0.25):
            if claim is not None:
                self._read_reserved -= claim
            self.bytes_transferred += n
            return self.max_bytes is not None and self.bytes_transferred > self.max_bytes

    def add_response_bytes(self, n: int) -> None:
        if self.finish_read(None, n):
            raise S3RemoteTimeoutError(f"S3 byte cap exceeded ({self.max_bytes})")


class S3Client:
    """Minimal path-style SigV4 S3 client with optional request/byte caps."""

    def __init__(
        self,
        endpoint: str,
        bucket: str,
        access_key: str,
        secret_key: str,
        region: str = "auto",
        timeout: float = 20.0,
        max_requests: Optional[int] = None,
        max_bytes: Optional[int] = None,
        cap_tracker: Optional[CapTracker] = None,
        usage_registry_dir: Optional[str] = None,
        usage_dataset: Optional[str] = None,
        max_get_attempts: int = 3,
        write_binding: Optional[WorkspaceBinding] = None,
        allow_ring_repair: bool = False,
    ) -> None:
        if not endpoint:
            raise S3ConfigError("S3 endpoint is required for S3Client")
        if not access_key or not secret_key:
            raise S3AuthError("Missing S3 access_key or secret_key")
        self._connection_lock = threading.Lock()
        self._connection = None
        self._origin = None
        self.endpoint = endpoint.rstrip("/")
        self.bucket = bucket
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region or "auto"
        self.timeout = timeout
        self.cap_tracker = cap_tracker or CapTracker(max_requests=max_requests, max_bytes=max_bytes)
        self.max_requests = self.cap_tracker.max_requests
        self.max_bytes = self.cap_tracker.max_bytes
        self.usage_registry_dir = usage_registry_dir
        self.usage_dataset = usage_dataset
        self.write_binding = write_binding
        self.allow_ring_repair = allow_ring_repair
        self.max_get_attempts = max(1, int(max_get_attempts))

    @property
    def request_count(self) -> int:
        return self.cap_tracker.request_count

    @property
    def bytes_transferred(self) -> int:
        return self.cap_tracker.bytes_transferred

    def close(self) -> None:
        with self._connection_lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def __del__(self):
        conn = getattr(self, "_connection", None)
        if conn is not None:
            conn.close()

    def _read_error(self, resp):
        try:
            data = self._read_capped(resp, limit=512, check_length=False)
        except Exception:
            data = b""
        return resp.code, resp.headers.get("ETag"), data

    def _request_once(self, endpoint, target, method, body, headers, timeout, follow_redirects=True):
        import http.client

        if _use_urlopen() or endpoint.scheme not in ("http", "https"):
            import urllib.request

            url = f"{endpoint.scheme}://{endpoint.netloc}{target}"
            req = urllib.request.Request(url, data=body, method=method, headers=headers)
            open_request = urllib.request.urlopen
            if not follow_redirects:
                class NoRedirect(urllib.request.HTTPRedirectHandler):
                    def redirect_request(self, *args, **kwargs):
                        return None

                open_request = urllib.request.build_opener(NoRedirect).open
            try:
                with open_request(req, timeout=timeout) as resp:
                    data = self._read_capped(resp, check_length=(method != "HEAD"))
                    return resp.status, resp.headers.get("ETag"), data
            except urllib.error.HTTPError as exc:
                with exc:
                    return self._read_error(exc)

        # A pooled socket must remain exclusive through the body read. If
        # another thread owns it, use a temporary connection rather than wait.
        origin = (endpoint.scheme, endpoint.netloc)
        owns_pool = self._connection_lock.acquire(blocking=False)
        conn = None
        try:
            cls = http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection
            if owns_pool:
                conn = self._connection
                if conn is None or self._origin != origin:
                    if conn is not None:
                        conn.close()
                    conn = cls(endpoint.netloc, timeout=timeout)
                    self._connection = conn
                    self._origin = origin
            else:
                conn = cls(endpoint.netloc, timeout=timeout)
            try:
                conn.timeout = timeout
                if conn.sock is not None:
                    conn.sock.settimeout(timeout)
                conn.request(method, target, body, headers)
                with conn.getresponse() as resp:
                    if not 200 <= resp.status < 300:
                        # Error bodies can exceed the diagnostic read limit.
                        result = self._read_error(resp)
                        if owns_pool:
                            self._connection = None
                            conn.close()
                        return result
                    data = self._read_capped(resp, check_length=(method != "HEAD"))
                    return resp.status, resp.headers.get("ETag"), data
            except BaseException:
                if owns_pool:
                    self._connection = None
                    conn.close()
                raise
        finally:
            if owns_pool:
                self._connection_lock.release()
            elif conn is not None:
                conn.close()

    def request(
        self,
        method: str,
        key: str = "",
        body: bytes = b"",
        query: Optional[Dict[str, str]] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
        require_usage: bool = False,
        class_a_limits: Optional[Tuple[int, int]] = None,
        follow_redirects: bool = True,
    ) -> Tuple[int, Optional[str], bytes]:
        import http.client

        from urllib.parse import quote, urlsplit
        u = urlsplit(self.endpoint)
        host = u.netloc
        path = f"/{self.bucket}" + (f"/{key.lstrip('/')}" if key else "")
        canon_uri = quote(u.path.rstrip("/") + path, safe="/-_.~")

        qitems = sorted((query or {}).items())
        canon_query = "&".join(
            f"{quote(str(k), safe='-_.~')}={quote(str(v), safe='-_.~')}" for k, v in qitems
        )

        now = datetime.datetime.now(datetime.timezone.utc)
        amzdate = now.strftime("%Y%m%dT%H%M%SZ")
        datestamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        headers: Dict[str, str] = {
            "host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amzdate,
        }
        for k, v in (extra_headers or {}).items():
            headers[k.lower()] = v

        signed = ";".join(sorted(headers))
        canon_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
        creq = "\n".join([method, canon_uri, canon_query, canon_headers, signed, payload_hash])
        scope = f"{datestamp}/{self.region}/s3/aws4_request"
        sts = "\n".join([
            "AWS4-HMAC-SHA256",
            amzdate,
            scope,
            hashlib.sha256(creq.encode("utf-8")).hexdigest(),
        ])
        k_date = _hmac_sha256(("AWS4" + self.secret_key).encode("utf-8"), datestamp)
        k_region = _hmac_sha256(k_date, self.region)
        k_service = _hmac_sha256(k_region, "s3")
        k_signing = _hmac_sha256(k_service, "aws4_request")
        sig = hmac.new(k_signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()
        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
            f"SignedHeaders={signed}, Signature={sig}"
        )

        target = canon_uri + (f"?{canon_query}" if canon_query else "")
        payload = body if method in ("PUT", "POST") else None
        req_timeout = self.timeout if timeout_override is None else max(0.2, float(timeout_override))
        if max_attempts_override is not None:
            max_attempts = max(1, int(max_attempts_override))
        else:
            max_attempts = self.max_get_attempts if method in ("GET", "HEAD") else 1
        last_err: Optional[Exception] = None
        for attempt in range(max_attempts):
            self.cap_tracker.reserve(len(body))
            if r2_usage is not None and self.usage_registry_dir and self.usage_dataset:
                try:
                    r2_cls, sub_op = r2_usage.classify_http_op(method, key=key, query=query)
                    deltas = {r2_cls: 1}
                    if sub_op in ("put", "list", "multipart"):
                        deltas[sub_op] = 1
                    if class_a_limits is None:
                        r2_usage.record_ops(self.usage_registry_dir, self.usage_dataset, deltas)
                    else:
                        r2_usage.record_ops(self.usage_registry_dir, self.usage_dataset, deltas,
                                            class_a_limits=class_a_limits)
                except r2_usage.ClassALimitReached:
                    raise
                except Exception as exc:
                    if require_usage or class_a_limits is not None:
                        raise S3UsageError("R2 usage could not be recorded") from exc
                    # record_ops handles lock contention via the local spill first.
                    try:
                        print(f"WARNING: R2 usage accounting failed: {exc}", file=sys.stderr)
                    except (OSError, ValueError):
                        pass  # stderr may also be unavailable
            elif require_usage or class_a_limits is not None:
                raise S3UsageError("R2 usage accounting is unavailable")
            if self.write_binding is not None and method.upper() not in ("GET", "HEAD"):
                self.write_binding.check_write(self.endpoint, self.bucket, key,
                                               allow_ring_repair=self.allow_ring_repair)
            try:
                result = self._request_once(u, target, method, payload, headers, req_timeout, follow_redirects)
                if result[0] in (500, 502, 503, 504) and attempt + 1 < max_attempts:
                    time.sleep(0.25 * (3 ** attempt))
                    continue
                return result
            except (http.client.HTTPException, OSError) as e:
                last_err = e
                if attempt + 1 < max_attempts:
                    time.sleep(0.25 * (3 ** attempt))
                    continue
                raise S3RemoteTimeoutError(f"S3 network/timeout error on {method} {path}: {e}") from e
        raise S3RemoteTimeoutError(f"S3 network/timeout error on {method} {path}: {last_err}")

    def _read_capped(self, resp: Any, limit: Optional[int] = None, check_length: bool = True) -> bytes:
        """Read a response body within the byte cap and detect prematurely closed bodies.

        http.client's read(amt) can return a short body without raising IncompleteRead when the
        connection closes early, so the received length is compared with Content-Length.
        Consumed bytes are charged to the cap tracker even when the cap is exceeded.
        """
        import http.client

        claim = self.cap_tracker.claim_read_budget()
        chunks: List[bytes] = []
        got = 0
        allowed: Optional[int] = None
        if claim is not None:
            allowed = claim + 1  # one extra byte detects an oversized body
        if limit is not None:
            allowed = limit if allowed is None else min(allowed, limit)
        try:
            if allowed is None:
                chunks.append(resp.read())
            else:
                while got < allowed:
                    chunk = resp.read(min(65536, allowed - got))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    got += len(chunk)
        except BaseException as exc:
            # IncompleteRead can carry bytes that read() never returned.
            partial = exc.partial if isinstance(exc, http.client.IncompleteRead) else b""
            self.cap_tracker.finish_read(claim, sum(len(c) for c in chunks) + len(partial))
            raise
        data = b"".join(chunks)
        over = self.cap_tracker.finish_read(claim, len(data))
        if check_length:
            raw_len = None
            try:
                raw_len = resp.headers.get("Content-Length")
            except Exception:
                raw_len = None
            if raw_len is not None:
                try:
                    expected = int(raw_len)
                except (TypeError, ValueError):
                    expected = None
                stopped_at_limit = allowed is not None and len(data) >= allowed
                if expected is not None and len(data) < expected and not stopped_at_limit:
                    raise http.client.IncompleteRead(data, expected - len(data))
        if over or (claim is not None and len(data) > claim):
            raise S3RemoteTimeoutError(f"S3 byte cap exceeded ({self.cap_tracker.max_bytes})")
        return data

    def check_bucket_access(self, prefix: Optional[str] = None) -> bool:
        """Verify bucket exists and credentials can list (ListObjectsV2 max-keys=1, optionally scoped to prefix)."""
        q: Dict[str, str] = {"list-type": "2", "max-keys": "1"}
        if prefix:
            q["prefix"] = prefix.strip("/") + "/"
        st, _, body = self.request("GET", "", query=q)
        if 200 <= st < 300:
            return True
        if st in (401, 403):
            raise S3AuthError(f"S3 access denied (HTTP {st}) on bucket '{self.bucket}'")
        if st == 404:
            raise S3AuthError(f"S3 bucket '{self.bucket}' not found (HTTP 404)")
        raise S3RemoteTimeoutError(f"S3 bucket check failed (HTTP {st}): {body.decode(errors='replace')[:200]}")

    def list_keys(self, prefix: str, max_keys: int = 100) -> List[str]:
        """List object keys under prefix via paginated ListObjectsV2.

        If max_keys > 0, returns at most max_keys keys (following continuation tokens
        across pages if needed). If max_keys <= 0, returns all keys under prefix.
        """
        import xml.etree.ElementTree as ET

        keys: List[str] = []
        token: Optional[str] = None
        seen_tokens = set()
        page_limit = 1000 if max_keys <= 0 else min(1000, max_keys)
        while True:
            q: Dict[str, str] = {"list-type": "2", "prefix": prefix.lstrip("/"), "max-keys": str(page_limit)}
            if token:
                q["continuation-token"] = token
            st, _, body = self.request("GET", "", query=q)
            if not (200 <= st < 300):
                raise S3RemoteTimeoutError(f"S3 list_keys failed (HTTP {st}): {body.decode(errors='replace')[:200]}")
            truncated = False
            next_token: Optional[str] = None
            try:
                root = ET.fromstring(body)
                for elem in root.iter():
                    tag = elem.tag.rsplit("}", 1)[-1]
                    if tag == "Key" and elem.text:
                        keys.append(elem.text)
                        if max_keys > 0 and len(keys) >= max_keys:
                            return keys[:max_keys]
                    elif tag == "IsTruncated" and elem.text:
                        truncated = elem.text.strip().lower() == "true"
                    elif tag == "NextContinuationToken" and elem.text:
                        next_token = elem.text.strip()
            except Exception as e:
                raise S3RemoteTimeoutError(f"Failed to parse ListObjectsV2 XML: {e}") from e
            if not truncated:
                return keys
            if not next_token or next_token in seen_tokens:
                raise S3RemoteTimeoutError("ListObjectsV2 pagination did not advance")
            seen_tokens.add(next_token)
            token = next_token


_RESERVED_OWNER_FIELDS = frozenset({
    "schema_version", "dataset", "epoch", "owner", "prev_owner",
    "generation", "promote_id", "promoted_at", "flushed_at", "flush_id",
})


class EpochStore:
    """Cross-host writer epoch & ownership record stored in S3 outside ZeroFS prefixes."""

    def __init__(self, client: S3Client, base_prefix: str = "") -> None:
        self.client = client
        self.last_replaced_rec: Optional[Dict[str, Any]] = None
        self.base_prefix = base_prefix.strip("/")

    def compat_probe_key(self, token: str) -> str:
        sub = f"_grail_meta/_compat_probe_{token}"
        return f"{self.base_prefix}/{sub}" if self.base_prefix else sub

    def verify_cas_support(self) -> Dict[str, Any]:
        """Verify S3 provider honors both If-None-Match: * and If-Match: <etag> (fail-closed).
        Used as an orchestrator gate before enabling ZEROFS_SKIP_COMPAT_CHECK=1.
        """
        import uuid
        token = uuid.uuid4().hex
        key = self.compat_probe_key(token)
        try:
            st1, etag1, body1 = self.client.request(
                "PUT", key, body=b"grail-cas-v1",
                extra_headers={"If-None-Match": "*", "Content-Type": "application/octet-stream"},
            )
            if st1 not in (200, 201) or not etag1:
                raise S3ConfigError(f"CAS probe Create failed: status={st1} etag={etag1!r} body={body1[:120]!r}")

            st2, _, body2 = self.client.request(
                "PUT", key, body=b"grail-cas-dup",
                extra_headers={"If-None-Match": "*", "Content-Type": "application/octet-stream"},
            )
            if st2 not in (304, 412):
                raise S3ConfigError(f"CAS probe If-None-Match did not reject overwrite: status={st2} body={body2[:120]!r}")

            st3, etag2, body3 = self.client.request(
                "PUT", key, body=b"grail-cas-v2",
                extra_headers={"If-Match": etag1, "Content-Type": "application/octet-stream"},
            )
            if st3 not in (200, 201):
                raise S3ConfigError(f"CAS probe If-Match valid update failed: status={st3} body={body3[:120]!r}")

            st4, _, body4 = self.client.request(
                "PUT", key, body=b"grail-cas-stale",
                extra_headers={"If-Match": etag1, "Content-Type": "application/octet-stream"},
            )
            if st4 != 412:
                raise S3ConfigError(f"CAS probe If-Match stale update not rejected: status={st4} body={body4[:120]!r}")

            return {"ok": True, "endpoint": self.client.endpoint.rstrip("/"), "bucket": self.client.bucket, "verified_at": _now_iso()}
        finally:
            try:
                self.client.request("DELETE", key)
            except Exception:
                pass

    @staticmethod
    def _validate_segment(name: str, label: str) -> str:
        if not isinstance(name, str) or not name or name in (".", ".."):
            raise S3ConfigError(f"Invalid {label}: {name!r}")
        # Same single-path-component policy as pitr_lib.validate_dataset_id: any character
        # except '/', '\\', NUL and control characters; '.' and '..' are rejected above.
        if len(name) > 255 or "/" in name or "\\" in name or any(ord(c) < 32 or ord(c) == 127 for c in name):
            raise S3ConfigError(f"Invalid {label} (must be one path component, max 255 chars): {name!r}")
        return name

    def owner_key(self, dataset: str) -> str:
        ds = self._validate_segment(dataset, "dataset")
        if self.base_prefix:
            return f"{self.base_prefix}/_grail_meta/{ds}/owner.json"
        return f"_grail_meta/{ds}/owner.json"

    def usage_prefix(self, month: str) -> str:
        m = self._validate_segment(month, "month")
        if self.base_prefix:
            return f"{self.base_prefix}/_grail_meta/_usage/{m}/"
        return f"_grail_meta/_usage/{m}/"

    def usage_key(self, month: str, host_id: str) -> str:
        safe_host = "".join(c if c.isalnum() or c in "._-" else "_" for c in host_id)
        return f"{self.usage_prefix(month)}{safe_host}.json"

    def get_owner(
        self,
        dataset: str,
        timeout_override: Optional[float] = None,
        max_attempts_override: Optional[int] = None,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        key = self.owner_key(dataset)
        if timeout_override is not None or max_attempts_override is not None:
            st, etag, body = self.client.request(
                "GET",
                key,
                timeout_override=timeout_override,
                max_attempts_override=max_attempts_override,
            )
        else:
            st, etag, body = self.client.request("GET", key)
        if st == 404:
            return None, None
        if st in (401, 403):
            raise S3AuthError(f"S3 access denied (HTTP {st}) reading owner record for '{dataset}'")
        if not (200 <= st < 300):
            raise S3RemoteTimeoutError(f"S3 GET owner failed (HTTP {st}): {body.decode(errors='replace')[:200]}")
        try:
            rec = json.loads(body.decode("utf-8"))
        except Exception as e:
            raise S3RemoteTimeoutError(f"Corrupted owner record JSON for '{dataset}': {e}") from e
        if not isinstance(rec, dict):
            raise S3RemoteTimeoutError(
                f"Corrupted owner record JSON for '{dataset}': expected JSON object, got {type(rec).__name__}"
            )
        etag_clean = (etag or "").strip('"') if etag else None
        return rec, etag_clean

    def _disambiguate_put_timeout(
        self,
        dataset: str,
        id_field: str,
        my_id: str,
        prev_epoch: int,
        orig_err: S3RemoteTimeoutError,
    ) -> Tuple[Dict[str, Any], Optional[str]]:
        """After an ambiguous timeout on conditional PUT, read back owner.json once to see if our write landed."""
        try:
            cur2, etag2 = self.get_owner(dataset)
        except S3EpochError:
            raise orig_err
        if cur2 is not None:
            if cur2.get(id_field) == my_id:
                return cur2, etag2
            if int(cur2.get("epoch", 0)) > prev_epoch:
                raise EpochConflictError(
                    f"Concurrent promote conflict resolved after timeout: S3 epoch is now {cur2.get('epoch')} "
                    f"(owner={cur2.get('owner')})"
                ) from orig_err
        raise orig_err

    def _read_back_after_ambiguous_put(
        self, dataset: str,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """Read owner.json after an ambiguous conditional PUT.

        The PUT may have committed even though its response was lost. If this
        read fails too, retry it a bounded number of times so a transient read
        error does not hide our own committed promote_id. If every read fails,
        the outcome stays unknown and the last read error is reported, as before.
        """
        last: Optional[Exception] = None
        for rb in range(4):
            if rb:
                time.sleep(0.3 * rb)
            try:
                return self.get_owner(dataset)
            except S3AuthError:
                raise
            except S3RemoteTimeoutError as exc:
                last = exc
        assert last is not None
        raise last

    def promote_epoch(
        self,
        dataset: str,
        host_id: str,
        expect_epoch: Optional[int] = None,
        promote_id: Optional[str] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        initial_owner: Optional[Tuple[Optional[Dict[str, Any]], Optional[str]]] = None,
        min_new_epoch: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[str]]:
        """Advance the verified snapshot by conditional PUT, resolving ambiguous writes by ID."""
        key = self.owner_key(dataset)
        import uuid
        pid = promote_id or uuid.uuid4().hex
        self.last_replaced_rec = None
        cur, etag = initial_owner if initial_owner is not None else self.get_owner(dataset)
        if cur is not None and cur.get("promote_id") == pid:
            if cur.get("owner") != host_id:
                raise EpochConflictError(
                    f"Cannot replay promote_id={pid} for '{dataset}': owner mismatch ({cur.get('owner')} != {host_id})"
                )
            return cur, etag
        epoch = int(cur.get("epoch", 0)) if cur is not None else 0
        if expect_epoch is not None and expect_epoch != epoch:
            raise EpochConflictError(
                f"Epoch mismatch for '{dataset}': expected {expect_epoch}, actual {epoch}"
            )

        # A flush can change the ETag during PBKDF2. Retry against its fresh
        # metadata, never against another winner or a changed password gate.
        identity = ("owner", "epoch", "promote_id", "pw_salt", "pw_verifier")
        for attempt in range(3):
            if cur is not None and not etag:
                raise S3RemoteTimeoutError(f"Missing ETag on existing owner record for '{dataset}'")
            prev = cur or {}
            # Preserve extension fields from the latest CAS snapshot, but never
            # carry operation IDs such as flush_id into a new epoch.
            new_rec = {
                **{k: v for k, v in prev.items() if k not in _RESERVED_OWNER_FIELDS},
                "schema_version": 1,
                "dataset": dataset,
                "epoch": max(epoch + 1, int(min_new_epoch or 0)),
                "owner": host_id,
                "generation": int(prev.get("generation", 0)) + 1,
                "promote_id": pid,
                "promoted_at": _now_iso(),
                "flushed_at": prev.get("flushed_at"),
                "prev_owner": prev.get("owner"),
            }
            for field, value in (extra_fields or {}).items():
                if field not in _RESERVED_OWNER_FIELDS:
                    new_rec[field] = value
            headers = {"If-None-Match": "*"} if cur is None else {"If-Match": f'"{etag}"'}
            headers["Content-Type"] = "application/json"
            try:
                st, new_etag, body = self.client.request(
                    "PUT", key, body=json.dumps(new_rec, indent=2).encode("utf-8"), extra_headers=headers,
                )
            except S3RemoteTimeoutError as exc:
                failure = exc
            else:
                if 200 <= st < 300:
                    self.last_replaced_rec = cur
                    return new_rec, new_etag.strip('"') if new_etag else None
                if st in (401, 403):
                    raise S3AuthError(f"S3 access denied (HTTP {st}) writing owner record for '{dataset}'")
                if st in (409, 412):
                    failure = EpochConflictError(f"Concurrent promote conflict (HTTP {st}) for '{dataset}'")
                else:
                    failure = S3RemoteTimeoutError(
                        f"S3 PUT owner failed (HTTP {st}): {body.decode(errors='replace')[:200]}"
                    )
                    if st not in (500, 502, 503, 504):
                        raise failure

            fresh, etag = self._read_back_after_ambiguous_put(dataset)
            if fresh is not None and fresh.get("promote_id") == pid:
                if fresh.get("owner") != host_id:
                    raise EpochConflictError(
                        f"Cannot replay promote_id={pid} for '{dataset}': owner mismatch ({fresh.get('owner')} != {host_id})"
                    )
                self.last_replaced_rec = cur
                return fresh, etag
            if ((fresh is None) != (cur is None)
                    or int((fresh or {}).get("generation", 0)) < int(prev.get("generation", 0))
                    or any((fresh or {}).get(k) != prev.get(k) for k in identity)):
                raise EpochConflictError(f"Concurrent promote conflict for '{dataset}'") from failure
            if attempt == 2:
                raise failure
            if isinstance(failure, S3RemoteTimeoutError):
                time.sleep(0.3 * (attempt + 1))
            cur = fresh

    def update_password_verifier(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        pw_salt: str,
        pw_verifier: str,
    ) -> Optional[Dict[str, Any]]:
        """Persist verified pw_salt/pw_verifier via If-Match ONLY after ZeroFS opened the volume."""
        cur, etag = self.get_owner(dataset)
        if not cur or not etag:
            return None
        if cur.get("owner") != host_id or int(cur.get("epoch", 0)) != int(epoch):
            return None
        if cur.get("pw_salt") == pw_salt and cur.get("pw_verifier") == pw_verifier:
            return cur
        updated = dict(cur)
        updated["pw_salt"] = pw_salt
        updated["pw_verifier"] = pw_verifier
        body = json.dumps(updated, indent=2).encode("utf-8")
        st, _hdrs, _rb = self.client.request(
            "PUT",
            self.owner_key(dataset),
            body=body,
            extra_headers={"Content-Type": "application/json", "If-Match": f'"{etag}"'},
        )
        if 200 <= st < 300:
            return updated
        return None

    def rollback_epoch(
        self,
        dataset: str,
        expected_etag: Optional[str],
        prev_rec: Optional[Dict[str, Any]],
    ) -> bool:
        """Best-effort CAS rollback of owner.json ONLY when promote failed BEFORE ZeroFS RW ever started.
        Never overwrites if another host already advanced the epoch (If-Match fails cleanly).
        """
        if not expected_etag or prev_rec is None:
            return False
        try:
            payload = json.dumps(prev_rec, indent=2).encode("utf-8")
            st, _, _ = self.client.request(
                "PUT",
                self.owner_key(dataset),
                body=payload,
                extra_headers={"If-Match": f'"{expected_etag}"', "Content-Type": "application/json"},
            )
            return 200 <= st < 300
        except S3EpochError:
            return False

    def record_flush(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        initial_owner: Optional[Tuple[Optional[Dict[str, Any]], Optional[str]]] = None,
    ) -> Dict[str, Any]:
        """Confirm ownership matches (host_id, epoch) and advance generation/flushed_at via If-Match.

        ``initial_owner`` is an owner record and ETag the caller already read (for example
        the pre-flush fence check). Reusing it saves one GET. The If-Match PUT then also
        proves that the owner record did not change since that earlier read. If that PUT
        loses with 409/412 while the owner is still (host_id, epoch), it falls back to a
        fresh read-and-PUT, so a benign concurrent update is not reported as fencing.
        """
        if initial_owner is not None:
            cur0, etag0 = initial_owner
            if (cur0 is not None and etag0 and int(cur0.get("epoch", 0)) == epoch
                    and cur0.get("owner") == host_id):
                try:
                    return self._record_flush_from(dataset, host_id, epoch, cur0, etag0)
                except _StaleFlushEtag:
                    pass
        cur, etag = self.get_owner(dataset)
        try:
            return self._record_flush_from(dataset, host_id, epoch, cur, etag)
        except _StaleFlushEtag as e:
            raise EpochConflictError(
                f"Writer fenced during flush (HTTP {e.status}) for '{dataset}' at epoch {epoch}"
            ) from None

    def _record_flush_from(
        self,
        dataset: str,
        host_id: str,
        epoch: int,
        cur: Optional[Dict[str, Any]],
        etag: Optional[str],
    ) -> Dict[str, Any]:
        if cur is None:
            raise EpochConflictError(f"Dataset '{dataset}' has no owner record in S3")
        cur_epoch = int(cur.get("epoch", 0))
        cur_owner = cur.get("owner")
        if cur_epoch != epoch or cur_owner != host_id:
            raise EpochConflictError(
                f"Stale writer for '{dataset}': local (host={host_id}, epoch={epoch}), "
                f"S3 authoritative (host={cur_owner}, epoch={cur_epoch})"
            )
        if not etag:
            raise S3RemoteTimeoutError(f"Missing ETag on owner record for '{dataset}'")

        import uuid
        fid = uuid.uuid4().hex
        new_rec = dict(cur)
        new_rec["generation"] = int(cur.get("generation", 0)) + 1
        new_rec["flush_id"] = fid
        new_rec["flushed_at"] = _now_iso()
        payload = json.dumps(new_rec, indent=2).encode("utf-8")
        st, body = 0, b""
        for attempt in range(3):
            try:
                st, _, body = self.client.request(
                    "PUT",
                    self.owner_key(dataset),
                    body=payload,
                    extra_headers={"If-Match": f'"{etag}"', "Content-Type": "application/json"},
                )
                if st in (500, 502, 503, 504) and attempt < 2:
                    time.sleep(0.3 * (attempt + 1))
                    continue
                break
            except S3RemoteTimeoutError as e:
                try:
                    c2, _ = self.get_owner(dataset)
                except S3EpochError:
                    if attempt < 2:
                        time.sleep(0.3 * (attempt + 1))
                        continue
                    raise e
                if c2 is not None:
                    if c2.get("flush_id") == fid:
                        return c2
                    if int(c2.get("epoch", 0)) != cur_epoch or c2.get("owner") != host_id:
                        raise EpochConflictError(
                            f"Writer fenced during flush timeout recovery for '{dataset}' at epoch {epoch}"
                        ) from e
                if attempt < 2:
                    time.sleep(0.3 * (attempt + 1))
                    continue
                raise e

        if st in (409, 412):
            try:
                c3, _ = self.get_owner(dataset)
            except S3EpochError:
                # Unknown outcome: the caller re-reads (and surfaces the real error) or
                # reports fencing, exactly as before.
                raise _StaleFlushEtag(st) from None
            if c3 is not None and c3.get("flush_id") == fid:
                return c3
            try:
                c3_epoch = int(c3.get("epoch", 0)) if c3 is not None else None
            except (TypeError, ValueError, OverflowError):
                c3_epoch = None
            if c3_epoch is not None and c3_epoch == cur_epoch and c3.get("owner") == host_id:
                # Same owner and epoch, only the ETag moved: let the caller decide.
                raise _StaleFlushEtag(st)
            raise EpochConflictError(
                f"Writer fenced during flush (HTTP {st}) for '{dataset}' at epoch {epoch}"
            )
        if st in (401, 403):
            raise S3AuthError(f"S3 access denied (HTTP {st}) recording flush for '{dataset}'")
        if not (200 <= st < 300):
            raise S3RemoteTimeoutError(
                f"S3 PUT flush failed (HTTP {st}): {body.decode(errors='replace')[:200]}"
            )
        return new_rec

    def publish_host_usage(self, month: str, host_id: str, usage_payload: Dict[str, Any]) -> bool:
        """Publish this host's monthly usage snapshot to S3 (1 Class A PUT)."""
        doc = {
            "schema_version": 1,
            "month": month,
            "host_id": host_id,
            "updated_at": _now_iso(),
            "total": usage_payload.get("total", {}),
            "by_volume": usage_payload.get("by_volume", {}),
        }
        payload = json.dumps(doc, indent=2).encode("utf-8")
        st, _, _ = self.client.request(
            "PUT",
            self.usage_key(month, host_id),
            body=payload,
            extra_headers={"Content-Type": "application/json"},
        )
        return 200 <= st < 300

    def aggregate_month_usage(self, month: str) -> Dict[str, Any]:
        """Aggregate monthly usage across all hosts that published snapshots to S3."""
        keys = self.client.list_keys(self.usage_prefix(month), max_keys=0)
        fleet_total = {"class_a": 0, "put": 0, "list": 0, "multipart": 0, "class_b": 0, "delete": 0}
        by_host: Dict[str, Any] = {}
        for k in keys:
            if not k.endswith(".json"):
                continue
            st, _, body = self.client.request("GET", k)
            if not (200 <= st < 300):
                continue
            try:
                doc = json.loads(body.decode("utf-8"))
                hid = doc.get("host_id") or k.rsplit("/", 1)[-1].removesuffix(".json")
                htot = doc.get("total") or {}
                by_host[hid] = {"updated_at": doc.get("updated_at"), "total": htot}
                for ck in fleet_total:
                    fleet_total[ck] += int(htot.get(ck, 0))
            except Exception:
                continue
        return {
            "month": month,
            "scope": "fleet_s3_aggregated",
            "hosts_reporting": len(by_host),
            "fleet_total": fleet_total,
            "by_host": by_host,
        }

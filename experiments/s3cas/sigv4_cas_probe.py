#!/usr/bin/env python3
"""Minimal SigV4 S3 probe for conditional-write (CAS) semantics. Stdlib only.
Usage: sigv4_cas_probe.py ENDPOINT BUCKET  (creds via env S3_AK/S3_SK, default test/testsecret)
Prints status codes only; never prints credentials."""
import sys, os, hashlib, hmac, datetime, urllib.request, urllib.error, threading

endpoint = sys.argv[1].rstrip("/")
bucket = sys.argv[2]
AK = os.environ.get("S3_AK", "test"); SK = os.environ.get("S3_SK", "testsecret")
REGION = os.environ.get("S3_REGION", "us-east-1")

def sign(key, msg): return hmac.new(key, msg.encode(), hashlib.sha256).digest()

def req(method, path, body=b"", extra=None):
    from urllib.parse import urlsplit, quote
    u = urlsplit(endpoint)
    host = u.netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amzdate = now.strftime("%Y%m%dT%H%M%SZ"); datestamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {"host": host, "x-amz-content-sha256": payload_hash, "x-amz-date": amzdate}
    for k, v in (extra or {}).items(): headers[k.lower()] = v
    canon_uri = quote(u.path.rstrip("/") + path, safe="/-_.~")
    signed = ";".join(sorted(headers))
    canon_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
    creq = "\n".join([method, canon_uri, "", canon_headers, signed, payload_hash])
    scope = f"{datestamp}/{REGION}/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amzdate, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = sign(sign(sign(sign(("AWS4" + SK).encode(), datestamp), REGION), "s3"), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = f"AWS4-HMAC-SHA256 Credential={AK}/{scope}, SignedHeaders={signed}, Signature={sig}"
    r = urllib.request.Request(endpoint + path, data=body if method in ("PUT", "POST") else None, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=20) as resp:
            return resp.status, resp.headers, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read()[:300]

def main():
    out = {}
    out["create_bucket"] = req("PUT", f"/{bucket}")[0]
    key = f"/{bucket}/cas/probe-{os.getpid()}"
    out["put_if_none_match_star_new"] = req("PUT", key, b"v1", {"If-None-Match": "*"})[0]
    out["put_if_none_match_star_existing"] = req("PUT", key, b"v2", {"If-None-Match": "*"})[0]
    st, headers, body = req("GET", key)
    out["get_after"] = (st, body[:10])
    head_status, head_headers, _ = req("HEAD", key)
    out["head_matches_get"] = (st == head_status == 200 and len(body) > 0
                               and head_headers.get("Content-Length") == str(len(body)))
    etag_clean = (headers.get("ETag") or "").strip('"')
    out["put_if_match_correct_etag"] = req("PUT", key, b"v3", {"If-Match": f'"{etag_clean}"'})[0]
    out["put_if_match_wrong_etag"] = req("PUT", key, b"v4", {"If-Match": '"deadbeef"'})[0]
    st, _, body = req("GET", key)
    out["final_content"] = body[:10]
    # concurrency: N threads race to create the same new key with If-None-Match: *
    for trial in range(3):
        ck = f"/{bucket}/cas/race-{os.getpid()}-{trial}"
        results = []
        barrier = threading.Barrier(8)
        def worker(i):
            barrier.wait()
            results.append(req("PUT", ck, f"w{i}".encode(), {"If-None-Match": "*"})[0])
        ts = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        [t.start() for t in ts]; [t.join() for t in ts]
        out[f"race8_trial{trial}"] = {"success_2xx": sum(1 for s in results if 200 <= s < 300), "codes": sorted(results)}
    for k, v in out.items(): print(k, "=", v)

main()

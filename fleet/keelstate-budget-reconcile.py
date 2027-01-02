#!/usr/bin/env python3
"""keelstate-budget-reconcile.py — Reconcile local Keelstate R2 usage ledgers with Cloudflare account-wide R2 GraphQL.

Tracks both:
  - Monthly Class A (1M free) & Class B (10M free) operations
  - Account-wide R2 storage bytes (10 GB = 10,000,000,000 bytes free tier)

Supports two input modes:
  1) Direct Cloudflare API query if CF_API_TOKEN (or --cf-token-env) is set in env.
  2) Pre-fetched totals via --cf-class-a N --cf-class-b N [--cf-storage-bytes N].

Safety guarantees:
  - Validates GraphQL result completeness (flags/errors if limit=200 hit).
  - Retains the last valid same-month floor (never lowers same-month Class A/B totals).
  - Atomic write via os.replace.
"""
from __future__ import annotations

import argparse
import datetime
import glob
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import keelstate_paths as _kp  # noqa: E402

DEFAULT_OUT = str(_kp.state_dir() / "cf-reconcile.json")
DEFAULT_MANIFEST = _kp.default_manifest()
DEFAULT_ACCOUNT_ID = os.environ.get("CF_ACCOUNT_ID") or ""
STORAGE_FREE_LIMIT_BYTES = 10_000_000_000  # 10 GB decimal (Cloudflare R2 free tier)
LEDGER_GLOBS = _kp.ledger_globs()
CLASS_A = {"ListBuckets", "PutBucket", "ListObjects", "ListObjectsV2", "PutObject", "CopyObject",
           "CompleteMultipartUpload", "CreateMultipartUpload", "ListMultipartUploads",
           "UploadPart", "UploadPartCopy", "ListParts", "PutBucketEncryption",
           "PutBucketCors", "PutBucketLifecycleConfiguration"}
CLASS_B = {"HeadBucket", "HeadObject", "GetObject", "UsageSummary", "ReportUsageSummary",
           "GetBucketEncryption", "GetBucketLocation", "GetBucketCors", "GetBucketLifecycleConfiguration"}


def utc_month() -> str:
    return time.strftime("%Y-%m", time.gmtime())


def sum_local_ledgers(month: str):
    ta = tb = 0
    seen = set()
    unreadable = []
    for g in LEDGER_GLOBS:
        for p in glob.glob(g):
            rp = os.path.realpath(p)
            if rp in seen:
                continue
            seen.add(rp)
            try:
                t = json.loads(Path(p).read_text(encoding="utf-8")).get("months", {}).get(month, {}).get("total", {})
                a, b = int(t.get("class_a", 0)), int(t.get("class_b", 0))
                if a < 0 or b < 0:
                    raise ValueError("negative local usage counter")
                ta += a
                tb += b
            except Exception as e:
                # A corrupt ledger silently counted as 0 understated local usage and
                # inflated drift while the reconcile still reported ok.
                unreadable.append(f"{p}: {type(e).__name__}")
                continue
    if unreadable:
        raise LedgerUnreadable(unreadable)
    return ta, tb


class LedgerUnreadable(Exception):
    def __init__(self, items):
        super().__init__("; ".join(items))
        self.items = items


def sum_manifest_bytes(manifest_path: str) -> int:
    try:
        mf = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        return sum(int(d.get("total_size_bytes") or 0) for d in mf.get("datasets", []) if not d.get("retired"))
    except Exception:
        return 0


def query_cf_graphql(account_id: str, token: str, month: str):
    y, m = map(int, month.split("-"))
    start = f"{y:04d}-{m:02d}-01T00:00:00Z"
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    end = f"{ny:04d}-{nm:02d}-01T00:00:00Z"
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    stor_start = (now_utc - datetime.timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%SZ")
    stor_end = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    q = """query($acct: String!, $start: Time!, $end: Time!, $sstart: Time!, $send: Time!) {
      viewer {
        accounts(filter: { accountTag: $acct }) {
          r2OperationsAdaptiveGroups(limit: 500, filter: { datetime_geq: $start, datetime_lt: $end }) {
            dimensions { bucketName actionType }
            sum { requests }
          }
          r2StorageAdaptiveGroups(limit: 200, filter: { datetime_geq: $sstart, datetime_lt: $send }) {
            dimensions { bucketName }
            max { payloadSize metadataSize objectCount }
          }
        }
      }
    }"""
    req = urllib.request.Request(
        "https://api.cloudflare.com/client/v4/graphql",
        data=json.dumps({
            "query": q,
            "variables": {"acct": account_id, "start": start, "end": end, "sstart": stor_start, "send": stor_end},
        }).encode("utf-8"),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if data.get("errors"):
        raise RuntimeError(f"CF GraphQL errors: {data['errors']}")
    acct = data["data"]["viewer"]["accounts"][0]
    groups = acct.get("r2OperationsAdaptiveGroups") or []
    if len(groups) >= 500:
        raise RuntimeError(f"CF GraphQL r2OperationsAdaptiveGroups truncated at limit=500")
    tot_a = tot_b = 0
    by_b = {}
    for row in groups:
        b = row["dimensions"].get("bucketName") or "(account)"
        act = row["dimensions"].get("actionType")
        n = int(row["sum"].get("requests") or 0)
        if n < 0:
            raise RuntimeError("CF GraphQL returned a negative request count")
        by_b.setdefault(b, {"class_a": 0, "class_b": 0})
        if act in CLASS_A:
            tot_a += n
            by_b[b]["class_a"] += n
        elif act in CLASS_B:
            tot_b += n
            by_b[b]["class_b"] += n

    stor_groups = acct.get("r2StorageAdaptiveGroups") or []
    if len(stor_groups) >= 200:
        raise RuntimeError("CF GraphQL r2StorageAdaptiveGroups truncated at limit=200")
    stor_by_b = {}
    for row in stor_groups:
        b = row["dimensions"].get("bucketName") or "(account)"
        mx = row.get("max") or {}
        psz = int(mx.get("payloadSize") or 0)
        msz = int(mx.get("metadataSize") or 0)
        oc = int(mx.get("objectCount") or 0)
        prev = stor_by_b.get(b)
        tot = psz + msz
        if not prev or tot > prev["total_bytes"]:
            stor_by_b[b] = {"payload_bytes": psz, "metadata_bytes": msz, "total_bytes": tot, "object_count": oc}
    tot_stor = sum(v["total_bytes"] for v in stor_by_b.values()) if stor_by_b else None
    return tot_a, tot_b, by_b, tot_stor, stor_by_b


def main() -> int:
    ap = argparse.ArgumentParser(description="Reconcile local Keelstate usage ledgers with Cloudflare account-wide R2 GraphQL")
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--manifest", default=DEFAULT_MANIFEST)
    ap.add_argument("--account-id", default=DEFAULT_ACCOUNT_ID)
    ap.add_argument("--cf-token-env", default="CF_API_TOKEN")
    ap.add_argument("--cf-class-a", type=int, default=None)
    ap.add_argument("--cf-class-b", type=int, default=None)
    ap.add_argument("--cf-storage-bytes", type=int, default=None)
    ap.add_argument("--cf-by-bucket-json", default=None)
    ap.add_argument("--cf-storage-by-bucket-json", default=None)
    args = ap.parse_args()
    for name in ("cf_class_a", "cf_class_b", "cf_storage_bytes"):
        v = getattr(args, name)
        if v is not None and v < 0:
            print(json.dumps({"ok": False, "error": f"--{name.replace('_', '-')} must be >= 0 (got {v})"}))
            return 2

    month = utc_month()
    try:
        loc_a, loc_b = sum_local_ledgers(month)
    except LedgerUnreadable as e:
        print(json.dumps({"ok": False, "error": "local_ledger_unreadable", "ledgers": e.items,
                          "hint": "repair or quarantine the corrupt r2_usage.json before reconciling"}))
        return 2
    manifest_bytes = sum_manifest_bytes(args.manifest)
    by_bucket = None
    stor_by_bucket = None
    cf_stor = None

    # Load previous valid same-month floor if present
    out_p = Path(args.out)
    prev_rec = None
    prev_any_month_stor = None
    if out_p.is_file():
        try:
            pr = json.loads(out_p.read_text(encoding="utf-8"))
            if not isinstance(pr, dict):
                raise ValueError("previous reconcile record is not a JSON object")
            if pr.get("ok"):
                # A floor record whose counters cannot be read is unusable, not zero.
                for fld in ("cf_account_class_a", "cf_account_class_b"):
                    if pr.get(fld) is not None and int(pr[fld]) < 0:
                        raise ValueError(f"previous reconcile record has negative {fld}")
                if pr.get("month") == month:
                    int(pr.get("cf_account_class_a") or 0)
                    int(pr.get("cf_account_class_b") or 0)
                    prev_rec = pr
                if pr.get("cf_storage_bytes") is not None and int(pr["cf_storage_bytes"]) > 0:
                    prev_any_month_stor = int(pr["cf_storage_bytes"])
        except Exception as exc:
            # The previous floor is unknown. Overwriting it with a possibly lower
            # reading would silently drop the account-wide floor, so fail closed.
            print(json.dumps({
                "ok": False,
                "error": f"previous reconcile record {out_p} is unreadable; refusing to replace the retained floor ({type(exc).__name__})",
                "retained_previous_floor": None,
            }))
            return 2

    if args.cf_class_a is not None and args.cf_class_b is not None:
        cf_a, cf_b = args.cf_class_a, args.cf_class_b
        source = "external_graphql_ingest"
        if args.cf_by_bucket_json:
            by_bucket = json.loads(args.cf_by_bucket_json)
        if args.cf_storage_bytes is not None:
            cf_stor = args.cf_storage_bytes
        elif prev_any_month_stor is not None:
            cf_stor = prev_any_month_stor
        if args.cf_storage_by_bucket_json:
            stor_by_bucket = json.loads(args.cf_storage_by_bucket_json)
    else:
        tok = os.environ.get(args.cf_token_env, "").strip()
        if not tok:
            print(json.dumps({
                "ok": False,
                "error": f"No {args.cf_token_env} in env and no --cf-class-a/--cf-class-b provided",
                "retained_previous_floor": bool(prev_rec),
            }))
            return 2
        if not args.account_id:
            print(json.dumps({"ok": False, "error": "No Cloudflare account id: pass --account-id or set CF_ACCOUNT_ID"}))
            return 2
        try:
            cf_a, cf_b, by_bucket, cf_stor, stor_by_bucket = query_cf_graphql(args.account_id, tok, month)
            source = "cf_graphql_api"
            if cf_a < 0 or cf_b < 0 or (cf_stor is not None and cf_stor < 0):
                print(json.dumps({"ok": False, "error": "negative Cloudflare usage or storage value",
                                  "retained_previous_floor": bool(prev_rec)}))
                return 2
        except Exception as e:
            print(json.dumps({
                "ok": False,
                "error": str(e),
                "retained_previous_floor": bool(prev_rec),
            }))
            return 2

    # Never lower same-month monotonic floor (and keep matching local baseline when clamped)
    if cf_stor is None and prev_any_month_stor is not None:
        cf_stor = prev_any_month_stor
    loc_a_base, loc_b_base = loc_a, loc_b
    if prev_rec:
        prev_a = int(prev_rec.get("cf_account_class_a") or 0)
        prev_b = int(prev_rec.get("cf_account_class_b") or 0)
        if cf_a <= prev_a:
            cf_a = prev_a
            loc_a_base = min(loc_a, int(prev_rec.get("local_ledgers_class_a_at_reconcile") or loc_a))
        if cf_b <= prev_b:
            cf_b = prev_b
            loc_b_base = min(loc_b, int(prev_rec.get("local_ledgers_class_b_at_reconcile") or loc_b))

    effective_stor = max(int(cf_stor or 0), manifest_bytes)
    rec = {
        "ok": True,
        "month": month,
        "source": source,
        "reconciled_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "reconciled_ts": time.time(),
        "cf_account_class_a": cf_a,
        "cf_account_class_b": cf_b,
        "local_ledgers_class_a_at_reconcile": loc_a_base,
        "local_ledgers_class_b_at_reconcile": loc_b_base,
        "drift_class_a": cf_a - loc_a,
        "drift_class_b": cf_b - loc_b,
        "cf_by_bucket": by_bucket,
        "cf_storage_bytes": cf_stor,
        "local_manifest_bytes": manifest_bytes,
        "effective_storage_bytes": effective_stor,
        "effective_storage_gb": round(effective_stor / 1e9, 3),
        "storage_limit_bytes": STORAGE_FREE_LIMIT_BYTES,
        "storage_pct_of_free": round((effective_stor / STORAGE_FREE_LIMIT_BYTES) * 100.0, 2),
        "cf_storage_by_bucket": stor_by_bucket,
    }
    out_p.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_p.with_suffix(".tmp")
    tmp.write_text(json.dumps(rec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, out_p)
    print(json.dumps(rec, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

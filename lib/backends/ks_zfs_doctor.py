#!/usr/bin/env python3
"""Standalone, read-only health checker for the Keelstate native ZFS backend."""
from __future__ import annotations

import argparse
import datetime as dt
import fnmatch
import hashlib
import json
import math
import os
import re
import selectors
import shlex
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import unquote

SCHEMA = "keelstate.zfs.doctor.v1"
RANK = {"ok": 0, "info": 0, "warning": 1, "unknown": 2, "critical": 3}
EXIT = {"ok": 0, "warning": 1, "unknown": 4, "critical": 3}
REQUIRED_FEATURES = (
    "lz4_compress", "extensible_dataset", "bookmarks", "bookmark_v2",
    "encryption", "zstd_compress",
)
OPTIONAL_FEATURES = ("blake3", "fast_dedup", "block_cloning", "bookmark_written")
BASE_PROPS = (
    "type", "used", "creation", "written", "available", "quota", "refquota", "refreservation",
    "receive_resume_token", "encryption", "encryptionroot", "keystatus", "keylocation",
    "dedup", "mounted", "readonly", "org.keelstate:role", "org.keelstate:schema",
    "org.keelstate:dataset", "org.keelstate:profile",
)
PROFILE_PROPS = {
    "compression", "atime", "recordsize", "sync", "logbias", "xattr", "dnodesize",
    "redundant_metadata", "primarycache", "secondarycache", "prefetch", "direct",
    "dedup", "special_small_blocks", "checksum", "relatime",
}
ARC = "/proc/spl/kstat/zfs/arcstats"
MEM = "/proc/meminfo"
PSI = "/proc/pressure/memory"
MAX_OUTPUT = 32 * 1024 * 1024


class CheckError(Exception):
    pass


@dataclass
class Result:
    rc: int
    out: str = ""
    err: str = ""


def absent(v: Optional[str]) -> bool:
    return v is None or v in ("", "-", "none")


def num(v: Any) -> Optional[float]:
    if v is None or v in ("", "-", "none"):
        return None
    try:
        n = float(str(v).rstrip("%"))
        return n if math.isfinite(n) else None
    except (ValueError, TypeError):
        return None


def size(v: Any) -> Optional[int]:
    m = re.fullmatch(r"(\d+)([KMGTPE]?)(?:i?B)?", str(v).strip(), re.I)
    if not m:
        return None
    suffix = m.group(2).upper()
    return int(m.group(1)) * (1024 ** (" KMGTPE".index(suffix)) if suffix else 1)


def valid_dataset(v: str) -> str:
    if (not v or len(v) > 255 or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.:/-]*", v)
            or any(p in ("", ".", "..") or p.startswith("-") for p in v.split("/"))):
        raise argparse.ArgumentTypeError("invalid pool or dataset name")
    return v


def within(name: str, root: str) -> bool:
    return name == root or name.startswith(root + "/")


def parent_of_ref(name: str) -> str:
    return re.split(r"[@#]", name, maxsplit=1)[0]


def worst(states: Sequence[str]) -> str:
    s = max(states, key=lambda x: RANK.get(x, 2), default="ok")
    return "ok" if s == "info" else s


def parse_version(s: str) -> Optional[Tuple[int, int, int, int]]:
    m = re.match(r"^(\d+)\.(\d+)(?:\.(\d+))?(.*)$", s)
    if not m:
        return None
    rest = m.group(4).lower()
    pre = 0 if re.match(r"^[-.]?(rc|beta|alpha|pre)", rest) else 1
    return int(m.group(1)), int(m.group(2)), int(m.group(3) or 0), pre


def load_profile(path: Path) -> Dict[str, Any]:
    try:
        if path.stat().st_size > 4 * 1024 * 1024:
            raise ValueError("profile is too large")
        d = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(d, dict):
            raise ValueError("profile must be an object")
        default = d["default_profile"]["properties"]
        if not isinstance(default, dict) or not default:
            raise ValueError("default_profile.properties is empty or invalid")
        classes: Dict[str, Dict[str, str]] = {"default": dict(default), "workspace": dict(default)}
        for cls, alt in (
            ("sqlite", "sqlite_child_dataset"),
            ("archive", "cold_archive"),
        ):
            p = (d.get("per_class_alternatives", {}).get(alt, {}) or {}).get("properties")
            if p is None:
                p = d.get(cls, default)
            if not isinstance(p, dict):
                raise ValueError("invalid class profile")
            classes[cls] = {**default, **p}
        # Every profile that `grailctl zfs-profile` knows is a valid label / --profile-map value.
        alts = d.get("per_class_alternatives") or {}
        if isinstance(alts, dict):
            for name, alt in alts.items():
                props = alt.get("properties") if isinstance(alt, dict) else None
                if not isinstance(props, dict) or not props or not set(props) <= PROFILE_PROPS:
                    continue
                merged = {k: str(v) for k, v in {**default, **props}.items()}
                classes.setdefault(str(name), merged)
                if isinstance(alt.get("id"), str):
                    classes.setdefault(alt["id"], merged)
        for cls, props in classes.items():
            if not set(props) <= PROFILE_PROPS:
                raise ValueError(f"unsupported properties in {cls} profile")
            classes[cls] = {k: str(v) for k, v in props.items()}
        target = str(d.get("target_openzfs_version", "2.4.5"))
        if parse_version(target) is None:
            raise ValueError("invalid target OpenZFS version")
        return {"classes": classes, "target": target, "id": d["default_profile"].get("id")}
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        raise CheckError(f"cannot load recommended profile: {e}") from e


def validate_command(argv: Sequence[str]) -> None:
    """Allow only inspection commands; reject option injection and key-content reads."""
    a = list(argv)
    if a == ["zfs", "version"] or a == ["zpool", "list", "-Hp", "-o", "name"]:
        return
    if len(a) >= 2 and a[0] == "cat" and a[1:] in ([ARC], [MEM], [PSI]):
        return
    if len(a) >= 5 and a[:4] in (["zpool", "list", "-Hp", "-o"],):
        pass
    allowed = False
    if a[:4] == ["zpool", "list", "-Hp", "-o"]:
        cols = a[4:5]
        allowed = cols == ["name,size,allocated,free,capacity,fragmentation,health"] and len(a) == 6
    elif a[:3] == ["zpool", "status", "-P"] and len(a) == 4:
        allowed = True
    elif a[:4] == ["zpool", "get", "-Hp", "-o"] and len(a) == 7:
        allowed = a[4:6] == ["property,value", "all"]
    elif a[:4] == ["zfs", "list", "-Hpr", "-t"] and len(a) == 8:
        allowed = (a[4] in ("filesystem,volume", "snapshot", "bookmark") and a[5] == "-o"
                   and bool(re.fullmatch(r"[a-zA-Z0-9_.:,-]+", a[6]))
                   and all(not c.startswith("-") for c in a[6].split(",")))
    elif len(a) == 7 and a[:6] == ["zfs", "get", "-Hp", "-o", "property,value", "used,available"]:
        try:
            valid_dataset(a[-1])
            return
        except argparse.ArgumentTypeError:
            pass
    elif a[:3] == ["zfs", "holds", "-Hp"] and len(a) >= 4:
        if all(re.fullmatch(r"[A-Za-z][A-Za-z0-9_.:/%-]*@[A-Za-z0-9_.:%-]+", x) for x in a[3:]):
            return
    elif len(a) == 3 and a[:2] == ["keymeta", "--"]:
        if a[2].startswith("/") and "\x00" not in a[2]:
            return
    elif a == ["receivers"]:
        return
    if allowed:
        try:
            valid_dataset(a[-1])
            return
        except argparse.ArgumentTypeError:
            pass
    raise CheckError("command rejected by read-only allowlist")


# Fixed helper programs inspect metadata only. They never open key files.
KEY_HELPER = """import os,sys,stat,json
p=sys.argv[1]
try:
 s=os.stat(p)
 print(json.dumps({"exists":True,"regular":stat.S_ISREG(s.st_mode),"size":s.st_size,"readable":os.access(p,os.R_OK)}))
except FileNotFoundError:
 print(json.dumps({"exists":False}))
except OSError as e:
 print(json.dumps({"error":type(e).__name__}))
"""
RECEIVER_HELPER = """import os,json
found=[]
incomplete=False
try:
 pids=[p for p in os.listdir('/proc') if p.isdigit()]
 for p in pids:
  try:
   with open('/proc/'+p+'/comm','r') as f:
    if f.read().strip() not in ('zfs',): continue
   with open('/proc/'+p+'/cmdline','rb') as f:
    args=[x.decode('utf8','replace') for x in f.read(65536).split(b'\\0') if x]
  except FileNotFoundError:
   continue
  except ProcessLookupError:
   continue
  except PermissionError:
   incomplete=True
   continue
  if len(args)>1 and any(x in ('recv','receive') for x in args[1:3]):
   found.append(args)
 print(json.dumps({"receivers":found,"incomplete":incomplete}))
except OSError as e:
 print(json.dumps({"error":type(e).__name__}))
"""


class SystemRunner:
    def __init__(self, ssh: Optional[str] = None, sudo: bool = False,
                 timeout: float = 10, deadline: float = 60):
        self.ssh = ssh
        self.sudo = sudo
        self.timeout = timeout
        self.end = time.monotonic() + deadline
        self.count = 0

    def run(self, argv: Sequence[str]) -> Result:
        validate_command(argv)
        a = list(argv)
        if a[0] == "keymeta":
            a = ["python3", "-c", KEY_HELPER, a[2]]
        elif a[0] == "receivers":
            a = ["python3", "-c", RECEIVER_HELPER]
        if self.sudo:
            a = ["sudo", "-n", "--"] + a
        if self.ssh:
            a = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                 "-o", "ConnectTimeout=10", "-o", "ControlMaster=no",
                 "--", self.ssh, "env LC_ALL=C " + shlex.join(a)]
        remaining = self.end - time.monotonic()
        if remaining <= 0:
            raise CheckError("overall diagnostic deadline exceeded")
        limit = min(self.timeout, remaining)
        end = time.monotonic() + limit
        _sec = {"GRAIL_BUNDLE", "GRAIL_MASTER_KEY", "ZEROFS_PASSWORD", "BOT_WS_PASSWORD", "BOT_WS_ACCESS_KEY", "BOT_WS_SECRET_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"}
        _sec_sfx = ("_PASSWORD", "_SECRET", "_SECRET_KEY", "_SECRET_ACCESS_KEY", "_ACCESS_KEY_ID", "_MASTER_KEY", "_PRIVATE_KEY", "_TOKEN", "_AUTHORIZATION_TOKEN")
        env = {k: v for k, v in os.environ.items() if k not in _sec and not k.startswith(("ZEROFS_PASSWORD_", "BOT_WS_PASSWORD_")) and not k.endswith(_sec_sfx)}
        env["LC_ALL"] = "C"
        env["PATH"] = env.get("PATH", "/usr/bin:/bin") + ":/usr/sbin:/sbin:/usr/bin:/bin"
        self.count += 1
        try:
            p = subprocess.Popen(a, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, env=env, start_new_session=True)
        except OSError as e:
            raise CheckError(f"cannot execute {argv[0]}: {e.strerror or type(e).__name__}") from e
        buf = {"out": bytearray(), "err": bytearray()}
        sel = selectors.DefaultSelector()
        try:
            for key, stream in (("out", p.stdout), ("err", p.stderr)):
                assert stream is not None
                os.set_blocking(stream.fileno(), False)
                sel.register(stream, selectors.EVENT_READ, key)
            while sel.get_map():
                left = end - time.monotonic()
                if left <= 0:
                    raise CheckError(f"timeout running {' '.join(argv[:2])}")
                for key, _ in sel.select(left):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        sel.unregister(key.fileobj)
                        continue
                    buf[key.data].extend(chunk)
                    if len(buf["out"]) + len(buf["err"]) > MAX_OUTPUT:
                        raise CheckError(f"output limit exceeded for {' '.join(argv[:2])}")
            try:
                rc = p.wait(timeout=max(0.001, end - time.monotonic()))
            except subprocess.TimeoutExpired as e:
                raise CheckError(f"timeout running {' '.join(argv[:2])}") from e
            return Result(rc, buf["out"].decode("utf8", "replace"),
                          buf["err"].decode("utf8", "replace"))
        finally:
            sel.close()
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait()
            if p.stdout:
                p.stdout.close()
            if p.stderr:
                p.stderr.close()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(min(seconds, max(0, self.end - time.monotonic())))


def rows(text: str, cols: Sequence[str]) -> List[Dict[str, str]]:
    result = []
    for line in text.splitlines():
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) != len(cols):
            raise CheckError("unexpected ZFS output format")
        result.append(dict(zip(cols, parts)))
    return result


CHECKS = ("version", "pools", "replication", "receive", "holds", "keys", "arc", "profile")


class Doctor:
    def __init__(self, runner: Any, opts: argparse.Namespace, profile: Dict[str, Any],
                 now: Optional[float] = None, previous: Optional[Dict[str, Any]] = None):
        self.r = runner
        self.o = opts
        self.profile = profile
        self.now = time.time() if now is None else now
        self.previous = previous or {}
        self.findings: List[Dict[str, Any]] = []
        self.data: Dict[str, Any] = {c: {} for c in CHECKS}
        self.ds: Dict[str, Dict[str, str]] = {}
        self.snaps: Dict[str, List[Dict[str, Any]]] = {}
        self.bookmarks: Dict[str, List[Dict[str, Any]]] = {}
        self.history_failed: set = set()
        self.holds: List[Dict[str, Any]] = []
        self.pools: List[str] = []
        self.scopes: List[str] = []
        self.collected: List[str] = []
        self.tokens: Dict[str, str] = {}

    def add(self, check: str, severity: str, code: str, target: str,
            message: str, **details: Any) -> None:
        f: Dict[str, Any] = dict(check=check, severity=severity, code=code,
                                 target=target, message=message)
        if details:
            f["details"] = details
        self.findings.append(f)

    def unknown(self, check: str, target: str, e: Any) -> None:
        self.add(check, "unknown", "collection_failed", target, str(e))

    def run(self, argv: Sequence[str], check_rc: bool = True) -> Result:
        validate_command(argv)
        try:
            res = self.r.run(list(argv))
        except (OSError, CheckError) as e:
            raise CheckError(str(e)) from e
        if check_rc and res.rc != 0:
            # Do not echo stdout: it may contain resume tokens or key locations.
            raise CheckError(f"{' '.join(argv[:2])} failed with exit code {res.rc}")
        return res

    def threshold(self, check: str, target: str, code: str, value: float,
                  warn: float, crit: Optional[float], unit: str = "") -> None:
        sev = "critical" if crit is not None and value >= crit else "warning" if value >= warn else None
        if sev:
            self.add(check, sev, code, target, f"{code.replace('_', ' ')}: {value:g}{unit}",
                     value=value, warning=warn, critical=crit)

    def version(self) -> None:
        try:
            out = self.run(["zfs", "version"]).out
            user = re.search(r"^zfs-(\d\S*)\s*$", out, re.M)
            kern = re.search(r"^zfs-kmod-(\S+)\s*$", out, re.M)
            target = self.profile["target"]
            tv = parse_version(target)
            self.data["version"] = {"userspace": user.group(1) if user else None,
                                    "kernel": kern.group(1) if kern and parse_version(kern.group(1)) else None,
                                    "target": target}
            for label, m in (("userspace", user), ("kernel", kern)):
                v = parse_version(m.group(1)) if m else None
                if v is None:
                    self.add("version", "unknown", "version_unavailable", label,
                             f"cannot determine {label} OpenZFS version")
                elif tv and v < tv:
                    self.add("version", "warning", "version_outdated", label,
                             f"OpenZFS {label} is older than target {target}",
                             actual=m.group(1), required=target)
            u = self.data["version"]["userspace"]
            k = self.data["version"]["kernel"]
            if u and k and parse_version(u)[:3] != parse_version(k)[:3]:
                self.add("version", "warning", "version_mismatch", "openzfs",
                         "userspace and kernel OpenZFS versions differ")
        except CheckError as e:
            self.unknown("version", "openzfs", e)

    def discover(self) -> None:
        scopes = list(dict.fromkeys(list(self.o.pool or []) + list(self.o.dataset or [])))
        if not scopes:
            try:
                res = self.run(["zpool", "list", "-Hp", "-o", "name"], check_rc=False)
                if res.rc != 0 and res.err.strip() == "no pools available":
                    out = ""
                elif res.rc != 0:
                    raise CheckError(f"zpool list failed with exit code {res.rc}")
                else:
                    out = res.out
                scopes = [valid_dataset(x.strip()) for x in out.splitlines() if x.strip()]
            except (CheckError, argparse.ArgumentTypeError) as e:
                for c in CHECKS:
                    if c not in ("version", "arc"):
                        self.unknown(c, "pools", e)
                return
        # Remove nested overlapping roots.
        self.scopes = [s for s in scopes if not any(s != t and within(s, t) for t in scopes)]
        self.pools = list(dict.fromkeys(s.split("/")[0] for s in self.scopes))
        if not self.pools:
            self.add("pools", "warning", "no_pools", "pools", "no imported ZFS pools found")

    def collect_scope(self, scope: str) -> None:
        if any(within(scope, s) for s in self.collected):
            return
        self.collected.append(scope)
        props = list(dict.fromkeys(
            list(BASE_PROPS) + [p for cl in self.profile["classes"].values() for p in cl]
        ))
        cols = ["name"] + props
        try:
            res = self.run(["zfs", "list", "-Hpr", "-t", "filesystem,volume", "-o",
                            ",".join(cols), scope])
            for row in rows(res.out, cols):
                if within(row["name"], scope):
                    self.ds[row["name"]] = row
            if scope not in self.ds:
                raise CheckError("requested dataset was not returned")
        except CheckError as e:
            for c in ("replication", "receive", "holds", "keys", "profile"):
                self.unknown(c, scope, e)
            self.history_failed.add(scope)
            return
        for kind, dest in (("snapshot", self.snaps), ("bookmark", self.bookmarks)):
            hc = ["name", "guid", "createtxg", "creation"]
            if kind == "snapshot":
                hc += ["userrefs", "defer_destroy"]
            try:
                res = self.run(["zfs", "list", "-Hpr", "-t", kind, "-o", ",".join(hc), scope])
                for row in rows(res.out, hc):
                    parent = parent_of_ref(row["name"])
                    if not within(parent, scope):
                        continue
                    item: Dict[str, Any] = dict(row)
                    item["created"] = num(row["creation"])
                    item["txg"] = num(row["createtxg"]) or 0
                    dest.setdefault(parent, []).append(item)
            except CheckError as e:
                self.history_failed.add(scope)
                self.unknown("replication", scope, e)
                if kind == "snapshot":
                    self.unknown("holds", scope, e)
        for m in (self.snaps, self.bookmarks):
            for items in m.values():
                items.sort(key=lambda x: x["txg"])

    def check_pools(self) -> None:
        cols = ["name", "size", "allocated", "free", "capacity", "fragmentation", "health"]
        for pool in self.pools:
            d: Dict[str, Any] = {}
            self.data["pools"][pool] = d
            try:
                out = self.run(["zpool", "list", "-Hp", "-o", ",".join(cols), pool]).out
                rr = rows(out, cols)
                if len(rr) != 1 or rr[0]["name"] != pool:
                    raise CheckError("unexpected pool listing")
                row = rr[0]
                d.update({k: (row[k] if k in ("name", "health") else num(row[k])) for k in cols})
                health = row["health"]
                if health == "DEGRADED":
                    self.add("pools", "critical" if self.o.strict else "warning",
                             "pool_degraded", pool, "pool is DEGRADED")
                elif health != "ONLINE":
                    if health in ("", "-"):
                        self.add("pools", "unknown", "pool_health_unknown", pool, "pool health unavailable")
                    else:
                        self.add("pools", "critical", "pool_unhealthy", pool, f"pool state is {health}")
                cap = num(row["capacity"])
                if cap is None:
                    self.add("pools", "unknown", "capacity_unknown", pool, "pool capacity unavailable")
                effective = cap
                # ZFS reserves slop space (at least 128 MiB), so datasets can run
                # out of writable space well before zpool capacity reaches 100%.
                root = self.ds.get(pool)
                try:
                    if root is None or "used" not in root:
                        got = self.run(["zfs", "get", "-Hp", "-o", "property,value",
                                        "used,available", pool]).out
                        root = {x["property"]: x["value"] for x in rows(got, ["property", "value"])}
                    used = num(root.get("used"))
                    available = num(root.get("available"))
                    if used is not None and available is not None and used + available > 0:
                        usable = round(100.0 * used / (used + available), 2)
                        d["logical_used_bytes"] = int(used)
                        d["available_bytes"] = int(available)
                        d["usable_capacity"] = usable
                        effective = usable if effective is None else max(effective, usable)
                        if available == 0:
                            effective = 100.0
                    else:
                        self.add("pools", "unknown", "usable_capacity_unknown", pool,
                                 "writable pool space unavailable")
                except CheckError as e:
                    self.unknown("pools", pool, e)
                if effective is not None:
                    self.threshold("pools", pool, "capacity_high", effective,
                                   self.o.capacity_warn, self.o.capacity_crit, "%")
                frag = num(row["fragmentation"])
                if frag is None:
                    # OpenZFS reports '-' when fragmentation cannot be calculated.
                    self.add("pools", "info", "fragmentation_unavailable", pool,
                             "OpenZFS did not report a fragmentation percentage")
                else:
                    self.threshold("pools", pool, "fragmentation_high", frag,
                                   self.o.fragmentation_warn, self.o.fragmentation_crit, "%")
            except CheckError as e:
                self.unknown("pools", pool, e)
            timed_out = any(f["target"] == pool and f["code"] == "collection_failed"
                            and (f["message"].startswith("timeout ") or f["message"].startswith("overall diagnostic deadline"))
                            for f in self.findings)
            if timed_out:
                self.add("version", "unknown", "features_unavailable", pool,
                         "pool features were not queried after the pool query timed out")
                continue
            self.pool_status(pool, d)
            try:
                out = self.run(["zpool", "get", "-Hp", "-o", "property,value", "all", pool]).out
                props = {x["property"]: x["value"] for x in rows(out, ["property", "value"])}
                features = {k[len("feature@"):]: v for k, v in props.items() if k.startswith("feature@")}
                d["features"] = features
                d["readonly"] = props.get("readonly")
                if props.get("readonly") == "on":
                    self.add("pools", "warning", "pool_readonly", pool, "pool is imported read-only")
                if not features:
                    self.add("version", "unknown", "features_unavailable", pool,
                             "pool feature information unavailable")
                need_blake3 = any(
                    n.split("/")[0] == pool and p.get("dedup", "").startswith("blake3") and self.included(n)
                    for n, p in self.ds.items()
                )
                required = list(REQUIRED_FEATURES) + (["blake3"] if need_blake3 else [])
                if features:
                    for f in required:
                        state = features.get(f)
                        if state in ("enabled", "active"):
                            continue
                        if state is None:
                            self.add("version", "unknown", "feature_unknown", pool,
                                     f"required pool feature {f} was not reported", feature=f)
                        else:
                            self.add("version", "warning", "feature_missing", pool,
                                     f"pool feature {f} is {state}", feature=f, state=state)
                    missing_optional = [f for f in OPTIONAL_FEATURES
                                        if f not in required and features.get(f) not in ("enabled", "active")]
                    d["optional_features_not_enabled"] = missing_optional
                    if missing_optional:
                        self.add("version", "info", "optional_features_missing", pool,
                                 "optional OpenZFS features are not enabled", features=missing_optional)
            except CheckError as e:
                self.unknown("version", pool, e)

    def pool_status(self, pool: str, d: Dict[str, Any]) -> None:
        try:
            res = self.run(["zpool", "status", "-P", pool], check_rc=False)
            out = res.out
            state = re.search(r"^\s*state:\s*(\S+)", out, re.M)
            if not state:
                raise CheckError(f"zpool status failed or returned no state (exit code {res.rc})")
            d["state"] = state.group(1)
            if state.group(1) not in ("ONLINE", "DEGRADED") and d.get("health") in ("ONLINE", "DEGRADED", None):
                self.add("pools", "critical", "pool_status_unhealthy", pool,
                         f"zpool status reports {state.group(1)}")
            elif state.group(1) == "DEGRADED" and d.get("health") == "ONLINE":
                self.add("pools", "warning", "pool_degraded", pool, "zpool status reports DEGRADED")
            vdevs = []
            in_config = False
            for line in out.splitlines():
                s = line.strip()
                if s == "config:":
                    in_config = True
                    continue
                if s.startswith("errors:"):
                    in_config = False
                if in_config:
                    m = re.match(r"^(\S+)\s+(ONLINE|DEGRADED|FAULTED|OFFLINE|UNAVAIL|REMOVED|SUSPENDED|CLOSED|CANT_OPEN|SPLIT)\s+(\d+|-)\s+(\d+|-)\s+(\d+|-)(?:\s|$)", s)
                    if m:
                        v = dict(name=m.group(1), state=m.group(2),
                                 read=0 if m.group(3) == "-" else int(m.group(3)),
                                 write=0 if m.group(4) == "-" else int(m.group(4)),
                                 checksum=0 if m.group(5) == "-" else int(m.group(5)))
                        vdevs.append(v)
            d["vdevs"] = vdevs
            bad = [v for v in vdevs if v["state"] != "ONLINE" or v["read"] or v["write"] or v["checksum"]]
            if bad:
                self.add("pools", "warning", "vdev_errors", pool,
                         "one or more vdevs are unhealthy or have recorded errors", vdevs=bad)
            if not vdevs:
                self.add("pools", "unknown", "vdevs_unavailable", pool, "could not parse vdev status")
            err = re.search(r"^\s*errors:\s*(.+)$", out, re.M)
            if err:
                msg = err.group(1).strip()
                d["errors"] = msg
                if msg != "No known data errors":
                    self.add("pools", "critical", "pool_data_errors", pool, msg)
            else:
                self.add("pools", "unknown", "pool_errors_unavailable", pool, "pool error summary unavailable")
            scan = re.search(r"^\s*scan:\s*(.+)$", out, re.M)
            if scan:
                d["scan"] = scan.group(1).strip()
                sc = d["scan"]
                m = re.search(r"\bwith\s+(\d+)\s+errors?\b", sc)
                if (m and int(m.group(1)) > 0) or "canceled" in sc or "cancelled" in sc:
                    self.add("pools", "warning", "scan_problem", pool, sc)
                elif "in progress" in sc:
                    self.add("pools", "info", "scan_in_progress", pool, sc)
                completed = re.search(r"\bon\s+(.+)$", sc)
                if completed and re.match(r"^scrub repaired", sc):
                    try:
                        t = dt.datetime.strptime(completed.group(1).strip(), "%a %b %d %H:%M:%S %Y").timestamp()
                        age = max(0, self.now - t)
                        d["last_scrub_age_seconds"] = int(age)
                        if self.o.scrub_days > 0 and age > self.o.scrub_days * 86400:
                            self.add("pools", "warning", "scrub_overdue", pool,
                                     "last completed scrub is overdue", age_seconds=int(age))
                    except ValueError:
                        pass
            if res.rc != 0 and state.group(1) == "ONLINE":
                self.add("pools", "unknown", "status_command_failed", pool,
                         f"zpool status exited with {res.rc}")
        except CheckError as e:
            self.unknown("pools", pool, e)

        for n, p in self.selected().items():
            if n.split("/")[0] != pool:
                continue
            avail = num(p.get("available"))
            limited = any(not absent(p.get(k)) and (num(p.get(k)) or 0) > 0
                          for k in ("quota", "refquota"))
            if limited and avail is not None and avail <= self.o.dataset_free_warn:
                self.add("pools", "critical" if avail == 0 else "warning",
                         "dataset_space_low", n, "dataset quota leaves little free space",
                         available_bytes=int(avail))

    def included(self, n: str) -> bool:
        return getattr(self.o, "all_datasets", False) or self.is_managed(n)

    def selected(self) -> Dict[str, Dict[str, str]]:
        return {n: p for n, p in self.ds.items()
                if any(within(n, s) for s in self.scopes) and self.included(n)}

    def history(self, n: str) -> List[Dict[str, Any]]:
        return sorted(self.snaps.get(n, []) + self.bookmarks.get(n, []), key=lambda x: x["txg"])

    def replication_points(self, n: str) -> List[Dict[str, Any]]:
        ss = self.snaps.get(n, [])
        managed = [s for s in ss if s["name"].split("@", 1)[1].startswith(("ks-pitr-", "ks-repl-"))]
        return managed if managed else ss

    def lag(self, key: str, src: str, common: Optional[Dict[str, Any]], mode: str,
            dst: Optional[str] = None) -> None:
        base_txg = common["txg"] if common else -1
        pending = [s for s in self.replication_points(src) if s["txg"] > base_txg]
        # If a destination matches a bookmark but the source later took a snapshot,
        # txg ordering handles it. Exclude the common point itself.
        d: Dict[str, Any] = {
            "source": src, "destination": dst, "mode": mode,
            "last_replicated": common["name"] if common else None,
            "pending_snapshots": len(pending), "lag_seconds": 0,
        }
        if pending:
            times = [s["created"] for s in pending]
            if any(t is None for t in times):
                d["lag_seconds"] = None
                self.add("replication", "unknown", "replication_time_unknown", key,
                         "cannot determine age of unreplicated snapshots")
            else:
                oldest = min(times)
                if oldest > self.now + 300:
                    self.add("replication", "warning", "clock_skew", key,
                             "snapshot creation time is in the future")
                d["lag_seconds"] = int(max(0, self.now - oldest))
                self.threshold("replication", key, "replication_lag", d["lag_seconds"],
                               self.o.lag_warn, self.o.lag_crit, "s")
        else:
            written = num(self.ds.get(src, {}).get("written"))
            if written and written > 0:
                d["unsnapshotted_or_changed_bytes"] = int(written)
        self.data["replication"][key] = d

    def check_replication(self) -> None:
        explicit = set()
        destinations = set()
        for src, dst in self.o.replication:
            key = f"{src}->{dst}"
            excluded = [n for n in (src, dst) if n in self.ds and not self.included(n)]
            if excluded:
                self.add("replication", "info", "replication_unmanaged", key,
                         "replication pair skipped because a dataset is not managed by Keelstate",
                         datasets=excluded)
                continue
            explicit.add(src)
            destinations.add(dst)
            if src not in self.ds:
                self.add("replication", "unknown", "replication_source_missing", key,
                         "replication source could not be inspected")
                continue
            if any(within(src, s) or within(dst, s) for s in self.history_failed):
                if dst in self.ds:
                    self.add("replication", "unknown", "replication_history_unknown", key,
                             "replication history is incomplete")
                    continue
            if dst not in self.ds:
                self.add("replication", "critical", "replica_missing", key,
                         "destination replica is missing or could not be inspected")
                continue
            dest_history = self.history(dst)
            dest_guids = {x["guid"] for x in dest_history if not absent(x["guid"])}
            source_history = self.history(src)
            common = [x for x in source_history if x["guid"] in dest_guids]
            if not common:
                if source_history and dest_history:
                    self.add("replication", "critical", "replication_diverged", key,
                             "source and destination have no common snapshot or bookmark")
                    self.data["replication"][key] = {
                        "source": src, "destination": dst, "mode": "explicit",
                        "last_replicated": None, "lag_seconds": None}
                    continue
                if not source_history and not dest_history:
                    self.data["replication"][key] = {
                        "source": src, "destination": dst, "mode": "explicit",
                        "last_replicated": None, "lag_seconds": 0, "pending_snapshots": 0}
                    continue
            self.lag(key, src, common[-1] if common else None, "explicit", dst)

        # Automatic source-side discovery from Keelstate replication bookmarks.
        for n, p in self.selected().items():
            if n in explicit:
                continue
            peers: Dict[str, List[Tuple[int, Dict[str, Any]]]] = {}
            for b in self.bookmarks.get(n, []):
                short = b["name"].split("#", 1)[-1]
                m = re.fullmatch(r"ks-repl-(.+)-g(\d+)", short)
                if m:
                    peers.setdefault(m.group(1), []).append((int(m.group(2)), b))
            held_peers = {
                h["tag"][len("ks:repl:"):] for h in self.holds
                if parent_of_ref(h["snapshot"]) == n and h["tag"].startswith("ks:repl:")
            }
            for peer in sorted(set(peers) | held_peers):
                key = f"{n}->peer:{peer}"
                if peer in peers:
                    latest = max(peers[peer], key=lambda x: x[0])[1]
                    self.lag(key, n, latest, "bookmark")
                else:
                    # A temporary hold is created before transfer and is not proof of completion.
                    self.add("replication", "warning", "replication_unconfirmed", key,
                             "replication hold exists but no replication bookmark confirms a completed transfer")
                    self.lag(key, n, None, "hold_only")
            if (not peers and not held_peers and n not in destinations and n not in explicit
                    and self.is_managed(n) and p.get("org.keelstate:role") == "standby"):
                ss = self.snaps.get(n, [])
                latest_time = ss[-1]["created"] if ss else None
                self.data["replication"][n] = {
                    "source": None, "destination": n, "mode": "receiver_only",
                    "lag_seconds": None,
                    "latest_snapshot_age_seconds": (
                        int(max(0, self.now - latest_time)) if latest_time is not None else None),
                }
                self.add("replication", "info", "replication_source_unknown", n,
                         "standby dataset: use --replication SOURCE=DESTINATION to measure exact lag")
        if not self.data["replication"]:
            self.add("replication", "info", "replication_not_detected", "replication",
                     "no replication relationships detected; none were inferred from unrelated snapshots")

    def is_managed(self, n: str) -> bool:
        return self.management_reason(n) is not None

    def management_reason(self, n: str):
        # Keelstate creates every managed dataset with org.keelstate:schema=1.
        # User properties are inherited by children such as the SQLite dataset.
        p = self.ds.get(n, {})
        schema = p.get("org.keelstate:schema")
        if not absent(schema) and re.fullmatch(r"[1-9][0-9]*", str(schema)):
            return "org.keelstate:schema"
        # Compatibility with datasets carrying Keelstate identity and role.
        if (absent(schema) and not absent(p.get("org.keelstate:dataset"))
                and not absent(p.get("org.keelstate:role"))):
            return "org.keelstate:identity"
        for root in getattr(self.o, "managed_root", []):
            if within(n, root):
                return "managed-root"
        return getattr(self, "inferred_replicas", {}).get(n)

    def discover_replicas(self) -> None:
        """Recognize replicas without markers: default backend streams omit user properties."""
        self.inferred_replicas = {}
        if self.o.all_datasets:
            return
        marked = {n for n in self.ds if self.is_managed(n)}
        guids = {}
        for n in sorted(marked):
            for h in self.history(n):
                short = re.split(r"[@#]", h["name"], maxsplit=1)[-1]
                if short.startswith(("ks-pitr-", "ks-repl-")) and not absent(h["guid"]):
                    guids.setdefault(h["guid"], n)

        for src, dst in self.o.replication:
            if src in marked and dst in self.ds and dst not in marked:
                # Explicit operator mapping identifies this destination as a replica.
                self.inferred_replicas[dst] = f"replication:{src}"

        for n, p in self.ds.items():
            if n in marked or n in self.inferred_replicas:
                continue
            if p.get("readonly") != "yes" and p.get("readonly") != "on":
                continue
            for h in self.history(n):
                src = guids.get(h["guid"])
                if src and src != n:
                    self.inferred_replicas[n] = f"snapshot-guid:{src}"
                    break

        # Include unmounted, read-only initial or incremental receives only when
        # they contain Keelstate-specific snapshot names.
        for n, p in list(self.ds.items()):
            if n in marked or n in self.inferred_replicas:
                continue
            if p.get("readonly") not in ("on", "yes") or p.get("mounted") != "no":
                continue
            if any(re.fullmatch(r"ks-repl-\d{8}T\d{6}Z-\d+",
                                s["name"].split("@", 1)[-1]) or
                   re.fullmatch(r"ks-pitr-[a-z0-9_-]+-e\d+-g\d+-\d{8}T\d{6}Z(?:-[a-z0-9_-]+)?",
                                s["name"].split("@", 1)[-1])
                   for s in self.snaps.get(n, [])):
                self.inferred_replicas[n] = "keelstate-replica-snapshot"

    def collect_holds(self) -> None:
        held: Dict[str, Dict[str, Any]] = {}
        for n in self.selected():
            for s in self.snaps.get(n, []):
                refs = num(s.get("userrefs"))
                if refs is None:
                    self.add("holds", "unknown", "hold_count_unknown", s["name"],
                             "snapshot hold count unavailable")
                elif refs > 0:
                    held[s["name"]] = s
        names = list(held)
        seen: Dict[str, int] = {}
        for i in range(0, len(names), 64):
            batch = names[i:i + 64]
            try:
                res = self.run(["zfs", "holds", "-Hp"] + batch, check_rc=False)
                for h in rows(res.out, ["name", "tag", "time"]):
                    if h["name"] not in batch:
                        raise CheckError("unexpected snapshot in hold listing")
                    t = num(h["time"])
                    item = {"snapshot": h["name"], "tag": h["tag"],
                            "created": t, "age_seconds": None if t is None else int(max(0, self.now - t))}
                    self.holds.append(item)
                    seen[h["name"]] = seen.get(h["name"], 0) + 1
                if res.rc != 0:
                    raise CheckError(f"zfs holds failed with exit code {res.rc}")
                for n in batch:
                    if seen.get(n, 0) != int(num(held[n]["userrefs"]) or 0):
                        self.add("holds", "unknown", "hold_count_changed", n,
                                 "hold listing differs from snapshot count; state may have changed during collection")
            except CheckError as e:
                self.unknown("holds", self.scopes[0] if self.scopes else "holds", e)

    def check_holds(self) -> None:
        self.data["holds"] = {"holds": self.holds}
        deferred = {
            s["name"] for n in self.selected() for s in self.snaps.get(n, [])
            if s.get("defer_destroy") == "on"
        }
        for h in self.holds:
            snap, tag, age = h["snapshot"], h["tag"], h["age_seconds"]
            ds = parent_of_ref(snap)
            detail = dict(tag=tag, age_seconds=age)
            if snap in deferred:
                self.add("holds", "warning", "hold_blocks_destroy", snap,
                         "hold prevents destruction of a snapshot marked for deferred deletion", **detail)
            if tag.startswith("ks:repl:"):
                peer = tag[len("ks:repl:"):]
                sn = next((s for s in self.snaps.get(ds, []) if s["name"] == snap), None)
                covered = False
                for b in self.bookmarks.get(ds, []):
                    m = re.fullmatch(r"ks-repl-(.+)-g(\d+)", b["name"].split("#", 1)[-1])
                    if m and m.group(1) == peer and sn is not None and b["txg"] >= sn["txg"]:
                        covered = True
                if age is None:
                    self.add("holds", "unknown", "hold_age_unknown", snap,
                             "cannot determine temporary replication hold age", **detail)
                elif age >= self.o.hold_max_age:
                    self.add("holds", "warning", "leaked_hold", snap,
                             "temporary replication hold exceeded its maximum age",
                             bookmark_covers_snapshot=covered, **detail)
                elif covered and age >= min(300, self.o.hold_max_age):
                    self.add("holds", "warning", "leaked_hold", snap,
                             "replication bookmark already covers this snapshot, but its temporary hold remains",
                             bookmark_covers_snapshot=True, **detail)
            elif tag == "ks:pin":
                if any(fnmatch.fnmatchcase(snap, pat) for pat in self.o.retain):
                    pass
            elif any(fnmatch.fnmatchcase(tag, pat) for pat in self.o.keep_hold):
                pass
            elif age is not None and age >= self.o.hold_max_age:
                self.add("holds", "info", "foreign_hold", snap,
                         "unrecognized hold retained; ownership is unknown and it was not classified as leaked",
                         **detail)

    def check_receive(self) -> None:
        pending = {n: p["receive_resume_token"] for n, p in self.selected().items()
                   if not absent(p.get("receive_resume_token"))}
        for n, p in self.selected().items():
            if n.split("/")[-1] == "%recv" and n.rsplit("/", 1)[0] not in pending:
                self.add("receive", "warning", "partial_receive_dataset", n,
                         "partial receive dataset is present")
        active: List[List[str]] = []
        process_known = True
        if pending:
            try:
                info = json.loads(self.run(["receivers"]).out)
                if "error" in info:
                    raise CheckError("cannot inspect receive processes")
                active = info.get("receivers", [])
                if info.get("incomplete"):
                    process_known = False
            except (CheckError, ValueError, TypeError) as e:
                process_known = False
                self.unknown("receive", "processes", e)
        prev: Dict[str, Any] = {}
        try:
            prev = self.previous.get("checks", {}).get("receive", {}).get("data", {})
            if not isinstance(prev, dict):
                prev = {}
        except AttributeError:
            prev = {}
        for n, token in pending.items():
            fp = hashlib.sha256(token.encode()).hexdigest()[:20]
            first = self.now
            old = prev.get(n, {})
            if isinstance(old, dict) and old.get("fingerprint") == fp:
                t = num(old.get("first_seen"))
                if t is not None and t <= self.now:
                    first = t
            observed = int(max(0, self.now - first))
            matching = False
            for args in active:
                for arg in args[2:]:
                    a = arg.split("@", 1)[0]
                    if a == n or (n.startswith(a + "/") and any(
                            x == "-d" or x == "-e" or
                            (x.startswith("-") and not x.startswith("--") and ("d" in x[1:] or "e" in x[1:]))
                            for x in args[2:])):
                        matching = True
            d = dict(fingerprint=fp, first_seen=first, observed_seconds=observed,
                     active_receive=matching)
            self.data["receive"][n] = d
            if matching and observed < self.o.receive_max_age:
                self.add("receive", "info", "receive_active", n,
                         "resume token exists while a matching receive process is running")
            elif observed >= self.o.receive_max_age:
                self.add("receive", "warning", "receive_stuck", n,
                         "the same receive resume token persisted across observations",
                         observed_seconds=observed, active_receive=matching)
            elif not process_known:
                self.add("receive", "warning", "receive_pending", n,
                         "saved receive resume token; process state could not be fully determined")
            else:
                self.add("receive", "warning", "receive_interrupted", n,
                         "saved receive resume token and no active receive process",
                         hint="ZFS does not store the token's creation time; pass a previous report with --previous to track age")

    def check_keys(self) -> None:
        metadata: Dict[str, Dict[str, Any]] = {}
        checked_locations: set = set()
        for n, p in self.selected().items():
            enc = p.get("encryption")
            if enc == "off":
                if self.o.require_encryption and (self.is_managed(n) or n in self.o.profile_map):
                    self.add("keys", "warning", "dataset_unencrypted", n,
                             "dataset is not encrypted but encryption is required")
                continue
            if absent(enc):
                self.add("keys", "unknown", "encryption_unknown", n, "encryption status unavailable")
                continue
            status = p.get("keystatus")
            root = p.get("encryptionroot")
            if absent(root):
                root = n
            loc = p.get("keylocation")
            kind = "none"
            if loc == "prompt":
                kind = "prompt"
            elif loc and loc.startswith("file://"):
                kind = "file"
            elif loc and re.match(r"https?://", loc):
                kind = "https" if loc.startswith("https://") else "http"
            elif not absent(loc):
                kind = "other"
            self.data["keys"][n] = {"encryption": enc, "encryption_root": root,
                                    "keystatus": status, "keylocation_type": kind}
            standby = p.get("org.keelstate:role") in ("standby", "quarantine", "fenced")
            if (n in getattr(self, "inferred_replicas", {}) and absent(p.get("org.keelstate:role"))
                    and p.get("readonly") in ("on", "yes")):
                standby = True
            if status == "unavailable":
                sev = "warning" if (standby or self.o.allow_locked) and p.get("mounted") != "yes" and not self.o.strict_keys else "critical"
                self.add("keys", sev, "key_unavailable", n,
                         "encryption key is not loaded", encryption_root=root,
                         role=p.get("org.keelstate:role"))
            elif status != "available":
                self.add("keys", "unknown", "key_status_unknown", n,
                         "unexpected key status for an encrypted dataset", keystatus=status)
            if kind == "file" and loc:
                path = unquote(loc[len("file://"):])
                ident = (root, path)
                if ident in checked_locations:
                    continue
                checked_locations.add(ident)
                if not path.startswith("/"):
                    self.add("keys", "unknown", "key_location_invalid", root or n,
                             "file key location is not an absolute path")
                    continue
                try:
                    if path not in metadata:
                        metadata[path] = json.loads(self.run(["keymeta", "--", path]).out)
                    m = metadata[path]
                    if "error" in m:
                        raise CheckError("cannot inspect key file metadata")
                    good = m.get("exists") and m.get("regular") and m.get("readable") and (m.get("size") or 0) > 0
                    if not good:
                        sev = "warning" if status == "available" else "critical"
                        self.add("keys", sev, "key_file_unavailable", root or n,
                                 "configured key file is missing, empty, unreadable, or not a regular file",
                                 key_loaded=status == "available")
                except (CheckError, ValueError, AttributeError) as e:
                    self.unknown("keys", root or n, e)
            elif kind == "https" or kind == "http":
                if status != "available":
                    self.add("keys", "info", "remote_key_not_probed", n,
                             "remote key location was not contacted")

    def read_arc(self) -> Dict[str, int]:
        out = self.run(["cat", ARC]).out
        d: Dict[str, int] = {}
        for line in out.splitlines():
            f = line.split()
            if len(f) == 3 and re.fullmatch(r"-?\d+", f[2]):
                d[f[0]] = int(f[2])
        if not all(k in d for k in ("size", "c", "c_min", "c_max")):
            raise CheckError("ARC statistics are missing required fields")
        return d

    def check_arc(self) -> None:
        try:
            a = self.read_arc()
            b = a
            sampled = self.o.arc_interval > 0
            if sampled:
                self.r.sleep(self.o.arc_interval)
                b = self.read_arc()
            memout = self.run(["cat", MEM]).out
            mem: Dict[str, int] = {}
            for line in memout.splitlines():
                m = re.match(r"^(\w+):\s+(\d+)", line)
                if m:
                    mem[m.group(1)] = int(m.group(2)) * 1024
            total = mem.get("MemTotal")
            available = mem.get("MemAvailable")
            d: Dict[str, Any] = {
                "size_bytes": b["size"], "target_bytes": b["c"],
                "min_bytes": b["c_min"], "max_bytes": b["c_max"],
                "memory_total_bytes": total, "memory_available_bytes": available,
                "sample_interval_seconds": self.o.arc_interval if sampled else 0,
            }
            deltas: Dict[str, int] = {}
            if sampled:
                for k in ("memory_throttle_count", "memory_direct_count", "memory_indirect_count"):
                    if k in a and k in b:
                        if b[k] < a[k]:
                            self.add("arc", "unknown", "arc_counter_reset", "arc",
                                     "ARC counter decreased between samples", counter=k)
                        else:
                            deltas[k] = b[k] - a[k]
            d["counter_deltas"] = deltas
            d["cumulative_counters"] = {k: b[k] for k in (
                "memory_throttle_count", "memory_direct_count", "memory_indirect_count") if k in b}
            h = b.get("hits", 0)
            mi = b.get("misses", 0)
            d["hit_ratio"] = round(h / (h + mi), 4) if h + mi else None
            self.data["arc"] = d
            if deltas.get("memory_throttle_count", 0) or deltas.get("memory_direct_count", 0) or deltas.get("memory_indirect_count", 0):
                self.add("arc", "warning", "arc_reclaim_pressure", "arc",
                         "ARC recorded memory pressure during the sampling interval", deltas=deltas)
            if not total or available is None:
                self.add("arc", "unknown", "memory_unknown", "arc", "system memory information unavailable")
            else:
                pct = round(100 * available / total, 2)
                d["memory_available_percent"] = pct
                if pct <= self.o.memory_crit:
                    self.add("arc", "critical", "memory_critical", "arc",
                             "system available memory is critically low", available_percent=pct)
                elif pct <= self.o.memory_warn:
                    self.add("arc", "warning", "memory_low", "arc",
                             "system available memory is low", available_percent=pct)
                span = b["c_max"] - b["c_min"]
                if span > 0 and (b["c"] - b["c_min"]) / span <= 0.10 and pct <= max(20, self.o.memory_warn):
                    self.add("arc", "warning", "arc_near_minimum", "arc",
                             "ARC target has shrunk close to its minimum while memory is limited")
            if b["c_max"] > 0 and b["size"] > b["c_max"] * 1.10:
                self.add("arc", "warning", "arc_above_max", "arc",
                         "ARC size exceeds its maximum by more than 10%")
            try:
                psi = self.run(["cat", PSI], check_rc=False)
                if psi.rc == 0:
                    parsed: Dict[str, Dict[str, float]] = {}
                    for line in psi.out.splitlines():
                        fields = line.split()
                        if fields:
                            vals = {}
                            for f in fields[1:]:
                                if "=" in f:
                                    k, v = f.split("=", 1)
                                    x = num(v)
                                    if x is not None:
                                        vals[k] = x
                            parsed[fields[0]] = vals
                    d["pressure"] = parsed
                    some = parsed.get("some", {}).get("avg10", 0)
                    full = parsed.get("full", {}).get("avg10", 0)
                    if full >= 10:
                        self.add("arc", "critical", "memory_pressure", "arc",
                                 "high full memory pressure", full_avg10=full)
                    elif some >= 10 or full >= 1:
                        self.add("arc", "warning", "memory_pressure", "arc",
                                 "elevated memory pressure", some_avg10=some, full_avg10=full)
                else:
                    self.add("arc", "info", "psi_unavailable", "arc", "memory PSI is unavailable on this system")
            except CheckError as e:
                self.unknown("arc", "memory_pressure", e)
        except CheckError as e:
            self.unknown("arc", "arc", e)

    def profile_class(self, n: str) -> Tuple[str, str]:
        classes = self.profile["classes"]
        # Explicit CLI assignments override dataset metadata.
        matches = [k for k in self.o.profile_map if within(n, k)]
        if matches:
            k = max(matches, key=len)
            return self.o.profile_map[k], f"cli:{k}"
        # Walk upward so a child named sqlite can choose its own profile even if
        # the parent has an inherited metadata value.
        parts = n.split("/")
        for i in range(len(parts), 0, -1):
            cur = "/".join(parts[:i])
            if cur.split("/")[-1].lower() in ("sqlite", "archive"):
                return cur.split("/")[-1].lower(), f"name:{cur}"
            # Values are effective ZFS properties; inherited values are identical.
        label = self.ds[n].get("org.keelstate:profile")
        if not absent(label):
            if label in classes:
                return str(label), "org.keelstate:profile"
            if label == self.profile.get("id"):
                return "default", "org.keelstate:profile"
            self.add("profile", "warning", "profile_label_unknown", n,
                     "unknown dataset profile label; comparing with default profile")
        return "default", "default"

    def check_profile(self) -> None:
        selected = self.selected()
        explicit_profiles = self.o.profile_map
        for n in explicit_profiles:
            if n in self.ds and not self.included(n):
                continue
            if n not in self.ds:
                self.add("profile", "unknown", "profile_dataset_missing", n,
                         "dataset specified by --profile-map was not found")
        for n, p in selected.items():
            children = any(c != n and within(c, n) for c in selected)
            if n.split("/")[-1] == "%recv":
                continue
            # Container parents (pool/<parent>) hold managed datasets but are not datasets themselves.
            if (children and "/" in n and n.count("/") == 1 and n not in explicit_profiles
                    and self.management_reason(n) is None):
                continue
            if ("/" not in n and children and not self.o.include_roots and n not in explicit_profiles
                    and getattr(self.o, "all_datasets", False)):
                continue
            cls, why = self.profile_class(n)
            expected = dict(self.profile["classes"][cls])
            if p.get("type") == "volume":
                expected.pop("recordsize", None)
                expected.pop("atime", None)
                expected.pop("xattr", None)
                expected.pop("dnodesize", None)
                expected.pop("relatime", None)
            drift: Dict[str, Any] = {}
            missing = []
            for prop, want in expected.items():
                actual = p.get(prop)
                if actual is None or actual == "":
                    missing.append(prop)
                    continue
                if prop in ("recordsize", "special_small_blocks"):
                    same = size(actual) is not None and size(actual) == size(want)
                else:
                    same = actual.lower() == want.lower()
                if not same:
                    drift[prop] = {"expected": want, "actual": actual}
            dedup = p.get("dedup")
            if dedup is not None:
                # Dedup is an opt-in decision per dataset; blake3 is permitted.
                base = dedup.split(",")[0]
                if base not in ("off", "blake3"):
                    drift["dedup"] = {"expected": "off or blake3", "actual": dedup}
                elif "dedup" in drift and base in ("off", "blake3"):
                    # Default recommendation allows measured per-dataset blake3.
                    if "dedup" not in self.profile["classes"][cls]:
                        drift.pop("dedup")
            self.data["profile"][n] = {"profile": cls, "selection": why,
                                       "dedup": dedup, "drift": drift}
            if missing:
                self.add("profile", "unknown", "profile_properties_missing", n,
                         "some recommended properties could not be read", properties=missing)
            if p.get("sync") == "disabled":
                self.add("profile", "critical", "sync_disabled", n,
                         "sync=disabled can lose acknowledged writes")
            other = {k: v for k, v in drift.items() if not (k == "sync" and v["actual"] == "disabled")}
            if other:
                self.add("profile", "warning", "profile_drift", n,
                         f"dataset differs from recommended {cls} profile", drift=other)

    def collect(self) -> Dict[str, Any]:
        self.version()
        self.check_arc()
        self.discover()
        for s in self.scopes:
            self.collect_scope(s)
        for src, dst in self.o.replication:
            self.collect_scope(src)
            self.collect_scope(dst)
        self.discover_replicas()
        if not self.o.all_datasets:
            kept = []
            self.skipped_pools = []
            for pool in self.pools:
                has_managed = any(n.split("/")[0] == pool and self.is_managed(n) for n in self.ds)
                failed = any(sc.split("/")[0] == pool and sc not in self.ds for sc in self.scopes)
                if has_managed or failed:
                    kept.append(pool)
                else:
                    self.skipped_pools.append(pool)
            self.pools = kept
            if self.scopes and not self.selected():
                self.add("profile", "info", "no_managed_datasets", "datasets",
                         "no Keelstate-managed datasets found; use --all-datasets to inspect all datasets")
        if self.pools or self.ds:
            stages = [
                ("pools", self.check_pools),
                ("holds", self.collect_holds),
                ("replication", self.check_replication),
                ("receive", self.check_receive),
                ("holds", self.check_holds),
                ("keys", self.check_keys),
                ("profile", self.check_profile),
            ]
            for c, fn in stages:
                try:
                    fn()
                except (CheckError, ValueError, KeyError, TypeError) as e:
                    self.unknown(c, "doctor", f"{c}: {type(e).__name__}: {e}")
        checks: Dict[str, Any] = {}
        for c in CHECKS:
            checks[c] = {
                "status": worst([f["severity"] for f in self.findings if f["check"] == c]),
                "data": self.data[c],
            }
        status = worst([c["status"] for c in checks.values()])
        code = EXIT[status]
        return {
            "schema": SCHEMA,
            "generated_at": dt.datetime.fromtimestamp(self.now, dt.timezone.utc).isoformat(),
            "read_only": True,
            "status": status,
            "exit_code": code,
            "scope": self.scopes,
            "dataset_filter": "all" if self.o.all_datasets else "keelstate",
            "datasets_checked": sorted(self.selected()),
            "skipped_pools": getattr(self, "skipped_pools", []),
            "inferred_replicas": {n: v for n, v in sorted(getattr(self, "inferred_replicas", {}).items())
                                  if n in self.selected()},
            "summary": {s: sum(1 for f in self.findings if f["severity"] == s)
                        for s in ("critical", "unknown", "warning", "info")},
            "checks": checks,
            "findings": self.findings,
            "commands_run": getattr(self.r, "count", None),
        }


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise CheckError(message)


def nonnegative(v: str) -> float:
    try:
        n = float(v)
    except ValueError as e:
        raise argparse.ArgumentTypeError("expected a number") from e
    if not math.isfinite(n) or n < 0:
        raise argparse.ArgumentTypeError("expected a finite non-negative number")
    return n


def pair(v: str) -> Tuple[str, str]:
    if "=" not in v:
        raise argparse.ArgumentTypeError("expected LEFT=RIGHT")
    a, b = v.split("=", 1)
    return valid_dataset(a), valid_dataset(b)


def profile_pair(v: str) -> Tuple[str, str]:
    if "=" not in v:
        raise argparse.ArgumentTypeError("expected DATASET=PROFILE")
    a, b = v.split("=", 1)
    if not b or not all(c.isalnum() or c in "_-" for c in b):
        raise argparse.ArgumentTypeError("invalid profile name")
    return valid_dataset(a), b


def default_profile_path() -> Path:
    here = Path(__file__).resolve().parent
    for p in (here / "props_candidates.json",):  # vendored default profile used for new datasets
        if p.is_file():
            return p


def parser() -> Parser:
    p = Parser(description="Read-only Keelstate ZFS doctor. JSON is always written to stdout.",
               epilog="Exit codes: 0 healthy; 1 warning; 2 usage/configuration error; 3 critical; 4 incomplete/unknown.")
    p.add_argument("--pool", type=valid_dataset, action="append", default=[], help="check a pool; repeatable")
    p.add_argument("--dataset", type=valid_dataset, action="append", default=[], help="check a dataset subtree; repeatable")
    p.add_argument("--profile", type=Path, help="PROPS-CANDIDATES.json; defaults to adjacent shared profile or bundled copy")
    p.add_argument("--profile-map", type=profile_pair, action="append", default=[], metavar="DATASET=PROFILE")
    p.add_argument("--managed-root", type=valid_dataset, action="append", default=[],
                   metavar="DATASET",
                   help="treat all datasets in this subtree as managed by Keelstate; repeatable")
    p.add_argument("--all-datasets", action="store_true",
                   help="inspect all datasets, including those not marked as managed by Keelstate")
    p.add_argument("--include-roots", action="store_true", help="also compare pool root datasets with the profile")
    p.add_argument("--replication", type=pair, action="append", default=[], metavar="SOURCE=DESTINATION",
                   help="compare replication between datasets on the inspected host; repeatable")
    p.add_argument("--previous", type=Path, help="previous doctor JSON report, used to track resume-token age")
    p.add_argument("--ssh", help="inspect a remote host using SSH")
    p.add_argument("--sudo", action="store_true", help="run read-only inspection commands through sudo -n")
    p.add_argument("--timeout", type=nonnegative, default=10, help="per-command timeout in seconds")
    p.add_argument("--deadline", type=nonnegative, default=60, help="overall command deadline in seconds")
    p.add_argument("--capacity-warn", type=nonnegative, default=80)
    p.add_argument("--capacity-crit", type=nonnegative, default=90)
    p.add_argument("--fragmentation-warn", type=nonnegative, default=50)
    p.add_argument("--fragmentation-crit", type=nonnegative, default=80)
    p.add_argument("--dataset-free-warn", type=nonnegative, default=64 * 1024 * 1024,
                   help="warn when a quota-limited dataset has at most this many bytes available")
    p.add_argument("--lag-warn", type=nonnegative, default=3600, help="replication lag warning, seconds")
    p.add_argument("--lag-crit", type=nonnegative, default=86400, help="replication lag critical, seconds")
    p.add_argument("--hold-max-age", type=nonnegative, default=3600)
    p.add_argument("--receive-max-age", type=nonnegative, default=3600)
    p.add_argument("--keep-hold", action="append", default=[], help="glob of additional intentional hold tags")
    p.add_argument("--scrub-days", type=nonnegative, default=35, help="0 disables overdue scrub warnings")
    p.add_argument("--arc-interval", type=nonnegative, default=1, help="seconds between ARC samples; 0 takes one sample")
    p.add_argument("--memory-warn", type=nonnegative, default=10, help="available memory warning percentage")
    p.add_argument("--memory-crit", type=nonnegative, default=5, help="available memory critical percentage")
    p.add_argument("--require-encryption", action="store_true")
    p.add_argument("--allow-locked", action="store_true", help="treat unloaded keys on unmounted datasets as warnings")
    p.add_argument("--strict-keys", action="store_true", help="treat every unloaded encryption key as critical")
    p.add_argument("--strict", action="store_true", help="treat degraded pools as critical")
    p.add_argument("--json", action="store_true", help="JSON output (default)")
    p.add_argument("--pretty", action="store_true", help="indent JSON output")
    return p


def emit(obj: Dict[str, Any], pretty: bool = False) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2 if pretty else None,
                     separators=None if pretty else (",", ":"), allow_nan=False))


REMOTE_BOOT = r"""
import sys, json, types, resource, signal
payload = json.load(sys.stdin)
resource.setrlimit(resource.RLIMIT_AS, (min(900*1024*1024, resource.getrlimit(resource.RLIMIT_AS)[0]) if resource.getrlimit(resource.RLIMIT_AS)[0] != resource.RLIM_INFINITY else 900*1024*1024, resource.getrlimit(resource.RLIMIT_AS)[1]))
m = types.ModuleType("ks_zfs_doctor")
m.__file__ = "/nonexistent/ops/ks_zfs_doctor.py"
sys.modules[m.__name__] = m
exec(compile(payload["source"], m.__file__, "exec"), m.__dict__)
o = m.argparse.Namespace(**payload["options"])
signal.alarm(max(1, int(o.deadline) + 5))
r = m.SystemRunner(timeout=o.timeout, deadline=o.deadline)
report = m.Doctor(r, o, payload["profile"], previous=payload["previous"]).collect()
json.dump(report, sys.stdout, ensure_ascii=False, allow_nan=False)
"""


def remote_report(o: argparse.Namespace, profile: Dict[str, Any],
                  previous: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Run the read-only doctor over one SSH connection, without installing files."""
    import tempfile
    options = {k: str(v) if isinstance(v, Path) else v for k, v in vars(o).items()}
    payload = {
        "source": Path(__file__).read_text(encoding="utf8"),
        "options": options,
        "profile": profile,
        "previous": previous,
    }
    remote = ["env", "LC_ALL=C", "python3", "-c", REMOTE_BOOT]
    if o.sudo:
        remote = ["sudo", "-n", "--"] + remote
    argv = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", "ConnectTimeout=10", "-o", "ControlMaster=no", "--", o.ssh,
            shlex.join(remote)]
    with tempfile.TemporaryFile() as inp, tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        inp.write(json.dumps(payload).encode("utf8"))
        inp.seek(0)
        p = subprocess.Popen(argv, stdin=inp, stdout=out, stderr=err, start_new_session=True)
        try:
            try:
                rc = p.wait(timeout=o.deadline + 15)
            except subprocess.TimeoutExpired:
                return error_report("remote diagnostic timed out")
        finally:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait()
        out.seek(0)
        data = out.read(MAX_OUTPUT + 1)
        if rc != 0:
            return error_report(f"remote diagnostic failed with exit code {rc}")
        if len(data) > MAX_OUTPUT:
            return error_report("remote diagnostic output exceeded limit")
        try:
            report = json.loads(data)
        except ValueError:
            return error_report("remote diagnostic returned invalid JSON")
        if not isinstance(report, dict) or report.get("schema") != SCHEMA or report.get("exit_code") not in (0, 1, 3, 4):
            return error_report("remote diagnostic returned an invalid report")
        return report


def error_report(message: str) -> Dict[str, Any]:
    return {"schema": SCHEMA, "status": "unknown", "exit_code": 4,
            "read_only": True, "error": message}


def main(argv: Optional[Sequence[str]] = None, runner: Any = None,
         now: Optional[float] = None) -> int:
    pretty = False
    try:
        o = parser().parse_args(argv)
        pretty = o.pretty
        for pool in o.pool:
            if "/" in pool:
                raise CheckError("--pool expects a pool name")
        if o.ssh and (o.ssh.startswith("-") or not re.fullmatch(r"[A-Za-z0-9_.@:\[\]-]+", o.ssh)):
            raise CheckError("invalid SSH destination")
        if o.timeout <= 0 or o.deadline <= 0 or o.arc_interval > 10:
            raise CheckError("timeouts must be positive and ARC interval must be at most 10 seconds")
        for w, c in (("capacity_warn", "capacity_crit"), ("fragmentation_warn", "fragmentation_crit"),
                     ("lag_warn", "lag_crit")):
            if getattr(o, w) > getattr(o, c):
                raise CheckError(f"{w} must not exceed {c}")
        if o.memory_crit > o.memory_warn:
            raise CheckError("memory_crit must not exceed memory_warn")
        if o.allow_locked and o.strict_keys:
            raise CheckError("--allow-locked and --strict-keys conflict")
        o.profile_map = dict(o.profile_map)
        o.retain = []
        profile = load_profile(o.profile or default_profile_path())
        unknown = sorted({v for v in o.profile_map.values() if v not in profile["classes"]})
        if unknown:
            raise CheckError(f"unknown profile in --profile-map: {', '.join(unknown)}; "
                             f"known: {', '.join(sorted(profile['classes']))}")
        previous = None
        if o.previous:
            try:
                if o.previous.stat().st_size > MAX_OUTPUT:
                    raise ValueError("previous report is too large")
                previous = json.loads(o.previous.read_text(encoding="utf8"))
                if not isinstance(previous, dict) or previous.get("schema") != SCHEMA:
                    raise ValueError("not a Keelstate doctor report")
            except (OSError, ValueError) as e:
                raise CheckError(f"cannot read previous report: {e}") from e
        if o.ssh and runner is None:
            report = remote_report(o, profile, previous)
        else:
            r = runner if runner is not None else SystemRunner(o.ssh, o.sudo, o.timeout, o.deadline)
            report = Doctor(r, o, profile, now=now, previous=previous).collect()
        emit(report, pretty)
        return int(report["exit_code"])
    except CheckError as e:
        emit({"schema": SCHEMA, "status": "error", "exit_code": 2, "error": str(e)}, pretty)
        return 2
    except Exception as e:
        emit({"schema": SCHEMA, "status": "unknown", "exit_code": 4,
              "error": f"internal diagnostic error: {type(e).__name__}"}, pretty)
        return 4
    except KeyboardInterrupt:
        emit({"schema": SCHEMA, "status": "unknown", "exit_code": 4, "error": "interrupted"}, pretty)
        return 4


if __name__ == "__main__":
    try:
        import resource
        _limit = 900 * 1024 * 1024
        _soft, _hard = resource.getrlimit(resource.RLIMIT_AS)
        if _soft != resource.RLIM_INFINITY:
            _limit = min(_limit, _soft)
        resource.setrlimit(resource.RLIMIT_AS, (_limit, _hard))
    except (ImportError, ValueError, OSError):
        pass
    sys.exit(main())

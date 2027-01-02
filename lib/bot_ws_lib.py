#!/usr/bin/env python3
"""Shared library for bot-ws and grailctl (ZeroFS-on-S3 Workspace Manager)."""
import contextlib
import errno
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple


_LIB_DIR = os.path.dirname(os.path.realpath(__file__))
def _resolve_default_zerofs_bin() -> str:
    """Find ZeroFS when no explicit path is configured.

    Search order: next to this checkout/install (<root>/bin/zerofs), the installer
    prefix (~/.local/share/keelstate/bin/zerofs or $GRAIL_PREFIX), then PATH.
    Falls back to <root>/bin/zerofs so error messages name the expected location.
    """
    import shutil as _shutil
    beside = os.path.abspath(os.path.join(_LIB_DIR, "..", "bin", "zerofs"))
    prefix = os.environ.get("GRAIL_PREFIX") or os.path.join(os.path.expanduser("~"), ".local", "share", "keelstate")
    candidates = [beside, os.path.join(prefix, "bin", "zerofs")]
    on_path = _shutil.which("zerofs")
    if on_path:
        candidates.append(on_path)
    for c in candidates:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    return beside


DEFAULT_ZEROFS_BIN = _resolve_default_zerofs_bin()
DEFAULT_STATE_DIR = os.path.join(tempfile.gettempdir(), f"bot-ws-state-{os.getuid()}")


def default_runtime_dir() -> str:
    shm = "/dev/shm"
    if os.path.isdir(shm) and os.access(shm, os.W_OK):
        return os.path.join(shm, f"bot-ws-runtime-{os.getuid()}")
    return os.path.join(tempfile.gettempdir(), f"bot-ws-runtime-{os.getuid()}")


class InvalidPasswordError(RuntimeError):
    """Raised when ZeroFS rejects the encryption password without damaging the volume."""


class ROPasswordCheckError(RuntimeError):
    """Raised when --read-only password check times out or fails on an existing volume (fail-closed)."""
    pass


class ROBucketMissingError(ROPasswordCheckError):
    """Raised when the read-only check reports that the configured S3 bucket does not exist."""
    pass


def parse_valid_owner_record(rec: Any) -> Optional[Tuple[str, int]]:
    """Validate owner.json payload strictly: non-empty string owner and positive int (non-bool) epoch."""
    if not isinstance(rec, dict):
        return None
    owner = rec.get("owner")
    epoch = rec.get("epoch")
    if not isinstance(owner, str) or not owner.strip():
        return None
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch <= 0:
        return None
    return owner.strip(), epoch


def unlink_compat_symlink_if_ours(link_path: str, our_basename: str) -> bool:
    """Remove compat symlink zerofs.toml only if it still points at our instance config.

    Rename the directory entry aside first, then inspect the moved entry. If a successor
    replaced the symlink between our check and the rename, the moved entry is theirs and
    is restored (unless the successor already published a newer link).
    """
    if not link_path or not our_basename:
        return False
    tmp = f"{link_path}.del.{os.getpid()}.{secrets.token_hex(3)}"
    try:
        os.rename(link_path, tmp)
    except OSError:
        return False
    try:
        if os.path.islink(tmp) and os.readlink(tmp) == our_basename:
            os.unlink(tmp)
            return True
    except OSError:
        pass
    # Not ours: restore if nothing newer occupies the name.
    try:
        if not os.path.lexists(link_path):
            os.rename(tmp, link_path)
        else:
            os.unlink(tmp)
    except OSError:
        pass
    return False


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


def normalize_ws_env_suffix(workspace: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "_", workspace.strip()).upper().strip("_")


_VERIFIER_ROUNDS = 600_000
_VERIFIER_PREFIX = f"v2$pbkdf2-sha256${_VERIFIER_ROUNDS}$"


def _session_paths(runtime_dir: str, dataset_id: str) -> Tuple[str, str]:
    # A configured runtime_dir may be persistent. Never put a fast password
    # check there, even if it is private. Check the actual mounted device.
    root = os.lstat(runtime_dir)
    if root.st_uid != os.getuid() or root.st_mode != stat.S_IFDIR | 0o700:
        raise ValueError("unsafe runtime directory")
    device = f"{os.major(root.st_dev)}:{os.minor(root.st_dev)}"
    with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as mounts:
        if not any(line.split()[2] == device and " - tmpfs " in line for line in mounts):
            raise ValueError("persistent runtime directory")
    workspace = os.path.join(runtime_dir, "workspaces", dataset_id)
    for directory in (os.path.dirname(workspace), workspace):
        info = os.lstat(directory)
        if (not stat.S_ISDIR(info.st_mode) or info.st_dev != root.st_dev
                or info.st_uid != os.getuid() or info.st_mode & 0o022):
            raise ValueError("unsafe session directory")
    return os.path.join(runtime_dir, ".pw_session_key"), os.path.join(workspace, "pw_session.json")


def _session_read(path: str, limit: int) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or info.st_mode != stat.S_IFREG | 0o600 or info.st_size > limit:
            raise ValueError("unsafe session file")
        return f.read(limit + 1)


def _session_mac(key: bytes, dataset_id: str, password: str, salt: str, verifier: str) -> str:
    if len(key) != 32:
        raise ValueError("invalid session key")
    msg = bytearray()
    for field in ("v2-ok", dataset_id, salt, verifier):
        data = field.encode("utf-8")
        msg.extend(len(data).to_bytes(8, "big"))
        msg.extend(data)
    session_salt = hmac.digest(key, msg, "sha256")
    return hashlib.scrypt(
        password.encode("utf-8"), salt=session_salt, n=2048, r=8, p=1, dklen=32,
    ).hex()


def password_session_matches(runtime_dir: str, dataset_id: str, password: str, salt: str, verifier: str) -> bool:
    if not is_v2_password_verifier(verifier) or not isinstance(salt, str) or not salt or ":" in salt:
        return False
    try:
        key_path, path = _session_paths(runtime_dir, dataset_id)
        proof = json.loads(_session_read(path, 4096))
        if not isinstance(proof, dict) or proof.get("pw_salt") != salt or proof.get("pw_verifier") != verifier:
            return False
        expected = _session_mac(_session_read(key_path, 32), dataset_id, password, salt, verifier)
        return hmac.compare_digest(expected, proof.get("mac"))
    except (OSError, ValueError, TypeError, RecursionError):
        return False


def save_password_session(runtime_dir: str, dataset_id: str, password: str, salt: str, verifier: str) -> None:
    """Best effort only. Caller has already verified this exact tuple."""
    if not is_v2_password_verifier(verifier) or not isinstance(salt, str) or not salt or ":" in salt:
        return
    try:
        ensure_runtime_dir(runtime_dir, dataset_id)
        key_path, path = _session_paths(runtime_dir, dataset_id)
        try:
            fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            key = _session_read(key_path, 32)
        else:
            with os.fdopen(fd, "wb") as f:
                key = secrets.token_bytes(32)
                f.write(key)
        mac = _session_mac(key, dataset_id, password, salt, verifier)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".pw-")
        try:
            with os.fdopen(fd, "w") as f:
                json.dump(dict(pw_salt=salt, pw_verifier=verifier, mac=mac), f)
            os.replace(tmp, path)
        finally:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp)
    except (OSError, ValueError):
        pass


def derive_pbkdf2_verifier(dataset_id: str, password: str, salt: Optional[str] = None) -> Tuple[str, str]:
    """Store only the slow verifier, tagged in the existing owner/state field."""
    s = salt or os.urandom(16).hex()
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode(), f"grail-pw-verify-v2:{dataset_id}:{s}".encode(), _VERIFIER_ROUNDS,
    )
    return s, _VERIFIER_PREFIX + digest.hex()


# Compatibility for existing callers of the v2 verifier API.
make_password_verifier = derive_pbkdf2_verifier


def is_v2_password_verifier(expected_verifier: str) -> bool:
    if not isinstance(expected_verifier, str):
        return False
    # Legacy HMAC records require the caller's read-only ZeroFS check.
    if not expected_verifier.startswith(_VERIFIER_PREFIX):
        return False
    return bool(re.fullmatch(r"[0-9a-f]{64}", expected_verifier[len(_VERIFIER_PREFIX):]))


def verify_password_verifier(dataset_id: str, password: str, salt: str, expected_verifier: str) -> bool:
    if not isinstance(salt, str) or not salt or not is_v2_password_verifier(expected_verifier):
        return False
    _, actual = derive_pbkdf2_verifier(dataset_id, password, salt=salt)
    return hmac.compare_digest(actual, expected_verifier)


def derive_volume_password(master_key: str, dataset_id: str) -> str:
    """ER-1 deterministic per-volume ZeroFS password derivation with domain separation.
    Formula: HMAC-SHA256(key=master_key, msg='grail-zerofs-v1:' + dataset_id).hexdigest()[:32]
    """
    if not master_key or not dataset_id:
        raise ValueError("master_key and dataset_id are required for password derivation")
    return hmac.new(
        master_key.encode("utf-8"),
        f"grail-zerofs-v1:{dataset_id}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()[:32]


def parse_grail_bundle(bundle: str) -> Tuple[str, str, str]:
    """Parse GRAIL_BUNDLE ('ACCESS_KEY_ID:SECRET_ACCESS_KEY:MASTER_KEY') -> (ak, sk, master_key)."""
    parts = (bundle or "").strip().split(":", 2)
    if len(parts) != 3 or not all(parts):
        raise ValueError("Invalid GRAIL_BUNDLE format (expected ACCESS_KEY_ID:SECRET_ACCESS_KEY:MASTER_KEY)")
    return parts[0], parts[1], parts[2]


_CHILD_SECRET_NAMES = frozenset({
    "GRAIL_BUNDLE", "GRAIL_MASTER_KEY",
    "ZEROFS_PASSWORD", "BOT_WS_PASSWORD",
    "BOT_WS_ACCESS_KEY", "BOT_WS_SECRET_KEY",
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN",
})
_CHILD_SECRET_PREFIXES = ("ZEROFS_PASSWORD_", "BOT_WS_PASSWORD_")


_CHILD_SECRET_SUFFIXES = ("_PASSWORD", "_SECRET", "_SECRET_KEY", "_SECRET_ACCESS_KEY",
                          "_ACCESS_KEY_ID", "_MASTER_KEY", "_PRIVATE_KEY", "_TOKEN", "_AUTHORIZATION_TOKEN")


def sanitized_child_env() -> Dict[str, str]:
    """Return an environment copy without master secrets, S3 keys or volume passwords.

    Children (ZeroFS, watchdogs, otrace, checkpoint tools) read credentials from the
    0600 ZeroFS TOML, never from the environment, so none of these need to be inherited.
    """
    return {
        k: v for k, v in os.environ.items()
        if (k not in _CHILD_SECRET_NAMES and not k.startswith(_CHILD_SECRET_PREFIXES)
                and not k.upper().endswith(_CHILD_SECRET_SUFFIXES))
    }


def resolve_workspace_password(cfg: Dict[str, Any], workspace: str) -> Optional[str]:
    """Resolve per-workspace encryption password (env override > cfg map > default)."""
    suf = normalize_ws_env_suffix(workspace)
    for prefix in ("BOT_WS_PASSWORD_", "ZEROFS_PASSWORD_"):
        v = os.environ.get(prefix + suf)
        if v:
            return v
    pw_map = cfg.get("passwords")
    if isinstance(pw_map, dict) and pw_map.get(workspace):
        return str(pw_map[workspace])
    return cfg.get("password") or os.environ.get("ZEROFS_PASSWORD") or os.environ.get("BOT_WS_PASSWORD")


def redact_secrets(text: str, cfg: Optional[Dict[str, Any]] = None) -> str:
    if not text or not cfg:
        return text
    out = text
    secrets: List[str] = []
    for k in ("access_key", "secret_key", "password", "master_key", "bundle"):
        v = cfg.get(k)
        if v and isinstance(v, str) and len(v) >= 4:
            secrets.append(v)
    pw_map = cfg.get("passwords")
    if isinstance(pw_map, dict):
        for v in pw_map.values():
            if v and isinstance(v, str) and len(v) >= 4:
                secrets.append(v)
    for s in sorted(set(secrets), key=len, reverse=True):
        out = out.replace(s, "[REDACTED]")
    return out


def load_config(
    config_path: Optional[str] = None,
    state_dir_override: Optional[str] = None,
    runtime_dir_override: Optional[str] = None,
) -> Dict[str, Any]:
    """Load config from optional TOML/JSON file, overlaid with BOT_WS_* / AWS_* / ZEROFS_* env vars. Never logs secrets."""
    cfg: Dict[str, Any] = {}
    cpath = config_path or os.environ.get("BOT_WS_CONFIG")
    if cpath and os.path.exists(cpath):
        with open(cpath, "rb") as f:
            raw = f.read()
        if cpath.endswith(".toml"):
            import tomllib
            cfg = tomllib.loads(raw.decode("utf-8"))
        else:
            cfg = json.loads(raw.decode("utf-8"))

    def pick(env_keys: Tuple[str, ...], cfg_key: str, default: Optional[str] = None) -> Optional[str]:
        for ek in env_keys:
            val = os.environ.get(ek)
            if val is not None and val != "":
                return val
        cval = cfg.get(cfg_key)
        if cval is not None and cval != "":
            return str(cval)
        return default

    s3_url = pick(("BOT_WS_S3_URL",), "s3_url")
    s3_endpoint = pick(("BOT_WS_S3_ENDPOINT",), "s3_endpoint", "")
    access_key = pick(("BOT_WS_ACCESS_KEY", "AWS_ACCESS_KEY_ID"), "access_key")
    secret_key = pick(("BOT_WS_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"), "secret_key")
    password = pick(("BOT_WS_PASSWORD", "ZEROFS_PASSWORD"), "password")
    region = pick(("BOT_WS_REGION", "AWS_REGION"), "region", "us-east-1")
    allow_http = pick(("BOT_WS_ALLOW_HTTP",), "allow_http", None)
    if allow_http is None:
        allow_http = "true" if (s3_endpoint and s3_endpoint.startswith("http://")) else "false"
    state_dir = state_dir_override or pick(("BOT_WS_STATE_DIR",), "state_dir", DEFAULT_STATE_DIR)
    runtime_dir = runtime_dir_override or pick(("BOT_WS_RUNTIME_DIR",), "runtime_dir", default_runtime_dir())
    zerofs_bin = pick(("BOT_WS_ZEROFS_BIN",), "zerofs_bin", DEFAULT_ZEROFS_BIN)

    return {
        "s3_url": s3_url.rstrip("/") if s3_url else None,
        "s3_endpoint": s3_endpoint,
        "access_key": access_key,
        "secret_key": secret_key,
        "password": password,
        "passwords": cfg.get("passwords") if isinstance(cfg.get("passwords"), dict) else {},
        "region": region,
        "allow_http": str(allow_http).lower(),
        "state_dir": os.path.abspath(state_dir),
        "runtime_dir": os.path.abspath(runtime_dir),
        "zerofs_bin": zerofs_bin,
        # Opt-in ks_backend binding guard: keep the raw config value so bin/bot-ws can apply
        # GRAIL_KS_BACKEND_GUARD precedence and the same truthiness rules as grailctl.
        "ks_backend_guard": cfg.get("ks_backend_guard"),
    }


def require_s3_config(cfg: Dict[str, Any], workspace: Optional[str] = None) -> None:
    pw = resolve_workspace_password(cfg, workspace) if workspace else cfg.get("password")
    missing = [k for k in ("s3_url", "access_key", "secret_key") if not cfg.get(k)]
    if not pw:
        missing.append("password")
    if missing:
        raise ValueError(
            f"Missing required S3/ZeroFS configuration fields: {', '.join(missing)}. "
            f"Set BOT_WS_S3_URL, BOT_WS_ACCESS_KEY/AWS_ACCESS_KEY_ID, "
            f"BOT_WS_SECRET_KEY/AWS_SECRET_ACCESS_KEY, BOT_WS_PASSWORD/ZEROFS_PASSWORD (or --config)."
        )


def workspace_s3_url(cfg: Dict[str, Any], workspace: str) -> str:
    return f"{cfg['s3_url'].rstrip('/')}/{workspace.strip('/')}"


def branch_s3_url(cfg: Dict[str, Any], workspace: str, branch: str) -> str:
    return f"{cfg['s3_url'].rstrip('/')}/{workspace.strip('/')}/branches/{branch.strip('/')}"


def safe_dataset_id(dataset_id) -> bool:
    return (
        isinstance(dataset_id, str) and bool(dataset_id)
        and dataset_id not in (".", "..")
        and "/" not in dataset_id and chr(92) not in dataset_id
        and not any(ord(c) < 32 for c in dataset_id)
    )


def storage_identity(cfg):
    return {
        "s3_endpoint": str(cfg.get("s3_endpoint") or "").rstrip("/"),
        "s3_bucket": cfg.get("bucket"),
        "s3_prefix": str(cfg.get("prefix") or "").strip("/"),
    }


def matches_backend(record, cfg, partial=False):
    if not isinstance(record, dict):
        return False
    for field, current, strip in (
        ("s3_endpoint", cfg.get("s3_endpoint"), str.rstrip),
        ("s3_bucket", cfg.get("bucket"), None),
        ("s3_prefix", cfg.get("prefix"), str.strip),
    ):
        if partial and field not in record:
            continue
        saved = record.get(field)
        if not saved or not current:
            return False
        if strip:
            saved, current = strip(str(saved), "/"), strip(str(current), "/")
        if saved != current:
            return False
    return True


def reset_generation(directory: str) -> int:
    data = read_json_safe(os.path.join(directory, "pitr-reset-gen.json"))
    if isinstance(data, dict):
        try:
            return int(data.get("generation") or 0)
        except (TypeError, ValueError):
            return 0
    return 0


def generation_matches(directory, expected, cfg):
    if type(expected) is not int or expected != reset_generation(directory):
        return False
    path = os.path.join(directory, "pitr-migration.json")
    if not os.path.exists(path):
        return expected == 0
    migration = read_json_safe(path)
    if not isinstance(migration, dict) or migration.get("generation") != expected:
        return False
    # Older verified resets already pinned their destination in the binding.
    destination = migration.get("backend")
    if "backend" not in migration and migration.get("verified"):
        destination = read_json_safe(os.path.join(directory, "pitr-storage.json"))
    return matches_backend(destination, cfg)


class StorageBindingError(RuntimeError):
    exit_code = 6

    def __init__(self, reason, detail):
        super().__init__(f"{reason}: {detail}")
        self.reason = reason


class WorkspaceBinding:
    """Compare the exact destination to local evidence, independent of PITR mode.

    The workspace/history lock serializes this check and any following mutation
    against reset. A new unbound workspace may initialize without a remote probe.
    """
    def __init__(self, cfg, workspace):
        if not safe_dataset_id(workspace):
            raise StorageBindingError("dataset_unknown", "Invalid workspace name")
        self.workspace = workspace
        self.registry = cfg.get("registry_dir") or cfg["state_dir"]
        self.directory = os.path.join(self.registry, "workspaces", workspace)
        self.state_path = os.path.join(self.directory, "state.json")
        if "bucket" not in cfg:
            from s3_epoch import parse_s3_url
            bucket, prefix = parse_s3_url(cfg["s3_url"])
        else:
            bucket, prefix = cfg["bucket"], cfg["prefix"]
        self.cfg = {"bucket": bucket, "prefix": prefix, "s3_endpoint": cfg.get("s3_endpoint")}
        self.backend = storage_identity(self.cfg)
        self.url = f"s3://{bucket}/{str(prefix).strip('/')}".rstrip("/") + "/" + workspace

    def _record(self, name):
        path = os.path.join(self.directory, name)
        try:
            return read_state_strict(path)
        except FileNotFoundError:
            if not os.path.lexists(path):
                return None
        except (OSError, ValueError):
            pass
        raise StorageBindingError("invalid_storage_binding", f"Unreadable {name} for {self.workspace}")

    def check(self, *, allow_ring_repair=False):
        pin = self._record("pitr-storage.json")
        intent = self._record("pitr-intent.json")
        migration = self._record("pitr-migration.json")
        generation = self._record("pitr-reset-gen.json")
        repair = None
        if migration is not None:
            if migration.get("verified") is not True:
                if (allow_ring_repair and isinstance(migration.get("repair"), dict)
                        and matches_backend(pin, self.cfg)):
                    repair = migration["repair"]
                else:
                    raise StorageBindingError("storage_reset_unverified",
                                              f"Run grailctl pitr-check --dataset {self.workspace} before writing")
            if (not generation or type(generation.get("generation")) is not int
                    or not generation_matches(self.directory, migration.get("generation"), self.cfg)):
                raise StorageBindingError("storage_reset_changed", "Reset generation or destination changed")
            if not pin:
                raise StorageBindingError("invalid_storage_binding", "Missing verified reset binding")
        elif generation is not None:
            raise StorageBindingError("storage_reset_changed", "Missing reset barrier")

        state = self._record("state.json")
        transition = self._record("promote_handover.json") or {}
        records = [("pitr-storage.json", pin), ("pitr-intent.json", intent),
                   ("promote_handover.json", transition.get("backend"))]
        if pin is None:
            health = self._record("pitr-health.json") or {}
            if health.get("ok") is True and isinstance(health.get("backend"), dict):
                records.append(("pitr-health.json", health["backend"]))
        for name, rec in records:
            if rec is not None and (not isinstance(rec, dict) or any(not rec.get(k) for k in self.backend)):
                raise StorageBindingError("invalid_storage_binding", f"Incomplete binding in {name}")
        records.extend([("state.json", state), ("pitr-enabled.json", self._record("pitr-enabled.json"))])
        for source, rec in records:
            if not rec:
                continue
            for key, current in self.backend.items():
                if key not in rec:
                    continue
                saved = rec[key]
                if key == "s3_endpoint":
                    saved = str(saved).rstrip("/")
                elif key == "s3_prefix":
                    saved = str(saved).strip("/")
                if saved != current:
                    reason = "prefix_changed" if key == "s3_prefix" else "backend_changed"
                    raise StorageBindingError(reason, f"{source} disagrees on {key} for {self.workspace}")
        if state and state.get("s3_url") and state["s3_url"].rstrip("/") != self.url:
            raise StorageBindingError("backend_changed", "Recorded ZeroFS URL differs")
        return repair

    @classmethod
    def for_instance(cls, registry, workspace, state):
        # Watchdogs have no CLI configuration. Use the instance's own destination.
        if state.get("s3_bucket"):
            return cls({"registry_dir": registry, "bucket": state["s3_bucket"],
                        "prefix": state.get("s3_prefix", ""), "s3_endpoint": state.get("s3_endpoint")}, workspace)
        import tomllib
        with open(state["cfg_path"], "rb") as f:
            parsed = tomllib.load(f)
        url = parsed["storage"]["url"].rstrip("/")
        return cls({"registry_dir": registry, "s3_url": url.rsplit("/", 1)[0],
                    "s3_endpoint": parsed.get("aws", {}).get("endpoint")}, workspace)

    def check_write(self, endpoint, bucket, key, *, allow_ring_repair=False):
        prefix = self.backend["s3_prefix"]
        if (endpoint.rstrip("/") != self.backend["s3_endpoint"] or bucket != self.backend["s3_bucket"]
                or (prefix and not key.lstrip("/").startswith(prefix + "/"))):
            raise StorageBindingError("backend_changed", "S3 request outside configured storage")
        self.check(allow_ring_repair=allow_ring_repair)

    def check_runtime(self, path, *, branch=None, sock_9p=None, allow_ring_repair=False):
        self.check(allow_ring_repair=allow_ring_repair)
        expected = self.url
        if branch is not None:
            if not safe_dataset_id(branch):
                raise StorageBindingError("backend_changed", "Invalid branch")
            expected += "/branches/" + branch
        import tomllib
        with open(path, "rb") as f:
            parsed = tomllib.load(f)
        if (parsed["storage"]["url"].rstrip("/") != expected
                or parsed.get("aws", {}).get("endpoint", "").rstrip("/") != self.backend["s3_endpoint"]
                or (sock_9p and parsed["servers"]["ninep"]["unix_socket"] != sock_9p)):
            raise StorageBindingError("backend_changed", "ZeroFS runtime differs from binding")


class LockTimeout(RuntimeError):
    reason = "lock_timeout"
    exit_code = 6


@contextlib.contextmanager
def bounded_lock(path, *, timeout, permissions=0o600):
    """Try once at timeout zero. Never enter a blocking flock, even on retry.

    For an open fd, lock a duplicate. The caller retains the lock until
    the last descriptor for that open file description is closed.
    """
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("Expected a finite non-negative lock timeout")
    deadline = time.monotonic() + timeout
    fd = os.dup(path) if isinstance(path, int) else os.open(path, os.O_CREAT | os.O_RDWR, permissions)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise LockTimeout(f"Busy lock {path} after {timeout:g}s, retry") from exc
                time.sleep(min(remaining, 0.025))
        yield fd
    finally:
        # Close, don't LOCK_UN. A ZeroFS child can inherit the open file
        # description, keeping its instance lock until the last close.
        os.close(fd)


@contextlib.contextmanager
def bounded_mutex(lock, *, timeout):
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("Expected a finite non-negative lock timeout")
    if not lock.acquire(timeout=timeout):
        raise LockTimeout(f"Busy counter mutex after {timeout:g}s")
    try:
        yield
    finally:
        lock.release()


@contextlib.contextmanager
def workspace_lock(state_dir: str, workspace: str, *, mode: str = "lifecycle",
                   timeout: float = 60.0) -> Iterator[bool]:
    """Order history before lifecycle. Supervision can proceed without history."""
    if mode not in ("lifecycle", "history", "reconcile", "fence"):
        raise ValueError(f"Unknown workspace lock mode: {mode}")
    locks_dir = os.path.join(state_dir, "locks")
    if not os.path.lexists(state_dir):
        ensure_registry_dir(state_dir)
    os.makedirs(locks_dir, exist_ok=True)
    base = os.path.join(locks_dir, re.sub(r"[^A-Za-z0-9._\-]+", "_", workspace))
    if mode in ("reconcile", "fence"):
        timeout = min(timeout, 0.35)
    with contextlib.ExitStack() as stack:
        history_locked = False
        if mode != "fence":
            try:
                stack.enter_context(bounded_lock(base + ".history", timeout=0 if mode == "reconcile" else timeout))
                history_locked = True
            except LockTimeout:
                if mode != "reconcile":
                    raise
        if mode != "history":
            stack.enter_context(bounded_lock(base + ".lock", timeout=timeout))
        yield history_locked


@contextlib.contextmanager
def try_workspace_lock(state_dir, workspace, *, mode="lifecycle", timeout=0.35):
    """Let the watchdog defer a tick on contention. Never suppress a body error."""
    with contextlib.ExitStack() as stack:
        try:
            stack.enter_context(workspace_lock(state_dir, workspace, mode=mode, timeout=timeout))
        except LockTimeout:
            yield False
        else:
            yield True


def history_lock(state_dir: str, workspace: str, *, timeout: float = 60.0):
    return workspace_lock(state_dir, workspace, mode="history", timeout=timeout)


def _ensure_private_dir(path: str) -> None:
    os.makedirs(path, mode=0o700, exist_ok=True)
    # Check and chmod the same directory, even if the path is replaced.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid():
            raise PermissionError(f"Runtime directory owned by another user: {path}")
        if stat.S_IMODE(info.st_mode) != 0o700:
            os.fchmod(fd, 0o700)
    finally:
        os.close(fd)


def _secure_registry_level(path: str, allow_symlink: bool) -> None:
    info = os.lstat(path)
    target = path
    if stat.S_ISLNK(info.st_mode) and allow_symlink:
        if info.st_uid != os.getuid():
            raise PermissionError(f"Registry symlink owned by another user: {path}")
        target = os.path.realpath(path)
        info = os.lstat(target)
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"Registry path is not a directory: {path}")
    if info.st_uid != os.getuid():
        raise PermissionError(f"Registry directory owned by another user: {path}")
    if stat.S_IMODE(info.st_mode) == 0o700:
        return
    fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid():
            raise PermissionError(f"Registry directory owned by another user: {path}")
        if stat.S_IMODE(info.st_mode) != 0o700:
            os.fchmod(fd, 0o700)
    finally:
        os.close(fd)


def ensure_registry_dir(registry_dir: str, *, create: bool = True) -> str:
    """Make the registry private (0700), validating managed levels from the top down.

    Only the registry itself and the dedicated default /tmp/grail-state-<uid> levels are
    changed. Existing custom parent directories keep their permissions. A user-owned
    symlink is accepted for an explicitly configured custom registry.
    """
    leaf = os.path.abspath(os.fspath(registry_dir))
    tmp_root = os.path.abspath(tempfile.gettempdir())
    default_base = os.path.join(tmp_root, f"grail-state-{os.getuid()}")
    default = leaf == default_base or leaf.startswith(default_base + os.sep)
    if default:
        levels = [default_base]
        if leaf != default_base:
            cur = default_base
            for part in os.path.relpath(leaf, default_base).split(os.sep):
                cur = os.path.join(cur, part)
                levels.append(cur)
    else:
        levels = [leaf]
        if create and not os.path.lexists(leaf):
            missing = []
            parent = os.path.dirname(leaf)
            while not os.path.lexists(parent):
                missing.append(parent)
                parent = os.path.dirname(parent)
            for parent in reversed(missing):
                try:
                    os.mkdir(parent, 0o700)
                except FileExistsError:
                    pass
    for level in levels:
        if not os.path.lexists(level):
            if not create:
                break
            try:
                os.mkdir(level, 0o700)
            except FileExistsError:
                pass
        _secure_registry_level(level, allow_symlink=not default and level == leaf)
    return leaf


def ensure_runtime_dir(runtime_dir: str, dataset_id: Optional[str] = None) -> str:
    """Create each private level explicitly. makedirs only sets the leaf mode."""
    if dataset_id is not None and (dataset_id in ("", ".", "..") or "/" in dataset_id):
        raise ValueError("invalid runtime workspace")
    _ensure_private_dir(os.fspath(runtime_dir).rstrip(os.sep))
    workspaces = os.path.join(runtime_dir, "workspaces")
    _ensure_private_dir(workspaces)
    if dataset_id is None:
        return runtime_dir
    workspace = os.path.join(workspaces, dataset_id)
    _ensure_private_dir(workspace)
    return workspace


def write_zerofs_toml(
    cfg_path: str,
    cfg: Dict[str, Any],
    s3_url: str,
    cache_dir: str,
    sock_9p: str,
    sock_rpc: str,
    flush_secs: int = 10,
    mem_gb: float = 0.25,
    disk_gb: float = 1.0,
    reclaim_dead_pct: Optional[int] = None,
    max_concurrent_repacks: Optional[int] = None,
    max_concurrent_compactions: Optional[int] = None,
    password_override: Optional[str] = None,
    ignore_fsync: bool = False,
    warm_metadata: str = "filters_index",
) -> None:
    """Write ZeroFS TOML config with 0o600 permissions inside a 0o700 runtime dir."""
    parent = os.path.dirname(cfg_path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    try:
        os.chmod(parent, 0o700)
    except OSError:
        pass
    os.makedirs(cache_dir, exist_ok=True)

    pw = password_override or cfg["password"]
    if "$" in str(pw):
        raise ValueError("ZeroFS encryption_password must not contain '$' (ZeroFS expands $VAR in TOML)")
    def _tq(v: Any) -> str:
        return json.dumps(str(v))
    endpoint_line = f'endpoint = {_tq(cfg["s3_endpoint"])}\n' if cfg.get("s3_endpoint") else ""
    reclaim_lines = []
    if reclaim_dead_pct is not None:
        reclaim_lines.append(f"repack_min_dead_percent = {int(reclaim_dead_pct)}")
    if max_concurrent_repacks is not None:
        reclaim_lines.append(f"max_concurrent_repacks = {int(max_concurrent_repacks)}")
    elif reclaim_dead_pct is not None:
        reclaim_lines.append("max_concurrent_repacks = 4")
    reclaim_block = ("\n[reclaim]\n" + "\n".join(reclaim_lines) + "\n") if reclaim_lines else ""
    lsm_extra = f"\nmax_concurrent_compactions = {int(max_concurrent_compactions)}" if max_concurrent_compactions is not None else ""
    fs_block = """
[filesystem]
ignore_fsync = true
""" if ignore_fsync else ""
    wm = warm_metadata if warm_metadata in ("off", "filters_index", "full") else "off"

    content = f'''[cache]
dir = {_tq(cache_dir)}
disk_size_gb = {disk_gb}
memory_size_gb = {mem_gb}
warm_metadata = {_tq(wm)}

[storage]
url = {_tq(s3_url)}
encryption_password = {_tq(pw)}
{fs_block}

[servers.ninep]
unix_socket = {_tq(sock_9p)}

[servers.rpc]
unix_socket = {_tq(sock_rpc)}

[aws]
access_key_id = {_tq(cfg["access_key"])}
secret_access_key = {_tq(cfg["secret_key"])}
{endpoint_line}default_region = {_tq(cfg["region"])}
allow_http = {_tq(cfg["allow_http"])}

[lsm]
flush_interval_secs = {int(flush_secs)}{lsm_extra}
{reclaim_block}
[telemetry]
enabled = false
'''
    # Write to a fresh tmp file and atomically replace so every mount gets a unique inode (F-01).
    tmp_path = f"{cfg_path}.tmp.{os.getpid()}.{time.time_ns()}"
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, content.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(tmp_path, 0o600)
    os.replace(tmp_path, cfg_path)


def file_dev_ino(path: Optional[str]) -> Optional[List[int]]:
    """Return [st_dev, st_ino] for path (using lstat) or None if absent."""
    if not path:
        return None
    try:
        st = os.lstat(path)
        return [int(st.st_dev), int(st.st_ino)]
    except OSError:
        return None


def unlink_if_inode_matches(
    path: Optional[str],
    expected_dev_ino: Optional[List[int]],
    allow_if_unknown: bool = False,
) -> bool:
    """Unlink path ONLY if its (st_dev, st_ino) still matches expected_dev_ino.
    Prevents a fenced/old instance from deleting a same-host successor's shared socket or config (F-01).
    """
    if not path:
        return False
    if expected_dev_ino is None:
        if not allow_if_unknown:
            return False
        try:
            os.unlink(path)
            return True
        except OSError:
            return False
    try:
        st = os.lstat(path)
        if [int(st.st_dev), int(st.st_ino)] != [int(expected_dev_ino[0]), int(expected_dev_ino[1])]:
            return False
        os.unlink(path)
        return True
    except OSError:
        return False


# ---------------- Process, Memory & Mount Helpers ----------------

def read_mem_available_mib() -> float:
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return round(int(line.split()[1]) / 1024.0, 2)
    except OSError:
        pass
    return 0.0


def read_proc_starttime(pid: Optional[int]) -> Optional[int]:
    """Return process starttime (field 22 of /proc/<pid>/stat) to guard against PID reuse."""
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            st = f.read()
        rp = st.rfind(")")
        if rp == -1:
            return None
        rest = st[rp + 2:].split()
        # rest[0] is field 3 (state); field 22 is index 19
        if len(rest) > 19:
            if rest[0] == "Z":
                return None
            return int(rest[19])
    except (OSError, ValueError):
        return None
    return None


def pid_alive(pid: Optional[int]) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except PermissionError:
        # Root-owned process (e.g. sudo zerofs mount) exists!
        pass
    except OSError:
        return False
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            st = f.read()
        rp = st.rfind(")")
        if rp != -1:
            state = st[rp + 2:rp + 3]
            if state == "Z":
                return False
    except OSError:
        return False
    return True


def pid_matches(pid: Optional[int], expected_starttime: Optional[int] = None) -> bool:
    if not pid_alive(pid):
        return False
    if expected_starttime is None:
        return True
    actual = read_proc_starttime(pid)
    return actual is not None and actual == int(expected_starttime)


def read_proc_rss_mib(pid: Optional[int], expected_starttime: Optional[int] = None) -> float:
    if not pid_matches(pid, expected_starttime):
        return 0.0
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 2)
    except OSError:
        pass
    return 0.0


def get_mount_info(mnt: str, *, strict: bool = False) -> Optional[Dict[str, Any]]:
    """Parse /proc/self/mountinfo for exact mountpoint match. Returns {mount_id, fstype, source} or None."""
    target = os.path.abspath(mnt)
    # mountinfo escapes whitespace and literal backslashes as octal sequences.
    target = (target.replace("\\", "\\134").replace(" ", "\\040")
              .replace("\t", "\\011").replace("\n", "\\012"))
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as f:
            for line in f:
                if not strict and target not in line:
                    continue
                parts = line.strip().split(" - ", 1)
                if len(parts) != 2:
                    if strict:
                        raise ValueError("Malformed mountinfo record")
                    continue
                left = parts[0].split()
                right = parts[1].split()
                if len(left) < 5 or len(right) < 2:
                    if strict:
                        raise ValueError("Incomplete mountinfo record")
                    continue
                if left[4] == target:
                    return {
                        "mount_id": int(left[0]),
                        "fstype": right[0],
                        "source": right[1],
                    }
    except (OSError, ValueError):
        if strict:
            raise
    return None


def is_mounted(mnt: str) -> bool:
    return get_mount_info(mnt) is not None


def is_fuse_mounted(mnt: str, expected_mount_id: Optional[int] = None) -> bool:
    info = get_mount_info(mnt)
    if not info:
        return False
    ft = info.get("fstype", "").lower()
    if not (ft.startswith("fuse") or "zerofs" in ft):
        return False
    if expected_mount_id is not None and info.get("mount_id") != int(expected_mount_id):
        return False
    return True


def mount_disconnected(mnt: str, timeout: float = 2.0) -> bool:
    """Only ENOTCONN proves disconnection. Bound even the first path lookup."""
    # A fresh child lookup bypasses a cached root inode after a FUSE crash.
    probe = """
import errno, os, sys
try:
    os.stat(sys.argv[1])
except OSError as exc:
    sys.exit(0 if exc.errno == errno.ENOTCONN else 1)
sys.exit(1)
"""
    path = os.path.join(mnt, ".grail-probe-" + secrets.token_hex(16))
    try:
        proc = subprocess.Popen([sys.executable, "-I", "-S", "-c", probe, path],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=sanitized_child_env())
        try:
            return proc.wait(timeout=timeout) == 0
        except subprocess.TimeoutExpired:
            proc.kill()
            # A blocked kernel request can outlive SIGKILL. Never join it here.
            threading.Thread(target=proc.wait, daemon=True).start()
    except OSError:
        pass
    return False


def mount_responsive(mnt: str, timeout: float = 2.0) -> bool:
    """Check if mount responds to stat within timeout (detects stale FUSE mounts without hanging)."""
    try:
        r = subprocess.run(["stat", mnt], capture_output=True, timeout=timeout, env=sanitized_child_env())
        return r.returncode == 0
    except subprocess.TimeoutExpired:
        return False
    except Exception:
        return False


def _wait_until(ready: Callable[[], bool], timeout: float, proc: Optional[subprocess.Popen] = None) -> bool:
    """Probe immediately and at the deadline, backing off during slow starts."""
    start = time.monotonic()
    deadline = start + timeout
    delay = 0.002
    while True:
        if proc is not None and proc.poll() is not None:
            return False
        if ready():
            return True
        now = time.monotonic()
        if now >= deadline:
            return False
        time.sleep(min(0.001 if now - start < 0.20 else delay, deadline - now))
        if now - start >= 0.4:
            delay = min(delay * 2, 0.05)


def wait_for_file(path: str, timeout: float = 25.0, proc: Optional[subprocess.Popen] = None) -> bool:
    return _wait_until(lambda: os.path.exists(path), timeout, proc)


def wait_for_mount(mnt: str, timeout: float = 20.0, proc: Optional[subprocess.Popen] = None) -> bool:
    return _wait_until(lambda: is_fuse_mounted(mnt), timeout, proc)


def ensure_guarded_mountpoint_sudo(mnt: str) -> None:
    """Ensure mountpoint is an empty root:root 0755 dir so unprivileged writes fail with EACCES when unmounted."""
    mnt = os.path.abspath(mnt)
    if is_fuse_mounted(mnt):
        return
    if os.path.islink(mnt):
        subprocess.run(["sudo", "-n", "rm", "-f", mnt], check=True, capture_output=True, timeout=10, env=sanitized_child_env())
    subprocess.run(["sudo", "-n", "mkdir", "-p", mnt], check=True, capture_output=True, timeout=10, env=sanitized_child_env())
    subprocess.run(["sudo", "-n", "chown", "root:root", mnt], check=True, capture_output=True, timeout=10, env=sanitized_child_env())
    subprocess.run(["sudo", "-n", "chmod", "0755", mnt], check=True, capture_output=True, timeout=10, env=sanitized_child_env())


def ensure_guarded_mountpoint_rootless(public_path: str, private_mnt: str) -> None:
    """Rootless shadow guard: private_mnt is a 0700 empty dir; public_path is a symlink to <private_mnt>/data.
    When unmounted, <private_mnt>/data does not exist so public_path is a dangling symlink (ENOENT/FileExistsError)."""
    public_path = os.path.abspath(public_path)
    private_mnt = os.path.abspath(private_mnt)
    os.makedirs(os.path.dirname(public_path), exist_ok=True)
    os.makedirs(private_mnt, mode=0o700, exist_ok=True)
    try:
        os.chmod(private_mnt, 0o700)
    except OSError:
        pass
    target = os.path.join(private_mnt, "data")
    if os.path.islink(public_path):
        if os.readlink(public_path) != target:
            os.unlink(public_path)
            os.symlink(target, public_path)
    elif os.path.exists(public_path):
        if os.path.isdir(public_path) and not os.listdir(public_path):
            os.rmdir(public_path)
            os.symlink(target, public_path)
        else:
            raise RuntimeError(
                f"Refusing to replace non-empty path '{public_path}' with rootless symlink guard"
            )
    else:
        os.symlink(target, public_path)


def unmount_fuse(
    mnt: str,
    lazy_only: bool = False,
    use_sudo: bool = False,
    expected_mount_id: Optional[int] = None,
) -> bool:
    mnt = os.path.abspath(mnt)

    def detached() -> bool:
        if expected_mount_id is not None:
            return not is_fuse_mounted(mnt, expected_mount_id=expected_mount_id)
        return not is_mounted(mnt)

    prefix = ["sudo", "-n"] if use_sudo else []
    for flag in (("-uz",) if lazy_only else ("-u", "-uz")):
        if detached():
            return True
        subprocess.run(prefix + ["fusermount3", flag, mnt], capture_output=True, timeout=5, env=sanitized_child_env())
        if _wait_until(detached, 0.15):
            return True
    return False


def try_clean_unmount_fuse(
    mnt: str,
    use_sudo: bool = False,
    expected_mount_id: Optional[int] = None,
) -> bool:
    """Attempt a strictly non-lazy fusermount3 -u. Returns True if unmounted, False if busy."""
    mnt = os.path.abspath(mnt)
    if expected_mount_id is not None:
        if not is_fuse_mounted(mnt, expected_mount_id=expected_mount_id):
            return True
    elif not is_mounted(mnt):
        return True
    prefix = ["sudo", "-n"] if use_sudo else []
    r = subprocess.run(prefix + ["fusermount3", "-u", mnt], capture_output=True, timeout=5, env=sanitized_child_env())
    if r.returncode != 0:
        return False
    if expected_mount_id is not None:
        return _wait_until(lambda: not is_fuse_mounted(mnt, expected_mount_id=expected_mount_id), 0.15)
    return _wait_until(lambda: not is_mounted(mnt), 0.15)


def find_mount_users(mnt: str) -> List[int]:
    """Return PIDs (readable in /proc, excluding self) with open file descriptors or cwd inside mnt."""
    if not mnt:
        return []
    targets = {os.path.abspath(mnt)}
    try:
        targets.add(os.path.realpath(mnt))
    except OSError:
        pass
    my_pid = os.getpid()
    users: List[int] = []
    try:
        entries = os.listdir("/proc")
    except OSError:
        return []
    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        if pid == my_pid:
            continue
        hit = False
        try:
            cwd = os.readlink(f"/proc/{pid}/cwd")
            for t in targets:
                if cwd == t or cwd.startswith(t + "/"):
                    hit = True
                    break
        except OSError:
            pass
        if not hit:
            try:
                for fd_name in os.listdir(f"/proc/{pid}/fd"):
                    try:
                        link = os.readlink(f"/proc/{pid}/fd/{fd_name}")
                        for t in targets:
                            if link == t or link.startswith(t + "/"):
                                hit = True
                                break
                    except OSError:
                        continue
                    if hit:
                        break
            except OSError:
                pass
        if hit:
            users.append(pid)
    return sorted(users)


def unmount_overlay(mnt: str) -> bool:
    mnt = os.path.abspath(mnt)
    if not is_mounted(mnt):
        return True
    subprocess.run(["sudo", "-n", "umount", mnt], capture_output=True, timeout=5, env=sanitized_child_env())
    time.sleep(0.1)
    if is_mounted(mnt):
        subprocess.run(["sudo", "-n", "umount", "-l", mnt], capture_output=True, timeout=5, env=sanitized_child_env())
        time.sleep(0.1)
    return not is_mounted(mnt)


def terminate_pid(
    pid: Optional[int],
    timeout: float = 5.0,
    expected_starttime: Optional[int] = None,
    use_sudo: bool = False,
) -> None:
    if not pid_matches(pid, expected_starttime):
        return
    def _send(sig: int) -> None:
        if use_sudo:
            subprocess.run(["sudo", "-n", "kill", f"-{sig}", str(pid)], capture_output=True, timeout=5, env=sanitized_child_env())
        else:
            try:
                os.kill(pid, sig)
            except PermissionError:
                subprocess.run(["sudo", "-n", "kill", f"-{sig}", str(pid)], capture_output=True, timeout=5, env=sanitized_child_env())
            except OSError:
                pass
    _send(signal.SIGTERM)
    if not _wait_until(lambda: not pid_matches(pid, expected_starttime), timeout):
        if pid_matches(pid, expected_starttime):
            _send(signal.SIGKILL)


class RetirementUnconfirmed(RuntimeError):
    reason = "retirement_unconfirmed"
    exit_code = 6


def _instance_alive(state, role):
    """Unlike a liveness probe, uncertainty here must never be treated as death."""
    pid = state.get(role + "_pid")
    if pid is None:
        return False
    if type(pid) is not int or pid <= 0:
        raise RetirementUnconfirmed(f"Invalid {role} PID")
    try:
        from pathlib import Path
        stat = Path(f"/proc/{pid}/stat").read_bytes().rsplit(b") ", 1)[1].split()
        if stat[0] in (b"Z", b"X"):
            return False
        started = state.get(role + "_starttime")
        if not started:
            raise RetirementUnconfirmed(f"Missing start time for live {role} PID {pid}")
        return int(stat[19]) == int(started)
    except (FileNotFoundError, ProcessLookupError):
        return False
    except (OSError, ValueError, TypeError, IndexError) as exc:
        raise RetirementUnconfirmed(f"Cannot identify {role} PID {pid}") from exc


def require_retired(state, *, timeout=0.0, roles=("srv", "mnt", "watchdog")):
    """A signal or successful unmount call alone cannot authorize replacement."""
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("Expected a finite non-negative retirement timeout")
    deadline = time.monotonic() + timeout
    while True:
        pending = [role for role in roles if _instance_alive(state, role)]
        mnt = state.get("mnt")
        try:
            if mnt and get_mount_info(mnt, strict=True):
                pending.append("mount " + mnt)
        except (OSError, ValueError) as exc:
            raise RetirementUnconfirmed(f"Cannot verify detach of {mnt}") from exc
        if not pending:
            return
        if time.monotonic() >= deadline:
            raise RetirementUnconfirmed("Still active: " + ", ".join(pending))
        time.sleep(0.025)


def stop_local_instance(state, *, deposed, lazy):
    """Caller holds lifecycle. Keep the entire state intact until exit is proven."""
    try:
        _stop_local_instance(state, deposed=deposed, lazy=lazy)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RetirementUnconfirmed(f"Teardown failed: {exc}") from exc


def _stop_local_instance(state, *, deposed, lazy):
    sudo = bool(state.get("sudo_mount"))
    mnt = state.get("mnt")
    detached = True
    if deposed and _instance_alive(state, "srv"):
        try:
            os.kill(state["srv_pid"], signal.SIGKILL)
        except OSError:
            # ESRCH or concurrent exit is possible. Verify separately below.
            pass
    if _instance_alive(state, "watchdog"):
        terminate_pid(state["watchdog_pid"], timeout=2, expected_starttime=state["watchdog_starttime"])
    if mnt and is_fuse_mounted(mnt, state.get("mount_id")):
        detached = unmount_fuse(mnt, lazy_only=lazy, use_sudo=sudo, expected_mount_id=state.get("mount_id"))
    if _instance_alive(state, "mnt"):
        terminate_pid(state["mnt_pid"], timeout=2, expected_starttime=state["mnt_starttime"], use_sudo=sudo)
    if not deposed and _instance_alive(state, "srv"):
        terminate_pid(state["srv_pid"], timeout=3, expected_starttime=state["srv_starttime"])
    require_retired(state, timeout=0.75)
    if not detached:
        raise RetirementUnconfirmed(f"Detach failed for {mnt}, retry cleanup")


def _log_tail(log_path: str, chars: int) -> str:
    if not log_path:
        return ""
    try:
        with open(log_path, "rb") as f:
            size = f.seek(0, os.SEEK_END)
            f.seek(max(0, size - 65536))
            data = f.read(65536)
        return data.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")[-chars:]
    except OSError:
        return ""


def check_fenced_in_log(log_path: str) -> bool:
    tail = _log_tail(log_path, 16384)
    return "Fenced" in tail or "writer fenced" in tail.lower()


def check_invalid_password_in_log(log_path: str) -> bool:
    tail = _log_tail(log_path, 8192)
    return any(marker in tail for marker in (
        "Invalid password", "Failed to unwrap DEK", "decryption failed", "Password validation failed",
    ))


def is_tmpfs(path: str) -> bool:
    try:
        dev = os.stat(path).st_dev
        device = f"{os.major(dev)}:{os.minor(dev)}"
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as mounts:
            return any(" - tmpfs " in line and line.split()[2] == device for line in mounts)
    except (OSError, IndexError):
        return False


@contextlib.contextmanager
def state_write_lock(path: str, create: bool = True, *, timeout: float = 3.0):
    """Reentrant short lock shared by watchdog and reconcile; separate from workspace_lock."""
    lpath = os.path.abspath(os.path.join(os.path.dirname(path), ".state-write.lock"))
    if not create and not os.path.exists(lpath):
        yield
        return
    held = getattr(_state_lock_local, "held", None)
    if held is None:
        held = set()
        _state_lock_local.held = held
    identity = (os.getpid(), lpath)
    if identity in held:
        yield
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with bounded_lock(lpath, timeout=timeout):
        held.add(identity)
        try:
            yield
        finally:
            held.discard(identity)


_state_lock_local = threading.local()


def write_json_atomic(path: str, data: Dict[str, Any], *, fsync_file: bool = True, fsync_dir: bool = True) -> None:
    lock = state_write_lock(path) if os.path.basename(path) == "state.json" else contextlib.nullcontext()
    with lock:
        _write_json_atomic(path, data, fsync_file=fsync_file, fsync_dir=fsync_dir)


def _write_json_atomic(path: str, data: Dict[str, Any], *, fsync_file: bool = True, fsync_dir: bool = True) -> None:
    parent = os.path.dirname(path) or "."
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".state-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
            f.flush()
            if fsync_file:
                getattr(os, "fdatasync", os.fsync)(f.fileno())
        os.replace(tmp, path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
    if not fsync_dir:
        return
    fsync_directory(parent)


# Filesystems that cannot fsync a directory may report one of these.
_DIR_FSYNC_UNSUPPORTED = frozenset(
    getattr(errno, name) for name in ("EINVAL", "ENOTSUP", "EOPNOTSUPP") if hasattr(errno, name)
)


def fsync_directory(path: str) -> None:
    """Persist a rename in path. The state is already published, so report failures without aborting a lifecycle transition."""
    for attempt in range(2):
        try:
            dfd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(dfd)
            except OSError as exc:
                if exc.errno not in _DIR_FSYNC_UNSUPPORTED:
                    raise
            finally:
                os.close(dfd)
            return
        except OSError as exc:
            if attempt == 1:
                print(f"[bot-ws] WARN directory_fsync_failed path={path}: {exc}; "
                      "the state was replaced but may not survive a crash", file=sys.stderr)


class WatchdogState(dict):
    """State snapshot that remembers the values originally read by the watchdog."""


def read_watchdog_state(path: str, *, poll=False):
    import copy
    # Atomic rename gives the poll loop a complete snapshot even while a merger
    # is stopped. Mutations must still re-read under S and check the instance.
    with contextlib.nullcontext() if poll else state_write_lock(path):
        data = read_json_safe(path)
    if not isinstance(data, dict):
        return None
    snapshot = WatchdogState(data)
    snapshot.base = copy.deepcopy(data)
    return snapshot


def server_identity(state):
    return {key: state.get(key) for key in (
        "workspace", "host_id", "epoch", "srv_pid", "srv_starttime", "sock_9p",
        "s3_endpoint", "s3_bucket", "s3_prefix")}


def same_server_instance(original, current):
    """An epoch alone cannot distinguish two local starts of the same owner."""
    return bool(original and current and original.get("srv_pid") and original.get("srv_starttime")
                and server_identity(original) == server_identity(current))


def promotion_predecessor(spath, state, owner):
    """Only the recorded instance may survive its own interrupted same-host CAS."""
    if not owner or not owner.get("promote_id") or owner.get("owner") != state.get("host_id"):
        return False
    transition = read_json_safe(os.path.join(os.path.dirname(spath), "promote_handover.json"))
    if not isinstance(transition, dict) or not same_server_instance(transition.get("predecessor"), state):
        return False
    return (owner["promote_id"], owner["epoch"]) in (
        (transition.get("promote_id"), transition.get("target_epoch")),
        (transition.get("previous_id"), transition.get("previous_epoch")),
    )


def write_watchdog_state(path: str, data: Dict[str, Any], fallback=None) -> bool:
    """Re-read and merge watchdog changes under the same lock used by reconcile."""
    import copy
    with state_write_lock(path):
        if not os.path.exists(path):
            return False
        current = read_state_strict(path)
        base = getattr(data, "base", fallback)
        if not isinstance(base, dict):
            raise ValueError("Watchdog state write has no original snapshot")
        # Never apply an old watchdog's update to a different server instance.
        for key in ("epoch", "srv_pid", "srv_starttime"):
            if key in base and current.get(key) != base.get(key):
                return False
        for key in base:
            if key not in data:
                current.pop(key, None)
        for key, value in data.items():
            if key not in base or base[key] != value:
                current[key] = value
        _write_json_atomic(path, current)
        if isinstance(data, WatchdogState):
            data.base = {k: copy.deepcopy(v) for k, v in data.items()}
        return True


def read_state_strict(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid state file: {path}")
    return data


def merge_state_json(path: str, base: Dict[str, Any], updated: Dict[str, Any]) -> Dict[str, Any]:
    """Apply only fields changed since base was read, preserving concurrent watchdog updates."""
    with state_write_lock(path):
        current = read_state_strict(path)
        for key in base:
            if key not in updated:
                current.pop(key, None)
        for key, value in updated.items():
            if key not in base or base[key] != value:
                current[key] = value
        _write_json_atomic(path, current)
        return current


def read_json_safe(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


# ---------------- ZeroFS Process Lifecycle ----------------

def verify_zerofs_password_ro(
    zerofs_bin: str,
    cfg: Dict[str, Any],
    s3_url: str,
    runtime_dir: str,
    password: str,
    timeout: float = 12.0,
    *, binding: Optional[WorkspaceBinding] = None,
) -> None:
    """Validate the encryption password without opening a writer or fencing live writers.
    Stock ZeroFS can initialize .zerofs_bucket_id on an empty prefix even in --read-only mode.
    Raises InvalidPasswordError if password is wrong. No-op if volume is brand new/empty.
    """
    ensure_runtime_dir(runtime_dir)
    td = tempfile.mkdtemp(prefix="ro-pwchk-", dir=runtime_dir)
    os.chmod(td, 0o700)
    cfg_path = os.path.join(td, "ro.toml")
    sock_9p = os.path.join(td, "9p.sock")
    sock_rpc = os.path.join(td, "rpc.sock")
    cache_dir = os.path.join(td, "cache")
    log_path = os.path.join(td, "ro.log")
    proc = None
    try:
        write_zerofs_toml(
            cfg_path=cfg_path,
            cfg=cfg,
            s3_url=s3_url,
            cache_dir=cache_dir,
            sock_9p=sock_9p,
            sock_rpc=sock_rpc,
            flush_secs=30,
            mem_gb=0.125,
            disk_gb=0.25,
            password_override=password,
        )
        if binding is not None:
            binding.check_runtime(cfg_path, sock_9p=sock_9p, allow_ring_repair=True)
        with open(log_path, "w") as lf:
            proc = subprocess.Popen(
                [zerofs_bin, "run", "--read-only", "-c", cfg_path],
                env=sanitized_child_env(),
                stdout=lf,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                start_new_session=True,
            )
        ok = wait_for_file(sock_9p, timeout=timeout, proc=proc)
        if not ok:
            if check_invalid_password_in_log(log_path):
                raise InvalidPasswordError("ZeroFS rejected encryption password (pre-promote read-only check)")
            tail = ""
            try:
                if os.path.exists(log_path):
                    with open(log_path, "r", errors="replace") as f:
                        tail = f.read()[-4096:]
            except OSError:
                pass
            if proc.poll() is not None and "Cannot initialize encryption key in read-only mode" in tail:
                return "empty"
            if re.search(r"<Code>\s*NoSuchBucket\s*</Code>", tail):
                bucket = redact_secrets(str(cfg.get("bucket") or ""), cfg)
                raise ROBucketMissingError(
                    f"bucket_missing: S3 bucket {bucket!r} does not exist (NoSuchBucket). "
                    "Create the bucket or correct r2.bucket / GRAIL_R2_BUCKET and the S3 endpoint, then run preflight"
                )
            # Redact before truncating so a partial secret cannot remain at the cut.
            safe_tail = redact_secrets(tail, cfg).strip()
            if len(safe_tail) > 300:
                safe_tail = "..." + safe_tail[-297:]
            raise ROPasswordCheckError(
                f"ZeroFS read-only password check failed/timed out (rc={proc.poll()}): {safe_tail}"
            )
        return "ok"
    finally:
        if proc is not None and proc.poll() is None:
            terminate_pid(proc.pid, timeout=2.0)
            try:
                proc.wait(timeout=0.75)
            except subprocess.TimeoutExpired as exc:
                raise RetirementUnconfirmed("Read-only probe did not exit") from exc
        shutil.rmtree(td, ignore_errors=True)


@contextlib.contextmanager
def instance_lock(binding, role, *, branch=None, checkpoint=None):
    """A crash between Popen and state publication cannot authorize another start."""
    if binding is None:  # Legacy callers have no registry binding yet.
        yield None
        return
    key = json.dumps([binding.workspace, branch, checkpoint, role]).encode()
    name = hashlib.sha256(key).hexdigest() + ".instance"
    path = os.path.join(binding.registry, "locks", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with contextlib.ExitStack() as stack:
        try:
            # A dying process can disappear from /proc just before the
            # kernel drops its last file reference. Allow a short grace period.
            fd = stack.enter_context(bounded_lock(path, timeout=0.35))
        except LockTimeout as exc:
            raise RetirementUnconfirmed(f"Previous {role} still holds {name}") from exc
        yield fd


def start_zerofs_pair(
    zerofs_bin: str,
    cfg_path: str,
    sock_9p: str,
    sock_rpc: str,
    mnt: str,
    srv_log: str,
    mnt_log: str,
    read_only: bool = False,
    checkpoint: Optional[str] = None,
    access: str = "root",
    writeback: bool = True,
    sudo_mount: bool = False,
    on_srv_started: Any = None,
    extra_env: Optional[Dict[str, str]] = None,
    *, binding: Optional[WorkspaceBinding] = None, branch: Optional[str] = None,
) -> Tuple[int, int]:
    """Start detached unprivileged zerofs run + zerofs mount (optionally via sudo) and wait until mounted."""
    if binding is not None:
        binding.check_runtime(cfg_path, branch=branch, sock_9p=sock_9p)
        if branch is None and checkpoint is None:
            require_retired(binding._record("state.json") or {})
    require_retired({"mnt": mnt})
    with instance_lock(binding, "server", branch=branch, checkpoint=checkpoint) as server_fd, \
         instance_lock(binding, "mount", branch=branch, checkpoint=checkpoint) as mount_fd:
        if not sudo_mount:
            os.makedirs(mnt, exist_ok=True)
        for sp in (sock_9p, sock_rpc):
            if os.path.exists(sp):
                try:
                    os.unlink(sp)
                except OSError:
                    pass

        cmd = [zerofs_bin, "run", "-c", cfg_path]
        if checkpoint:
            cmd += ["--checkpoint", checkpoint]
        elif read_only:
            cmd += ["--read-only"]

        srv_p = mnt_p = None
        try:
            with open(srv_log, "a") as slog:
                srv_p = subprocess.Popen(
                    cmd,
                    stdout=slog,
                    stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL,
                    pass_fds=(server_fd,) if server_fd is not None else (),
                    env={**sanitized_child_env(), **{k: str(v) for k, v in (extra_env or {}).items()}},
                    start_new_session=True,
                )
            if on_srv_started is not None:
                on_srv_started(srv_p.pid, read_proc_starttime(srv_p.pid))

            if not wait_for_file(sock_9p, timeout=25.0, proc=srv_p):
                if check_invalid_password_in_log(srv_log):
                    raise InvalidPasswordError("ZeroFS rejected encryption password (invalid password or corrupted key)")
                tail = open(srv_log, errors="replace").read()[-2000:] if os.path.exists(srv_log) else ""
                raise RuntimeError(f"zerofs run failed to create 9p socket ({sock_9p}):\n{tail}")

            mcmd = (["sudo", "-n"] if sudo_mount else []) + [
                zerofs_bin, "mount", f"unix:{sock_9p}", mnt, "--access", ("all" if sudo_mount else access)
            ]
            if read_only or checkpoint:
                mcmd.append("--read-only")
            if not writeback:
                mcmd += ["--writeback", "false"]

            if binding is not None:
                binding.check_runtime(cfg_path, branch=branch, sock_9p=sock_9p)
            require_retired({"mnt": mnt})
            with open(mnt_log, "a") as mlog:
                mnt_p = subprocess.Popen(
                    mcmd,
                    env=sanitized_child_env(),
                    pass_fds=(mount_fd,) if mount_fd is not None else (),
                    stdout=mlog,
                    stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL,
                    start_new_session=True,
                )

            if not wait_for_mount(mnt, timeout=20.0, proc=mnt_p):
                tail = open(mnt_log, errors="replace").read()[-2000:] if os.path.exists(mnt_log) else ""
                raise RuntimeError(f"zerofs mount failed on {mnt}:\n{tail}")

            info = get_mount_info(mnt, strict=True)
            if not info or os.path.basename(sock_9p) not in info["source"]:
                raise RetirementUnconfirmed(f"Unexpected mount source at {mnt}")
        except BaseException:
            pending = []
            for proc, sudo in ((mnt_p, sudo_mount), (srv_p, False)):
                if proc is not None and proc.poll() is None:
                    try:
                        terminate_pid(proc.pid, timeout=2, use_sudo=sudo)
                        proc.wait(timeout=0.75)
                    except (OSError, subprocess.SubprocessError):
                        pending.append(proc.pid)
            if pending:
                raise RetirementUnconfirmed(f"Startup cleanup failed for {pending}")
            raise
    return srv_p.pid, mnt_p.pid


def remount_zerofs_fuse(
    zerofs_bin: str,
    sock_9p: str,
    mnt: str,
    mnt_log: str,
    sudo_mount: bool = False,
    access: str = "owner",
    writeback: bool = True,
    *, binding: Optional[WorkspaceBinding] = None,
) -> Tuple[int, Optional[int], Optional[int]]:
    """Re-attach FUSE mount to an already-running zerofs run server (used on lease recovery, F-02)."""
    if binding is not None:
        state = read_state_strict(binding.state_path)
        if (state.get("mnt") != mnt or state.get("sock_9p") != sock_9p
                or not _instance_alive(state, "srv")):
            raise RetirementUnconfirmed("Server changed before remount")
        require_retired(state, roles=("mnt",))
        binding.check_runtime(state["cfg_path"], sock_9p=sock_9p)
    os.makedirs(mnt, exist_ok=True)
    mcmd = (["sudo", "-n"] if sudo_mount else []) + [
        zerofs_bin, "mount", f"unix:{sock_9p}", mnt, "--access", ("all" if sudo_mount else access)
    ]
    if not writeback:
        mcmd += ["--writeback", "false"]
    with instance_lock(binding, "mount") as mount_fd, open(mnt_log, "a") as mlog:
        mnt_p = subprocess.Popen(
            mcmd,
            env=sanitized_child_env(),
            pass_fds=(mount_fd,) if mount_fd is not None else (),
            stdout=mlog,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    if not wait_for_mount(mnt, timeout=15.0, proc=mnt_p):
        terminate_pid(mnt_p.pid, timeout=2.0, use_sudo=sudo_mount)
        raise RuntimeError(f"remount_zerofs_fuse failed on {mnt}")
    mi = get_mount_info(mnt) or {}
    if mi and sock_9p and os.path.basename(sock_9p) not in str(mi.get("source", "")):
        # Mountpoint is served by another instance. Do not adopt it and do not unmount it.
        terminate_pid(mnt_p.pid, timeout=2.0, use_sudo=sudo_mount)
        raise RuntimeError(
            f"remount_zerofs_fuse: {mnt} is served by another instance ({mi.get('source')}), not {os.path.basename(sock_9p)}"
        )
    return mnt_p.pid, read_proc_starttime(mnt_p.pid), mi.get("mount_id")


def zerofs_flush(zerofs_bin: str, cfg_path: str, timeout: float = 30.0, *,
                 binding: Optional[WorkspaceBinding] = None, branch=None) -> None:
    if binding is not None:
        binding.check_runtime(cfg_path, branch=branch)
    r = subprocess.run([zerofs_bin, "flush", "-c", cfg_path], capture_output=True, text=True, timeout=timeout,
                           env=sanitized_child_env())
    if r.returncode != 0:
        raise RuntimeError(f"zerofs flush failed (rc={r.returncode}): {r.stdout.strip()} {r.stderr.strip()}")


# ---------------- OverlayFS Delta Serialization ----------------

def fsync_tree(root: str) -> None:
    for dirpath, _, filenames in os.walk(root):
        for fn in filenames:
            p = os.path.join(dirpath, fn)
            if not os.path.islink(p):
                try:
                    fd = os.open(p, os.O_RDONLY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                except OSError:
                    pass
        try:
            dfd = os.open(dirpath, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass


def _walk_overlay(root: str) -> Iterator[Tuple[str, List[str]]]:
    """Visit directory links as leaf entries even when their targets exist."""
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        directories = []
        for name in dirnames:
            if os.path.islink(os.path.join(dirpath, name)):
                filenames.append(name)
            else:
                directories.append(name)
        dirnames[:] = directories
        yield dirpath, filenames


def export_overlay_upper(upper_dir: str, dest_delta_dir: str) -> Dict[str, Any]:
    """Serialize OverlayFS upperdir (files, symlinks, 0:0 whiteouts, opaque dirs) into a portable ZeroFS dir."""
    files_dir = os.path.join(dest_delta_dir, "files")
    if os.path.exists(files_dir):
        shutil.rmtree(files_dir)
    os.makedirs(files_dir, exist_ok=True)

    whiteouts: List[str] = []
    opaque_dirs: List[str] = []
    exported_files: List[str] = []
    file_modes: Dict[str, int] = {}

    for dirpath, filenames in _walk_overlay(upper_dir):
        rel_dir = os.path.relpath(dirpath, upper_dir)
        try:
            val = os.getxattr(dirpath, b"trusted.overlay.opaque")
            if val == b"y" and rel_dir != ".":
                opaque_dirs.append(rel_dir)
        except OSError:
            pass
        if rel_dir != ".":
            os.makedirs(os.path.join(files_dir, rel_dir), exist_ok=True)

        for fn in filenames:
            src = os.path.join(dirpath, fn)
            rel = os.path.relpath(src, upper_dir)
            st = os.lstat(src)
            if stat.S_ISCHR(st.st_mode) and os.major(st.st_rdev) == 0 and os.minor(st.st_rdev) == 0:
                whiteouts.append(rel)
            elif stat.S_ISLNK(st.st_mode):
                dst = os.path.join(files_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                if os.path.lexists(dst):
                    os.unlink(dst)
                os.symlink(os.readlink(src), dst)
                exported_files.append(rel)
            elif stat.S_ISREG(st.st_mode):
                dst = os.path.join(files_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(src, dst)
                exported_files.append(rel)
                file_modes[rel] = stat.S_IMODE(st.st_mode)

    manifest = {
        "whiteouts": sorted(whiteouts),
        "opaque_dirs": sorted(opaque_dirs),
        "files": sorted(exported_files),
        "file_modes": file_modes,
        "exported_at": now_iso(),
    }
    write_json_atomic(os.path.join(dest_delta_dir, "delta_manifest.json"), manifest)
    fsync_tree(dest_delta_dir)
    return manifest


def restore_overlay_upper(src_delta_dir: str, upper_dir: str, use_sudo: bool = True) -> Dict[str, Any]:
    """Reconstruct OverlayFS upperdir (including 0:0 whiteout char devices & opaque xattrs) from ZeroFS delta."""
    os.makedirs(upper_dir, exist_ok=True)
    mpath = os.path.join(src_delta_dir, "delta_manifest.json")
    if not os.path.exists(mpath):
        raise FileNotFoundError(f"Branch delta manifest not found at {mpath}")
    with open(mpath) as f:
        manifest = json.load(f)

    # Validate the stored manifest before copying anything. Whiteouts and opaque
    # directories are created by privileged commands during branch restore.
    upper_abs = os.path.abspath(upper_dir)
    checked = {}
    for field in ("whiteouts", "opaque_dirs"):
        entries = manifest.get(field, [])
        if not isinstance(entries, list):
            raise ValueError(f"Branch delta manifest {field} must be a list")
        checked[field] = []
        for rel in entries:
            if not isinstance(rel, str) or not rel or chr(0) in rel or os.path.isabs(rel):
                raise ValueError(f"Unsafe {field} path in branch delta manifest: {rel!r}")
            norm = os.path.normpath(rel)
            parts = norm.split(os.sep)
            if norm == "." or ".." in rel.split("/") or ".." in parts or os.path.isabs(norm):
                raise ValueError(f"Unsafe {field} path in branch delta manifest: {rel!r}")
            checked[field].append((os.path.join(upper_dir, norm), parts))

    files_dir = os.path.join(src_delta_dir, "files")
    if os.path.exists(files_dir):
        for dirpath, filenames in _walk_overlay(files_dir):
            rel_dir = os.path.relpath(dirpath, files_dir)
            if rel_dir != ".":
                os.makedirs(os.path.join(upper_dir, rel_dir), exist_ok=True)
            for fn in filenames:
                src = os.path.join(dirpath, fn)
                rel = os.path.relpath(src, files_dir)
                dst = os.path.join(upper_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                if os.path.lexists(dst):
                    os.unlink(dst)
                if os.path.islink(src):
                    os.symlink(os.readlink(src), dst)
                else:
                    shutil.copy2(src, dst)
                    mode = manifest.get("file_modes", {}).get(rel)
                    if mode is not None:
                        try:
                            os.chmod(dst, mode)
                        except OSError:
                            pass

    # Preserved symlinks are leaf entries. Never use one as a parent directory
    # or as an opaque directory, because that would redirect privileged writes.
    for field in ("whiteouts", "opaque_dirs"):
        for target, parts in checked[field]:
            check = parts if field == "opaque_dirs" else parts[:-1]
            current = upper_abs
            for part in check:
                current = os.path.join(current, part)
                if os.path.islink(current):
                    raise ValueError(f"Unsafe {field} path through symlink in branch delta manifest: {target!r}")

    for wpath, _ in checked["whiteouts"]:
        os.makedirs(os.path.dirname(wpath), exist_ok=True)
        if os.path.lexists(wpath):
            os.unlink(wpath)
        if use_sudo:
            subprocess.run(["sudo", "-n", "mknod", wpath, "c", "0", "0"], check=True, env=sanitized_child_env())
        else:
            os.mknod(wpath, stat.S_IFCHR | 0o600, os.makedev(0, 0))

    for opath, _ in checked["opaque_dirs"]:
        os.makedirs(opath, exist_ok=True)
        if use_sudo:
            subprocess.run(["sudo", "-n", "setfattr", "-n", "trusted.overlay.opaque", "-v", "y", opath], check=False, env=sanitized_child_env())

    return manifest


# ---------------- Deterministic 3-Way Merge + Agentic Resolutions ----------------

def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def is_text_file(path: str) -> bool:
    try:
        with open(path, "rb") as f:
            data = f.read(65536)
        if b"\x00" in data:
            return False
        data.decode("utf-8")
        return True
    except Exception:
        return False


def entry_state(root: str, rel: str) -> Tuple[str, Any]:
    p = os.path.join(root, rel)
    if not os.path.lexists(p):
        return ("missing", None)
    st = os.lstat(p)
    if stat.S_ISLNK(st.st_mode):
        return ("symlink", os.readlink(p))
    if stat.S_ISDIR(st.st_mode):
        return ("dir", None)
    if stat.S_ISREG(st.st_mode):
        return ("file", sha256_file(p))
    return ("other", oct(st.st_mode))


def collect_paths(root: str, ignore_prefix: str = ".bot-ws-") -> set:
    paths = set()
    if not os.path.exists(root):
        return paths
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        rel_dir = os.path.relpath(dirpath, root)
        if rel_dir != ".":
            if os.path.basename(rel_dir).startswith(ignore_prefix):
                dirnames[:] = []
                continue
            paths.add(rel_dir)
        for d in list(dirnames):
            if d.startswith(ignore_prefix):
                dirnames.remove(d)
                continue
            full = os.path.join(dirpath, d)
            if os.path.islink(full):
                paths.add(os.path.relpath(full, root))
        for fn in filenames:
            if fn.startswith(ignore_prefix):
                continue
            full = os.path.join(dirpath, fn)
            paths.add(os.path.relpath(full, root))
    return paths


def detect_renames(base_states: dict, branch_states: dict) -> dict:
    deleted_by_hash = {}
    added_by_hash = {}
    for p, st in base_states.items():
        if st[0] == "file" and branch_states.get(p, ("missing", None))[0] == "missing":
            deleted_by_hash.setdefault(st[1], []).append(p)
    for p, st in branch_states.items():
        if st[0] == "file" and base_states.get(p, ("missing", None))[0] == "missing":
            added_by_hash.setdefault(st[1], []).append(p)
    renames = {}
    for h, old_paths in deleted_by_hash.items():
        new_paths = added_by_hash.get(h, [])
        if len(old_paths) == 1 and len(new_paths) == 1:
            renames[old_paths[0]] = new_paths[0]
    return renames


def remove_entry(root: str, rel: str) -> None:
    dst = os.path.join(root, rel)
    if os.path.lexists(dst):
        if os.path.isdir(dst) and not os.path.islink(dst):
            shutil.rmtree(dst)
        else:
            os.unlink(dst)


def copy_entry(src_root: str, dst_root: str, rel: str) -> None:
    src = os.path.join(src_root, rel)
    dst = os.path.join(dst_root, rel)
    if not os.path.lexists(src):
        remove_entry(dst_root, rel)
        return
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    if os.path.lexists(dst):
        if os.path.isdir(dst) and not os.path.islink(dst):
            if os.path.isdir(src) and not os.path.islink(src):
                return
            shutil.rmtree(dst)
        else:
            os.unlink(dst)
    st = os.lstat(src)
    if stat.S_ISLNK(st.st_mode):
        os.symlink(os.readlink(src), dst)
    elif stat.S_ISDIR(st.st_mode):
        os.makedirs(dst, exist_ok=True)
    elif stat.S_ISREG(st.st_mode):
        shutil.copy2(src, dst)


def merge_three_way(base_dir: str, branch_a_dir: str, branch_b_dir: str, out_dir: str) -> Dict[str, Any]:
    os.makedirs(out_dir, exist_ok=True)
    all_paths = sorted(collect_paths(base_dir) | collect_paths(branch_a_dir) | collect_paths(branch_b_dir))

    base_st = {p: entry_state(base_dir, p) for p in all_paths}
    a_st = {p: entry_state(branch_a_dir, p) for p in all_paths}
    b_st = {p: entry_state(branch_b_dir, p) for p in all_paths}

    renames_a = detect_renames(base_st, a_st)
    renames_b = detect_renames(base_st, b_st)

    conflicts = []
    auto_merged_text = []
    applied_from_a = []
    applied_from_b = []
    unchanged = []
    rename_handled = set()

    for old_p, new_a in renames_a.items():
        if old_p in renames_b and renames_b[old_p] != new_a:
            conflicts.append({
                "type": "rename_conflict",
                "path": old_p,
                "branch_a_new_path": new_a,
                "branch_b_new_path": renames_b[old_p],
            })
            rename_handled.update([old_p, new_a, renames_b[old_p]])
        elif b_st[old_p] != base_st[old_p] and old_p not in renames_b:
            conflicts.append({
                "type": "rename_modify_conflict",
                "path": old_p,
                "branch_a_new_path": new_a,
                "branch_b_state": b_st[old_p][0],
            })
            rename_handled.update([old_p, new_a])

    for old_p, new_b in renames_b.items():
        if old_p in rename_handled:
            continue
        if a_st[old_p] != base_st[old_p] and old_p not in renames_a:
            conflicts.append({
                "type": "rename_modify_conflict",
                "path": old_p,
                "branch_b_new_path": new_b,
                "branch_a_state": a_st[old_p][0],
            })
            rename_handled.update([old_p, new_b])

    for p in all_paths:
        if p in rename_handled:
            if a_st[p][0] == "file":
                copy_entry(branch_a_dir, out_dir, p)
            elif b_st[p][0] == "file":
                copy_entry(branch_b_dir, out_dir, p)
            continue

        sb, sa, sc = base_st[p], a_st[p], b_st[p]
        if sa == sc:
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            unchanged.append(p)
            continue
        if sa == sb:
            if sc[0] != "missing":
                copy_entry(branch_b_dir, out_dir, p)
            applied_from_b.append(p)
            continue
        if sc == sb:
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            applied_from_a.append(p)
            continue

        if sa[0] == "missing" or sc[0] == "missing":
            conflicts.append({
                "type": "modify_delete",
                "path": p,
                "base_state": sb[0],
                "branch_a_state": sa[0],
                "branch_b_state": sc[0],
            })
            if sa[0] != "missing":
                copy_entry(branch_a_dir, out_dir, p)
            elif sc[0] != "missing":
                copy_entry(branch_b_dir, out_dir, p)
            continue

        if sa[0] != sc[0]:
            conflicts.append({
                "type": "type_conflict",
                "path": p,
                "branch_a_state": sa[0],
                "branch_b_state": sc[0],
            })
            continue

        if sa[0] == "file" and sc[0] == "file":
            pa = os.path.join(branch_a_dir, p)
            pb = os.path.join(branch_b_dir, p)
            pbase = os.path.join(base_dir, p)
            if is_text_file(pa) and is_text_file(pb) and (sb[0] != "file" or is_text_file(pbase)):
                with tempfile.NamedTemporaryFile(delete=False) as tf:
                    empty_base = tf.name
                try:
                    base_arg = pbase if sb[0] == "file" else empty_base
                    res = subprocess.run(
                        ["git", "merge-file", "-p", "-L", "branch-A", "-L", "base", "-L", "branch-B", pa, base_arg, pb],
                        capture_output=True, env=sanitized_child_env(),
                    )
                    dst = os.path.join(out_dir, p)
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    with open(dst, "wb") as f:
                        f.write(res.stdout)
                    if res.returncode == 0:
                        auto_merged_text.append(p)
                    else:
                        conflicts.append({
                            "type": "content_conflict",
                            "path": p,
                            "conflict_hunks": res.returncode,
                            "branch_a_sha256": sa[1],
                            "branch_b_sha256": sc[1],
                        })
                finally:
                    if os.path.exists(empty_base):
                        os.unlink(empty_base)
            else:
                conflicts.append({
                    "type": "binary_conflict",
                    "path": p,
                    "branch_a_sha256": sa[1],
                    "branch_b_sha256": sc[1],
                })
                dst_base = os.path.join(out_dir, p)
                os.makedirs(os.path.dirname(dst_base), exist_ok=True)
                shutil.copy2(pa, dst_base + ".branch-a")
                shutil.copy2(pb, dst_base + ".branch-b")
        else:
            conflicts.append({
                "type": "other_conflict",
                "path": p,
                "branch_a_state": sa,
                "branch_b_state": sc,
            })

    return {
        "applied_from_a": applied_from_a,
        "applied_from_b": applied_from_b,
        "auto_merged_text": auto_merged_text,
        "unchanged_count": len(unchanged),
        "conflicts": conflicts,
        "clean": len(conflicts) == 0,
    }


def apply_resolutions(
    merge_result: Dict[str, Any],
    resolutions_raw: Any,
    base_dir: str,
    branch_a_dir: str,
    branch_b_dir: str,
    out_dir: str,
) -> Dict[str, Any]:
    """
    Apply agentic conflict resolutions to out_dir.
    Supported actions: keep_a, keep_b, keep_base, custom_file, delete.
    resolutions_raw can be a dict {path: {action, ...}} or a list [{path, action, ...}].
    """
    res_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(resolutions_raw, list):
        for item in resolutions_raw:
            res_map[item["path"]] = item
    elif isinstance(resolutions_raw, dict):
        for k, v in resolutions_raw.items():
            if isinstance(v, str):
                res_map[k] = {"action": v}
            else:
                res_map[k] = v
    else:
        raise ValueError("resolutions must be a JSON object or list")

    remaining = []
    resolved = []

    for c in merge_result.get("conflicts", []):
        p = c["path"]
        spec = res_map.get(p)
        if not spec:
            remaining.append(c)
            continue

        action = spec.get("action")
        ctype = c.get("type")

        # Clean up binary sidecars if present
        for suffix in (".branch-a", ".branch-b"):
            sc = os.path.join(out_dir, p + suffix)
            if os.path.lexists(sc):
                os.unlink(sc)

        if ctype in ("rename_conflict", "rename_modify_conflict"):
            new_a = c.get("branch_a_new_path")
            new_b = c.get("branch_b_new_path")
            if action == "keep_a":
                remove_entry(out_dir, p)
                if new_b:
                    remove_entry(out_dir, new_b)
                if new_a:
                    copy_entry(branch_a_dir, out_dir, new_a)
                else:
                    copy_entry(branch_a_dir, out_dir, p)
            elif action == "keep_b":
                remove_entry(out_dir, p)
                if new_a:
                    remove_entry(out_dir, new_a)
                if new_b:
                    copy_entry(branch_b_dir, out_dir, new_b)
                else:
                    copy_entry(branch_b_dir, out_dir, p)
            elif action == "keep_base":
                if new_a:
                    remove_entry(out_dir, new_a)
                if new_b:
                    remove_entry(out_dir, new_b)
                copy_entry(base_dir, out_dir, p)
            elif action == "delete":
                remove_entry(out_dir, p)
                if new_a:
                    remove_entry(out_dir, new_a)
                if new_b:
                    remove_entry(out_dir, new_b)
            elif action == "custom_file":
                target_rel = spec.get("target_path", p)
                if new_a and new_a != target_rel:
                    remove_entry(out_dir, new_a)
                if new_b and new_b != target_rel:
                    remove_entry(out_dir, new_b)
                _write_custom_file(out_dir, target_rel, spec)
            else:
                raise ValueError(f"Unknown resolution action {action!r} for {p}")
        else:
            if action == "keep_a":
                copy_entry(branch_a_dir, out_dir, p)
            elif action == "keep_b":
                copy_entry(branch_b_dir, out_dir, p)
            elif action == "keep_base":
                copy_entry(base_dir, out_dir, p)
            elif action == "delete":
                remove_entry(out_dir, p)
            elif action == "custom_file":
                _write_custom_file(out_dir, p, spec)
            else:
                raise ValueError(f"Unknown resolution action {action!r} for {p}")

        resolved.append({"path": p, "type": ctype, "action": action})

    updated = dict(merge_result)
    updated["resolved_conflicts"] = resolved
    updated["conflicts"] = remaining
    updated["clean"] = len(remaining) == 0
    return updated


def _write_custom_file(out_dir: str, rel: str, spec: Dict[str, Any]) -> None:
    dst = os.path.join(out_dir, rel)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    if "path" in spec and spec["path"]:
        shutil.copy2(spec["path"], dst)
    elif "content" in spec:
        data = spec["content"].encode("utf-8") if isinstance(spec["content"], str) else spec["content"]
        with open(dst, "wb") as f:
            f.write(data)
    else:
        raise ValueError(f"custom_file resolution for {rel} requires 'path' or 'content'")


def sync_tree_atomic(src_dir: str, dst_dir: str, ignore_prefix: str = ".bot-ws-") -> Dict[str, int]:
    """Publish staged merged tree into mounted main workspace atomically (per-file temp + fsync + os.replace)."""
    src_paths = collect_paths(src_dir, ignore_prefix=ignore_prefix)
    dst_paths = collect_paths(dst_dir, ignore_prefix=ignore_prefix)

    # 1. Create directories first
    dirs_created = 0
    for rel in sorted(src_paths):
        sp = os.path.join(src_dir, rel)
        dp = os.path.join(dst_dir, rel)
        if os.path.isdir(sp) and not os.path.islink(sp):
            if os.path.lexists(dp) and (not os.path.isdir(dp) or os.path.islink(dp)):
                os.unlink(dp)
            os.makedirs(dp, exist_ok=True)
            dirs_created += 1

    # 2. Copy/replace regular files and symlinks atomically
    files_written = 0
    for rel in sorted(src_paths):
        sp = os.path.join(src_dir, rel)
        dp = os.path.join(dst_dir, rel)
        if os.path.isdir(sp) and not os.path.islink(sp):
            continue
        os.makedirs(os.path.dirname(dp), exist_ok=True)
        if os.path.isdir(dp) and not os.path.islink(dp):
            shutil.rmtree(dp)
        tmp = os.path.join(os.path.dirname(dp), f".bot-ws-tmp-{os.getpid()}-{os.path.basename(dp)}")
        if os.path.lexists(tmp):
            os.unlink(tmp)
        if os.path.islink(sp):
            os.symlink(os.readlink(sp), tmp)
            os.replace(tmp, dp)
        else:
            shutil.copy2(sp, tmp)
            fd = os.open(tmp, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, dp)
        files_written += 1

    # 3. Remove entries no longer present in src_dir (deepest first)
    removed = 0
    for rel in sorted(dst_paths - src_paths, key=lambda x: x.count(os.sep), reverse=True):
        dp = os.path.join(dst_dir, rel)
        if os.path.lexists(dp):
            if os.path.isdir(dp) and not os.path.islink(dp):
                try:
                    os.rmdir(dp)
                except OSError:
                    shutil.rmtree(dp)
            else:
                os.unlink(dp)
            removed += 1

    fsync_tree(dst_dir)
    return {"files_written": files_written, "dirs_ensured": dirs_created, "removed": removed}

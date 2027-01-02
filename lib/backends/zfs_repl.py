#!/usr/bin/env python3
"""
Phase 2 Native OpenZFS 2.4.5 Replication & Durable Planned Handover Engine.

Implements:
  - ZfsReplicator: incremental raw encrypted send (zfs send -w | zfs recv -u -s),
    resumable receive recovery (receive_resume_token -> zfs send -t <token>),
    temporary zfs hold (ks:repl:<peer>) during transfer, and crash-safe generation
    bookmark rotation (create new #ks-repl-<peer>-g<G> -> verify GUID -> release hold -> destroy old).
  - DurablePlannedHandover: atomic flock+fsync+rename state machine persisting
    transfer_id, expected_epoch, final snapshot GUID, and irreversible demotion state.
    Write barrier (unmount + readonly=on) ALWAYS precedes the final snapshot.
    Idempotently resumes from any crash point (demoted / snapshotted / replicated / promoted).
"""
from __future__ import annotations

import datetime
import fcntl
import json
import math
import contextlib
import os
import shlex
import sys
import shutil
import re
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from backends.base import (
    BackendConfigError,
    BackendEpochConflictError,
    BackendIOError,
    BackendOpError,
    make_bookmark_name,
    make_snapshot_name,
    validate_zfs_component,
    validate_zfs_dataset_path,
)
from backends.zfs import sanitized_zfs_env, LocalZfsEpochAuthority, SubprocessZfsRunner, ZfsRunner, ZfsStorageBackend


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")



class SshZfsRunner:
    """Strict shell=False SSH runner for remote zfs/zpool commands (Phase 2/3 SSH transport)."""

    def __init__(
        self,
        ssh_target: str,
        *,
        use_sudo: bool = False,
        ssh_bin: str = "ssh",
        ssh_opts: Optional[Sequence[str]] = None,
        control_master: bool = True,
        control_persist: str = "60s",
        control_path: Optional[str] = None,
        zfs_bin: str = "zfs",
        zpool_bin: str = "zpool",
    ) -> None:
        if not ssh_target or ssh_target.startswith("-") or any(c.isspace() for c in ssh_target):
            raise BackendConfigError(f"Invalid ssh_target: {ssh_target!r}")
        self.ssh_target = ssh_target
        self.use_sudo = use_sudo
        self.ssh_bin = ssh_bin
        self.control_master = control_master
        self._own_ctrl_dir: Optional[str] = None
        if control_master and control_path is None:
            self._own_ctrl_dir = tempfile.mkdtemp(prefix="ks-ssh-")
            os.chmod(self._own_ctrl_dir, 0o700)
            self.control_path = os.path.join(self._own_ctrl_dir, "ctrl-%C")
        else:
            self.control_path = control_path or ""
        base_opts = list(ssh_opts) if ssh_opts is not None else [
            "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "ConnectTimeout=10",
        ]
        if control_master:
            base_opts.extend([
                "-o", "ControlMaster=auto",
                "-o", f"ControlPersist={control_persist}",
                "-o", f"ControlPath={self.control_path}",
            ])
        self.ssh_opts = base_opts
        self.zfs_bin = zfs_bin
        self.zpool_bin = zpool_bin

    def close(self) -> None:
        if self.control_master and self._own_ctrl_dir:
            try:
                subprocess.run(
                    [self.ssh_bin, "-o", f"ControlPath={self.control_path}", "-O", "exit", "--", self.ssh_target],
                    capture_output=True, check=False, timeout=5.0,
                )
            finally:
                shutil.rmtree(self._own_ctrl_dir, ignore_errors=True)
                self._own_ctrl_dir = None

    def _resolve_argv(self, cmd: Sequence[str]) -> List[str]:
        if not cmd:
            raise BackendConfigError("Empty ZFS command")
        head = cmd[0]
        if head == "zfs":
            remote = [self.zfs_bin, *cmd[1:]]
        elif head == "zpool":
            remote = [self.zpool_bin, *cmd[1:]]
        else:
            raise BackendConfigError(f"Unsupported runner binary: {head!r}")
        if self.use_sudo:
            remote = ["sudo", "-n", *remote]
        return [self.ssh_bin, *self.ssh_opts, "--", self.ssh_target, shlex.join(remote)]

    def run(
        self,
        cmd: Sequence[str],
        *,
        input_bytes: Optional[bytes] = None,
        check: bool = True,
        timeout: float = 60.0,
    ):
        from backends.zfs import ZfsCmdResult
        argv = self._resolve_argv(cmd)
        try:
            p = subprocess.run(argv, input=input_bytes, capture_output=True, check=False, timeout=timeout, env=sanitized_zfs_env())
        except subprocess.TimeoutExpired as e:
            raise BackendIOError(f"SSH ZFS command timed out after {timeout}s: {' '.join(cmd)}") from e
        res = ZfsCmdResult(
            returncode=p.returncode,
            stdout=p.stdout.decode("utf-8", errors="replace"),
            stderr=p.stderr.decode("utf-8", errors="replace"),
        )
        if check and res.returncode != 0:
            raise BackendOpError(f"SSH ZFS command failed (rc={res.returncode}): {' '.join(cmd)}: {res.stderr.strip()}")
        return res


def _stop_pipeline_process(proc):
    if proc.poll() is None:
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
    proc.wait()


def _close_pipeline_stream(stream):
    if stream is not None and not stream.closed:
        try:
            stream.close()
        except OSError:
            pass


def _default_pipe_send_recv(
    send_argv: Sequence[str],
    recv_argv: Sequence[str],
    *,
    max_bytes: Optional[int] = None,
    latency_ms: float = 0.0,
    bandwidth_mbps: Optional[float] = None,
) -> Tuple[int, float]:
    """Stream send_argv stdout -> recv_argv stdin draining both stderrs concurrently.

    If max_bytes is set (for resumable-receive testing), terminates send cleanly after
    max_bytes so the receiver saves a partial receive_resume_token.
    """
    t0 = time.perf_counter()
    if not math.isfinite(latency_ms) or latency_ms < 0:
        raise BackendConfigError(f"latency_ms must be finite >= 0, got {latency_ms}")
    if bandwidth_mbps is not None and (not math.isfinite(bandwidth_mbps) or bandwidth_mbps <= 0):
        raise BackendConfigError(f"bandwidth_mbps must be finite > 0, got {bandwidth_mbps}")
    if latency_ms > 0:
        time.sleep(latency_ms / 1000.0)
    bytes_per_sec = (bandwidth_mbps * 1_000_000.0 / 8.0) if bandwidth_mbps is not None else None
    child_env = sanitized_zfs_env()
    p_send = subprocess.Popen(list(send_argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=child_env)
    try:
        p_recv = subprocess.Popen(list(recv_argv), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=child_env)
    except BaseException:
        _stop_pipeline_process(p_send)
        _close_pipeline_stream(p_send.stdout)
        _close_pipeline_stream(p_send.stderr)
        raise
    se: List[bytes] = []
    re_c: List[bytes] = []
    ro: List[bytes] = []

    def drain(stream, sink):
        try:
            while True:
                b = stream.read(65536)
                if not b:
                    break
                sink.append(b)
        finally:
            stream.close()

    threads = [
        threading.Thread(target=drain, args=(p_send.stderr, se), daemon=True),
        threading.Thread(target=drain, args=(p_recv.stderr, re_c), daemon=True),
        threading.Thread(target=drain, args=(p_recv.stdout, ro), daemon=True),
    ]
    total_bytes = 0
    truncated = False
    abort = False
    startup_failed = False
    try:
        for t in threads:
            try:
                t.start()
            except BaseException:
                startup_failed = True
                raise
        assert p_send.stdout is not None and p_recv.stdin is not None
        while True:
            chunk_sz = 256 * 1024
            if max_bytes is not None:
                rem = max_bytes - total_bytes
                if rem <= 0:
                    truncated = True
                    p_send.terminate()
                    break
                chunk_sz = min(chunk_sz, rem)
            chunk = p_send.stdout.read(chunk_sz)
            if not chunk:
                break
            total_bytes += len(chunk)
            p_recv.stdin.write(chunk)
            if bytes_per_sec is not None:
                expected_elapsed = (latency_ms / 1000.0) + (total_bytes / bytes_per_sec)
                actual_elapsed = time.perf_counter() - t0
                if expected_elapsed > actual_elapsed:
                    time.sleep(expected_elapsed - actual_elapsed)
        p_recv.stdin.flush()
    except BrokenPipeError:
        pass
    except BaseException:
        abort = True
        raise
    finally:
        if p_recv.stdin and not p_recv.stdin.closed:
            try:
                p_recv.stdin.close()
            except OSError:
                pass
        if p_send.stdout and not p_send.stdout.closed:
            p_send.stdout.close()
        if abort:
            _stop_pipeline_process(p_send)
            if startup_failed:
                _stop_pipeline_process(p_recv)
            else:
                # Give the receiver time to save a resumable partial stream after EOF.
                try:
                    p_recv.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    _stop_pipeline_process(p_recv)
        p_send.wait()
        p_recv.wait()
        for t in threads:
            if t.ident is not None:
                t.join(timeout=5)
        if abort:
            for t, stream in zip(threads, (p_send.stderr, p_recv.stderr, p_recv.stdout)):
                if not t.is_alive():
                    _close_pipeline_stream(stream)

    dt_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    if truncated:
        raise BackendIOError(f"Simulated mid-stream interruption after {total_bytes} bytes")
    if p_send.returncode != 0 or p_recv.returncode != 0:
        raise BackendIOError(
            f"zfs send|recv failed (send_rc={p_send.returncode}, recv_rc={p_recv.returncode}): "
            f"send_err={b''.join(se).decode(errors='replace').strip()} | "
            f"recv_err={b''.join(re_c).decode(errors='replace').strip()}"
            + (f" | recv_out={b''.join(ro).decode(errors='replace').strip()}" if b"".join(ro).strip() else "")
        )
    return total_bytes, dt_ms


class ZfsReplicator:
    """Incremental raw encrypted replicator with holds, crash-safe bookmarks, and resume tokens."""

    def __init__(
        self,
        *,
        src_runner: ZfsRunner,
        dst_runner: ZfsRunner,
        pipe_fn: Optional[Callable[..., Tuple[int, float]]] = None,
    ) -> None:
        self.src_runner = src_runner
        self.dst_runner = dst_runner
        self.pipe_fn = pipe_fn or _default_pipe_send_recv
        self.dst_witness = None  # set to (authority, scope) to gate receives on the destination pool

    def _argv_for(self, runner: ZfsRunner, cmd: Sequence[str]) -> List[str]:
        if isinstance(runner, (SubprocessZfsRunner, SshZfsRunner)):
            return runner._resolve_argv(cmd)
        return list(cmd)

    def _list_bookmarks(self, ds_path: str, peer_id: str) -> List[Tuple[int, str, str]]:
        """Return [(gen, full_bm_name, guid)] for peer_id sorted newest gen first."""
        r = self.src_runner.run(
            ["zfs", "list", "-Hp", "-t", "bookmark", "-d", "1", "-o", "name,guid", ds_path],
            check=False,
        )
        if r.returncode != 0:
            raise BackendOpError(f"Failed to list replication bookmarks for '{ds_path}': {r.stderr.strip()}")
        pat = re.compile(rf"^ks-repl-{re.escape(peer_id)}-g(\d+)$")
        out: List[Tuple[int, str, str]] = []
        for line in r.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) < 2 or "#" not in parts[0]:
                continue
            short = parts[0].split("#", 1)[1]
            m = pat.match(short)
            if m:
                out.append((int(m.group(1)), parts[0], parts[1].strip()))
        out.sort(key=lambda x: x[0], reverse=True)
        return out

    def _dst_dataset_exists(self, dst_ds: str) -> bool:
        r = self.dst_runner.run(["zfs", "list", "-H", "-o", "name", dst_ds], check=False)
        if r.returncode == 0:
            return True
        err_l = r.stderr.lower()
        if "does not exist" in err_l or "no such" in err_l:
            return False
        raise BackendOpError(f"Failed to probe destination '{dst_ds}': {r.stderr.strip()}")

    def _dst_snap_guids(self, dst_ds: str) -> Dict[str, str]:
        """Return {guid: full_snap_name} on destination."""
        if not self._dst_dataset_exists(dst_ds):
            return {}
        r = self.dst_runner.run(
            ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", dst_ds],
            check=False,
        )
        if r.returncode != 0:
            raise BackendOpError(f"Failed to list destination snapshots for '{dst_ds}': {r.stderr.strip()}")
        out: Dict[str, str] = {}
        for line in r.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) >= 2:
                out[parts[1].strip()] = parts[0].strip()
        return out

    def _dst_resume_token(self, dst_ds: str) -> Optional[str]:
        if not self._dst_dataset_exists(dst_ds):
            return None
        r = self.dst_runner.run(["zfs", "get", "-Hp", "-o", "value", "receive_resume_token", dst_ds], check=False)
        if r.returncode != 0:
            raise BackendOpError(f"Failed to read receive_resume_token for '{dst_ds}': {r.stderr.strip()}")
        tok = r.stdout.strip()
        return tok if tok and tok != "-" else None

    def replicate_snapshot(
        self,
        *,
        src_ds: str,
        dst_ds: str,
        snap_short: str,
        peer_id: str,
        raw: bool = True,
        dst_mountpoint: Optional[str] = None,
        max_bytes: Optional[int] = None,
        latency_ms: float = 0.0,
        bandwidth_mbps: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Replicate src_ds@snap_short -> dst_ds using resumable raw send + holds + crash-safe bookmarks."""
        src_ds = validate_zfs_dataset_path(src_ds)
        dst_ds = validate_zfs_dataset_path(dst_ds)
        peer_id = validate_zfs_component(peer_id, "peer_id")
        target_snap = make_snapshot_name(src_ds, snap_short)

        target_guid = self.src_runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", target_snap]).stdout.strip()
        dst_guids = self._dst_snap_guids(dst_ds)
        if target_guid in dst_guids:
            prev_bms = self._list_bookmarks(src_ds, peer_id)
            order = {g: i for i, g in enumerate(dst_guids)}
            # Never move the replication base backwards when an older, already received
            # snapshot is requested again.
            newer = any(bg in order and order[bg] > order[target_guid] for _g, _bn, bg in prev_bms)
            matching = [g for g, _bn, bg in prev_bms if bg == target_guid]
            if not newer:
                if not matching:
                    next_gen = (prev_bms[0][0] + 1) if prev_bms else 1
                    new_bm = make_bookmark_name(src_ds, f"ks-repl-{peer_id}-g{next_gen}")
                    self.src_runner.run(["zfs", "bookmark", target_snap, new_bm])
                    bm_guid = self.src_runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", new_bm]).stdout.strip()
                    if bm_guid != target_guid:
                        raise BackendOpError(f"Bookmark GUID mismatch: expected {target_guid}, got {bm_guid}")
                    for _g, old_bm, _og in prev_bms:
                        self.src_runner.run(["zfs", "destroy", old_bm], check=False)
                else:
                    # Finish a rotation interrupted after the new bookmark was created.
                    keep_gen = max(matching)
                    for g, old_bm, _og in prev_bms:
                        if g < keep_gen:
                            self.src_runner.run(["zfs", "destroy", old_bm], check=False)
            if (src_ds, peer_id) in getattr(self, "_retained_holds", set()) and not newer:
                self._release_superseded_holds(src_ds, peer_id, target_snap)
            # The receiver may have completed even though the previous attempt reported an error.
            hr = self.src_runner.run(["zfs", "holds", "-H", target_snap], check=False)
            hold_tag = f"ks:repl:{peer_id}"
            if hr.returncode == 0 and any(
                len(parts) >= 2 and parts[1].strip() == hold_tag
                for parts in (line.split("\t") for line in hr.stdout.splitlines())
            ):
                self.src_runner.run(["zfs", "release", hold_tag, target_snap], check=False)
            return {
                "ok": True,
                "mode": "already_present",
                "snapshot": target_snap,
                "guid": target_guid,
                "bytes": 0,
                "duration_ms": 0.0,
            }

        # Check for pending resumable receive token on destination first!
        resume_tok = self._dst_resume_token(dst_ds)
        hold_tag = f"ks:repl:{peer_id}"
        held_snaps: List[str] = []
        mode = "full"
        base_ref: Optional[str] = None
        transfer_attempted = False
        verified = False

        # Place temporary hold on target snapshot so concurrent prune cannot destroy it mid-send
        self.src_runner.run(["zfs", "hold", hold_tag, target_snap], check=False)
        held_snaps.append(target_snap)

        try:
            if resume_tok:
                if not re.fullmatch(r"[0-9A-Za-z][0-9A-Za-z_.:/@-]{0,4095}", resume_tok):
                    raise BackendConfigError(f"Invalid receive_resume_token from destination: {resume_tok!r}")
                mode = "resume"
                send_cmd = ["zfs", "send", "-t", resume_tok]
                recv_cmd = ["zfs", "recv", "-u", "-s", *self._carried_props(src_ds), dst_ds]
            else:
                # Find latest common base: check bookmarks first, then source snapshots matching dst GUIDs
                bookmarks = self._list_bookmarks(src_ds, peer_id)
                for _g, bm_name, bm_guid in bookmarks:
                    if bm_guid in dst_guids:
                        base_ref = bm_name
                        mode = "incremental_bookmark"
                        break
                if base_ref is None and dst_guids:
                    sr = self.src_runner.run(
                        ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", src_ds],
                        check=False,
                    )
                    if sr.returncode != 0:
                        raise BackendOpError(f"Failed to list source snapshots for '{src_ds}': {sr.stderr.strip()}")
                    src_snaps = [l.split("\t") for l in sr.stdout.splitlines() if "\t" in l]
                    for sname, sguid in reversed(src_snaps):
                        if sguid.strip() in dst_guids:
                            base_ref = sname.strip()
                            mode = "incremental_snapshot"
                            self.src_runner.run(["zfs", "hold", hold_tag, base_ref], check=False)
                            held_snaps.append(base_ref)
                            break

                send_cmd = ["zfs", "send"]
                if raw:
                    send_cmd.append("-w")
                if base_ref:
                    send_cmd += ["-i", base_ref, target_snap]
                else:
                    send_cmd.append(target_snap)

                recv_cmd = ["zfs", "recv", "-u", "-s", *self._carried_props(src_ds)]
                if not self._dst_dataset_exists(dst_ds):
                    recv_cmd += ["-o", "readonly=on", "-o", "canmount=noauto"]
                    if dst_mountpoint:
                        if "\n" in dst_mountpoint or "\r" in dst_mountpoint or "\x00" in dst_mountpoint:
                            raise BackendConfigError(f"Invalid dst_mountpoint: {dst_mountpoint!r}")
                        recv_cmd += ["-o", f"mountpoint={dst_mountpoint}"]
                recv_cmd.append(dst_ds)

            def _transfer(send_cmd: List[str], recv_cmd: List[str]) -> Tuple[int, float]:
                nonlocal transfer_attempted
                transfer_attempted = True
                send_argv = self._argv_for(self.src_runner, send_cmd)
                recv_argv = self._argv_for(self.dst_runner, recv_cmd)
                if type(self.dst_runner).__name__ != "FakeZfsRunner":
                    recv_argv = self._gated_recv_argv(recv_cmd, dst_ds)
                pipe_kw: Dict[str, Any] = {"max_bytes": max_bytes}
                if latency_ms:
                    pipe_kw["latency_ms"] = latency_ms
                if bandwidth_mbps is not None:
                    pipe_kw["bandwidth_mbps"] = bandwidth_mbps
                from backends.zfs_gate import pool_gate, _fd_offer, held_gate_fd
                dst_pool = dst_ds.split("/", 1)[0]
                if type(self.dst_runner).__name__ != "FakeZfsRunner":
                    # Round 8: the host-local helper holds the destination pool lock for recv's lifetime.
                    # If this thread already holds that local gate (e.g. reconcile), offer it the lock fd.
                    local_dst = not getattr(self.dst_runner, "ssh_target", None)
                    offer = held_gate_fd(dst_pool) if local_dst else None
                    with _fd_offer(offer) as sock:
                        if sock:
                            recv_argv = [*recv_argv, sock]
                        sent_bytes, dt_ms = self.pipe_fn(send_argv, recv_argv, **pipe_kw)
                else:
                    with pool_gate(dst_pool, self.dst_runner):
                        self._refuse_receive_into_writer(dst_ds)
                        sent_bytes, dt_ms = self.pipe_fn(send_argv, recv_argv, **pipe_kw)

                return sent_bytes, dt_ms

            sent_bytes, dt_ms = _transfer(send_cmd, recv_cmd)

            # Verify destination actually received target_guid
            post_guids = self._dst_snap_guids(dst_ds)
            if target_guid not in post_guids and mode == "resume":
                # The destination saved a partial receive of an earlier snapshot (the daemon and
                # planned handover create their own snapshots). Finish that one, then send the
                # requested snapshot incrementally through the same gated receive path.
                added = [g for g in post_guids if g not in dst_guids]
                if len(added) == 1:
                    sr = self.src_runner.run(
                        ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid", src_ds],
                        check=False,
                    )
                    if sr.returncode != 0:
                        raise BackendOpError(f"Failed to list source snapshots for '{src_ds}': {sr.stderr.strip()}")
                    rows = [line.split("\t") for line in sr.stdout.splitlines() if "\t" in line]
                    rows = [(parts[0].strip(), parts[1].strip()) for parts in rows
                            if parts[0].strip().startswith(src_ds + "@")]
                    base_idx = next((i for i, (_n, g) in enumerate(rows) if g == added[0]), None)
                    target_idx = next((i for i, (n, _g) in enumerate(rows) if n == target_snap), None)
                    if base_idx is not None and target_idx is not None and base_idx < target_idx:
                        base_ref = rows[base_idx][0]
                        self.src_runner.run(["zfs", "hold", hold_tag, base_ref], check=False)
                        held_snaps.append(base_ref)
                        send_cmd = ["zfs", "send"] + (["-w"] if raw else []) + ["-i", base_ref, target_snap]
                        recv_cmd = ["zfs", "recv", "-u", "-s", *self._carried_props(src_ds), dst_ds]
                        more_bytes, more_ms = _transfer(send_cmd, recv_cmd)
                        sent_bytes += more_bytes
                        dt_ms = round(dt_ms + more_ms, 2)
                        post_guids = self._dst_snap_guids(dst_ds)
            if target_guid not in post_guids:
                raise BackendIOError(
                    f"Destination '{dst_ds}' missing expected snapshot GUID {target_guid} after recv"
                )

            verified = True
            if resume_tok or (src_ds, peer_id) in getattr(self, "_retained_holds", set()):
                self._release_superseded_holds(src_ds, peer_id, target_snap)

            # Crash-safe bookmark rotation: create new generation bookmark -> verify GUID -> destroy old
            prev_bms = self._list_bookmarks(src_ds, peer_id)
            next_gen = (prev_bms[0][0] + 1) if prev_bms else 1
            new_bm = make_bookmark_name(src_ds, f"ks-repl-{peer_id}-g{next_gen}")
            self.src_runner.run(["zfs", "bookmark", target_snap, new_bm])
            bm_guid = self.src_runner.run(["zfs", "get", "-Hp", "-o", "value", "guid", new_bm]).stdout.strip()
            if bm_guid != target_guid:
                raise BackendOpError(f"Bookmark GUID mismatch: expected {target_guid}, got {bm_guid}")
            for _g, old_bm, _og in prev_bms:
                self.src_runner.run(["zfs", "destroy", old_bm], check=False)

            return {
                "ok": True,
                "mode": mode,
                "base": base_ref,
                "snapshot": target_snap,
                "guid": target_guid,
                "bookmark": new_bm,
                "bytes": sent_bytes,
                "duration_ms": dt_ms,
            }
        finally:
            keep = False
            previously_retained = (src_ds, peer_id) in getattr(self, "_retained_holds", set())
            if not verified and (transfer_attempted or resume_tok or previously_retained):
                try:
                    keep = self._dst_resume_token(dst_ds) is not None
                except Exception:
                    # Unknown destination state: keep the source needed to resume.
                    keep = True
            if keep:
                # Prune must not destroy snapshots while the destination has a partial receive.
                if not hasattr(self, "_retained_holds"):
                    self._retained_holds = set()
                self._retained_holds.add((src_ds, peer_id))
            else:
                for hs in held_snaps:
                    self.src_runner.run(["zfs", "release", hold_tag, hs], check=False)


    def _release_superseded_holds(self, src_ds: str, peer_id: str, target_snap: str) -> None:
        """Release this peer's retained holds on snapshots up to the verified target."""
        hold_tag = f"ks:repl:{peer_id}"
        r = self.src_runner.run(
            ["zfs", "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "name,guid,userrefs", src_ds],
            check=False,
        )
        if r.returncode != 0:
            return
        complete = True
        for line in r.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) < 3 or not parts[0].startswith(src_ds + "@"):
                continue
            name, _guid, refs = (x.strip() for x in parts[:3])
            if refs.isdigit() and int(refs) > 0:
                hr = self.src_runner.run(["zfs", "holds", "-H", name], check=False)
                if hr.returncode != 0:
                    complete = False
                elif any(len(h) >= 2 and h[1].strip() == hold_tag
                         for h in (x.split("\t") for x in hr.stdout.splitlines())):
                    rr = self.src_runner.run(["zfs", "release", hold_tag, name], check=False)
                    if rr.returncode != 0:
                        complete = False
            if name == target_snap:
                break
        if complete:
            getattr(self, "_retained_holds", set()).discard((src_ds, peer_id))
        else:
            if not hasattr(self, "_retained_holds"):
                self._retained_holds = set()
            self._retained_holds.add((src_ds, peer_id))

    def _gated_recv_argv(self, recv_cmd: List[str], dst_ds: str) -> List[str]:
        """Wrap recv in the host-local gated helper, which holds the pool lock for recv's lifetime."""
        from backends.zfs_gate import helper_invocation
        store = self.dst_witness[0].store if self.dst_witness is not None else None
        witness_file = getattr(store, "base_dir", None)
        req = {"mode": "recv", "pool": dst_ds.split("/", 1)[0], "ds_path": dst_ds, "recv_argv": list(recv_cmd),
               "sudo": bool(getattr(self.dst_runner, "use_sudo", False)),
               "witness_file": str(witness_file) if witness_file is not None else None,
               "scope": self.dst_witness[0].scope_for(self.dst_witness[1]) if self.dst_witness is not None else None}
        argv, _fd = helper_invocation(self.dst_runner, req)
        return argv

    def source_send_raw(self, src_ds: str) -> bool:
        """Raw send iff the SOURCE dataset is encrypted (never decided by local policy).

        A non-raw send of an encrypted dataset emits a plaintext stream. Fails closed
        if the property cannot be read.
        """
        r = self.src_runner.run(["zfs", "get", "-Hp", "-o", "value", "encryption", src_ds], check=False)
        enc = (r.stdout or "").strip()
        if r.returncode != 0 or enc == "":
            raise BackendIOError(f"Cannot read encryption of source '{src_ds}'; refusing to replicate: {r.stderr.strip()}")
        return enc not in ("off", "-")

    def _carried_props(self, src_ds: str) -> List[str]:
        """Carry source dedup and compression to the receiver (default recv drops local properties)."""
        r = self.src_runner.run(["zfs", "get", "-Hp", "-o", "property,value", "dedup,compression", src_ds], check=False)
        if r.returncode != 0:
            raise BackendIOError(f"Cannot read dedup/compression of '{src_ds}'; refusing to replicate without them: {r.stderr.strip()}")
        vals: Dict[str, str] = {}
        for line in r.stdout.splitlines():
            if "\t" in line:
                k, v = line.split("\t", 1)
                if k.strip() in ("dedup", "compression"):
                    vals[k.strip()] = v.strip()
        if set(vals) != {"dedup", "compression"} or any(v in ("", "-") for v in vals.values()):
            raise BackendIOError(
                f"Incomplete dedup/compression properties of '{src_ds}': {vals}; refusing to replicate without them")
        out: List[str] = []
        for k in ("dedup", "compression"):
            out += ["-o", f"{k}={vals[k]}"]
        return out

    def _refuse_receive_into_writer(self, dst_ds: str) -> None:
        r = self.dst_runner.run(["zfs", "get", "-Hp", "-o", "value", "mounted,readonly", dst_ds], check=False)
        vals = [v.strip() for v in r.stdout.splitlines()]
        if r.returncode == 0 and len(vals) >= 2 and vals[1] == "off" and vals[0] == "yes":
            raise BackendOpError(f"Refusing to receive into '{dst_ds}': destination is mounted writable")

    def publish_heads(self, heads: Dict[str, str]) -> None:
        """Record replicated head GUIDs on the witness (provenance for later takeover)."""
        if self.dst_witness is None:
            return
        authority, scope = self.dst_witness
        scope = authority.scope_for(scope)
        for _ in range(5):
            rec, etag = authority.store.get(scope)
            if rec is None or not etag:
                raise BackendConfigError(f"No witness record for '{scope}'")
            binding = getattr(self, "heads_binding", None)
            if binding is None:
                raise BackendConfigError("publish_heads requires heads_binding=(owner, epoch, lease_id)")
            phase = "released" if rec.get("released") is True else str(rec.get("phase") or "active")
            if (rec.get("owner"), int(rec.get("epoch", -1)), rec.get("lease_id")) != (binding[0], int(binding[1]), binding[2]) or phase != "active":
                raise BackendEpochConflictError("Witness owner/epoch/lease changed; refusing to publish stale replica heads")
            upd = dict(rec)
            upd["heads"] = {**(rec.get("heads") or {}), **heads}
            try:
                authority.store.put_if_match(scope, upd, etag)
                return
            except BackendEpochConflictError:
                continue
        raise BackendEpochConflictError("Could not publish replica heads to witness")

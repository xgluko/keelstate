#!/usr/bin/env python3
"""Golden daemon traces (parity vectors) for the fleet watch-sync daemon.

Each file in tests/fixtures/daemon-parity/*.json is a language-neutral scenario:
a setup preset, scripted faults, one or more daemon runs (a run is a daemon
restart over the same state directory) with timed actions, and the trace the
current Python daemon produced: every grailctl/migrate call with its flags, the
final volume registry state, the daemon's dataset state, the event log and the
snapshot count. Any implementation (Python, Rust, ports) can replay the same
files with its own simulator; docs/daemon-parity-vectors.md describes the format.

Run:     python3 tests/test_daemon_parity_vectors.py
Record:  python3 tests/test_daemon_parity_vectors.py --record   (rewrites the vectors)
"""
import copy
import json
import os
import sys
import time
import unittest
from pathlib import Path

os.environ["TZ"] = "UTC"
time.tzset()
# The daemon reads host and registry overrides from the environment; vectors must not depend on them.
for _k in [k for k in os.environ if k.startswith(("GRAIL_", "KEELSTATE_"))]:
    del os.environ[_k]

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import test_deferred_pitr_daemon as base  # noqa: E402

VECTORS = HERE / "fixtures" / "daemon-parity"
SCHEMA = "keelstate.daemon-parity/v1"
DS, HOST, T0 = base.DS, base.HOST, base.T0

CAS_TIMEOUT = {"ok": False, "exit_code": 5, "reason": "epoch_promote_failed",
               "error": "S3 network/timeout error on PUT /bucket/owner.json: timed out"}

# ---------------------------------------------------------------------------
# Scenario definitions (inputs only; "expect" is recorded from the daemon).
# ---------------------------------------------------------------------------

def run(*steps):
    return [{"t": t, "actions": list(a)} for t, *a in steps]


W = lambda path, value: {"type": "write", "path": path, "value": value}  # noqa: E731

SCENARIOS = [
    {"name": "pitr_periodic_flush_while_mounted",
     "summary": "Deferred PITR: a mounted dirty volume gets its snapshot at the 900 s cadence.",
     "setup": {"preset": "fresh"},
     "runs": [run((0,), (520, W("image.png", "late image")), (830,), (899,), (901,))]},
    {"name": "pitr_unmount_before_deadline_snapshots_first",
     "summary": "Deferred PITR: idle unmount before the cadence deadline snapshots the mounted volume first.",
     "setup": {"preset": "fresh", "idle_unmount_secs": 310},
     "runs": [run((0,), (80, W("image.png", "synthetic image")), (300,), (609,), (611,))]},
    {"name": "pitr_delete_is_covered",
     "summary": "Deferred PITR: a deletion is in the pre-unmount snapshot.",
     "setup": {"preset": "fresh", "idle_unmount_secs": 310},
     "runs": [run((0,), (80, {"type": "delete", "path": "initial.txt"}), (300,), (609,), (611,))]},
    {"name": "pitr_sqlite_change_is_covered",
     "summary": "Deferred PITR: a SQLite-only change is exported and is in the pre-unmount snapshot.",
     "setup": {"preset": "fresh", "idle_unmount_secs": 310},
     "runs": [run((0,), (80, {"type": "sqlite", "value": "db1"}), (300,), (609,), (611,))]},
    {"name": "pitr_legacy_backlog_recovered_after_restart",
     "summary": "Deferred PITR: an unmounted backlog left by an older daemon is remounted, snapshotted and unmounted.",
     "setup": {"preset": "legacy_unmounted"},
     "runs": [run((5000,), (5601,))]},
    {"name": "pitr_disabled_no_snapshots",
     "summary": "PITR disabled: syncs happen, no snapshot and no PITR flush.",
     "setup": {"preset": "fresh", "pitr_enabled": False},
     "runs": [run((0,), (80, W("image.png", "synthetic image")), (300,), (901,), (2000,))]},
    {"name": "pitr_failed_snapshot_retried_after_restart",
     "summary": "Deferred PITR: a failing snapshot keeps pitr_pending; the next daemon run completes it.",
     "setup": {"preset": "fresh", "idle_unmount_secs": 310},
     "runs": [run((0,), (80, W("image.png", "synthetic image")), (300,),
                  (610, {"type": "set", "key": "fail_snapshot", "value": True})),
              run((5000, {"type": "set", "key": "fail_snapshot", "value": False}), (5020,))]},
    {"name": "budget_halt_defers_then_recovers",
     "summary": "Budget hard limit: no storage calls at all; after the budget returns the backlog completes.",
     "setup": {"preset": "legacy_unmounted", "budget": False},
     "runs": [run((5000,)), run((5020, {"type": "set", "key": "budget", "value": True}))]},
    {"name": "fencing_foreign_owner_pauses",
     "summary": "Fencing: another host owns owner.json; the daemon pauses and never promotes or flushes.",
     "setup": {"preset": "legacy_unmounted", "owner": "standby", "r2_epoch": 10},
     "runs": [run((5000,))]},
    {"name": "fencing_external_epoch_pauses",
     "summary": "Fencing: the remote epoch moves under a mounted writer; the daemon pauses and does not flush.",
     "setup": {"preset": "fresh"},
     "runs": [run((0,), (80, W("image.png", "synthetic image")), (300,), (310, {"type": "inc_r2_epoch"}), (901,))]},
    {"name": "fencing_race_between_check_and_flush",
     "summary": "Fencing: a standby takes over between the guard and the flush (flush rc=4); pause, keep pitr_pending.",
     "setup": {"preset": "fresh", "idle_unmount_secs": 310},
     "runs": [run((0,), (80, W("image.png", "synthetic image")), (300,),
                  (610, {"type": "set", "key": "race_on_flush", "value": True}))]},
    {"name": "s3_cas_timeout_outage_recovers",
     "summary": "S3 outage: 12 cold promotes fail with a wrapped CAS timeout (rc=5); not counted, no pause, backlog completes.",
     "setup": {"preset": "legacy_unmounted"},
     "faults": [{"id": "cas", "op": "promote", "rc": 5, "out": CAS_TIMEOUT, "count": 12}],
     "runs": [run((5000, {"type": "fault", "id": "cas", "on": True}), *[(5601 + 2000 * k,) for k in range(16)])]},
    {"name": "s3_error_promote_not_counted",
     "summary": "S3 outage: promote rc=5 reason=s3_error on every cycle is transient, never pauses.",
     "setup": {"preset": "legacy_unmounted"},
     "faults": [{"id": "s3", "op": "promote", "rc": 5, "out": {"ok": False, "reason": "s3_error"}}],
     "runs": [run((5000, {"type": "fault", "id": "s3", "on": True}), *[(5601 + 2000 * k,) for k in range(8)])]},
    {"name": "dead_mount_promote_failures_bounded",
     "summary": "Dead mount: a permanently failing cold promote (rc=1) pauses after 5 counted retries.",
     "setup": {"preset": "legacy_unmounted"},
     "faults": [{"id": "dead", "op": "promote", "rc": 1, "out": {"ok": False, "error": "promote failed"}}],
     "runs": [run((5000, {"type": "fault", "id": "dead", "on": True}), *[(5601 + 2000 * k,) for k in range(8)])]},
    {"name": "ambiguous_promote_committed_without_evidence_pauses",
     "summary": "Ambiguous promote: owner.json commits but promote reports a CAS timeout and leaves no local handover evidence; the moved epoch fails closed.",
     "setup": {"preset": "legacy_unmounted"},
     "faults": [{"id": "amb", "op": "promote", "rc": 5, "out": CAS_TIMEOUT, "count": 1, "commit": True}],
     "runs": [run((5000, {"type": "fault", "id": "amb", "on": True}), (5601,), (7601,), (9601,))]},
    {"name": "ambiguous_promote_own_committed_with_evidence_adopted",
     "summary": "Ambiguous promote: this host's promote commits owner.json but reports a CAS timeout; promote_handover.json proves the commit, so the daemon adopts the new epoch instead of pausing.",
     "setup": {"preset": "legacy_unmounted", "promote_evidence": True},
     "faults": [{"id": "amb", "op": "promote", "rc": 5, "out": CAS_TIMEOUT, "count": 1, "commit": True, "evidence": True}],
     "runs": [run((5000, {"type": "fault", "id": "amb", "on": True}), (5601,), (7601,), (9601,))]},
    {"name": "ambiguous_promote_evidence_from_other_attempt_pauses",
     "summary": "Ambiguous promote with evidence: the handover names a different promote_id than owner.json (another attempt on this host moved the epoch); the daemon pauses.",
     "setup": {"preset": "legacy_unmounted", "promote_evidence": True},
     "faults": [{"id": "amb", "op": "promote", "rc": 5, "out": CAS_TIMEOUT, "count": 1, "commit": True, "evidence": "other_attempt"}],
     "runs": [run((5000, {"type": "fault", "id": "amb", "on": True}), (5601,), (7601,), (9601,))]},
    {"name": "resume_idle_epoch_live_request",
     "summary": "Resume: a live resume request on an idle dataset whose epoch moved on this host reconciles known_epoch without promoting.",
     "setup": {"preset": "idle_after_same_host_promote", "status_reports_fencing": True},
     "runs": [run((5000, {"type": "live_resume"}), (5040,))]},
    {"name": "resume_idle_epoch_then_change_syncs",
     "summary": "Resume: after reconciling an idle epoch, a later change syncs without pausing.",
     "setup": {"preset": "idle_after_same_host_promote", "status_reports_fencing": True},
     "runs": [run((5000, {"type": "live_resume"}), (5040,), (6000, W("image.png", "after resume")), (6400,), (7000,))]},
    {"name": "resume_foreign_owner_not_adopted",
     "summary": "Resume: a resume request does not adopt an epoch owned by another host.",
     "setup": {"preset": "idle_after_same_host_promote", "status_reports_fencing": True, "owner": "standby"},
     "runs": [run((5000, {"type": "live_resume"}), (5040,))]},
]

# ---------------------------------------------------------------------------
# Reference replayer for the Python daemon.
# ---------------------------------------------------------------------------

def _argv_to_call(op, argv, root, migrate):
    rest = argv[2:]
    flags, pos, i = {}, [], 0
    while i < len(rest):
        a = rest[i]
        if a.startswith("--"):
            if i + 1 < len(rest) and not rest[i + 1].startswith("--"):
                flags[a] = rest[i + 1]
                i += 2
                continue
            flags[a] = True
        else:
            pos.append(a)
        i += 1
    return _norm({"op": op, "args": pos, "flags": flags}, root, migrate)


def _norm(value, root, migrate=None):
    if isinstance(value, dict):
        return {k: _norm(v, root, migrate) for k, v in sorted(value.items())}
    if isinstance(value, list):
        return [_norm(v, root, migrate) for v in value]
    if isinstance(value, str):
        if migrate and value == migrate:
            return "$MIGRATE"
        return value.replace(root, "$ROOT")
    return value


# Fields whose value is an opaque digest of local paths and mtimes; only presence is compared.
OPAQUE = {"last_fp"}


def _opaque(d):
    return {k: ("<opaque>" if k in OPAQUE and v is not None else v) for k, v in d.items()}


def replay(vec, daemon=None):
    setup = vec.get("setup", {})
    s = base.Sim(enabled=setup.get("pitr_enabled", True))
    try:
        if not s.enabled:
            c = json.loads(s.config.read_text())
            c["datasets"][DS]["pitr_enabled"] = False
            s.config.write_text(json.dumps(c))
        if "idle_unmount_secs" in setup:
            s.idle_override = setup["idle_unmount_secs"]
        preset = setup.get("preset", "fresh")
        if preset in ("legacy_unmounted", "idle_after_same_host_promote"):
            s.legacy_unmounted()
        if preset == "idle_after_same_host_promote":
            s.vol["pitr_last_snapshot_ts"] = T0 + 400
            s.snapshot = dict(s.live)
            s.snapshots.append(dict(s.live))
            s.vol["pitr_head_txg"] = len(s.snapshots)
            s.r2_epoch = 10
            s.vol.update(status="unmounted", epoch=10)
            s.save_vol()
        if "owner" in setup:
            s.owner = setup["owner"]
        if "r2_epoch" in setup:
            s.r2_epoch = setup["r2_epoch"]
        if "budget" in setup:
            s.budget = setup["budget"]

        faults = {f["id"]: dict(f, on=False, used=0) for f in vec.get("faults", [])}
        # setup.promote_evidence models grailctl promote's durable attempt record:
        # promote_handover.json next to the registry state, promote_id in owner.json,
        # and status reporting r2_promote_id and the cause of fencing.
        evidence = setup.get("promote_evidence", False)
        ws = s.vp.parent
        handover = ws / "promote_handover.json"
        backend = {"s3_endpoint": "https://s3.example.test", "s3_bucket": "bucket", "s3_prefix": "base"}
        if evidence:
            c = json.loads(s.config.read_text())
            c.update(s3_endpoint=backend["s3_endpoint"], bucket=backend["s3_bucket"], prefix=backend["s3_prefix"])
            s.config.write_text(json.dumps(c))
            s.vol.update(backend)
            s.save_vol()
        ids = {"n": 0, "remote": "promote-initial"}

        def new_id():
            ids["n"] += 1
            return f"promote-{ids['n']:04d}"

        def record_attempt(pid):
            handover.write_text(json.dumps({"host_id": HOST, "promote_id": pid,
                                            "target_epoch": s.r2_epoch + 1, "backend": backend,
                                            "local_epoch": s.vol.get("epoch")}))

        base_command = s.command

        def evidence_command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "promote":
                pid = new_id()
                record_attempt(pid)
                rc, out = base_command(cmd, env, timeout)
                if rc == 0:
                    ids["remote"] = pid
                return rc, out
            rc, out = base_command(cmd, env, timeout)
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "unmount" and rc == 0:
                # Real grailctl unmount removes the attempt record.
                handover.unlink(missing_ok=True)
            if len(c) > 1 and c[0] == "fake-grailctl" and c[1] == "status" and rc == 0:
                local = s.vol.get("epoch")
                lag = local is not None and int(s.r2_epoch) > int(local)
                recorded = s.vol.get("status") == "fenced"
                foreign = bool(s.owner) and s.owner != HOST
                out = dict(out, r2_promote_id=ids["remote"], local_epoch=local,
                           fenced=bool(foreign or lag or recorded),
                           fenced_epoch_lag_only=bool(lag and not recorded and not foreign))
            return rc, out
        if evidence:
            s.command = evidence_command
        fencing_status = setup.get("status_reports_fencing", False)
        orig = s.command

        def command(cmd, env, timeout=120):
            c = [str(x) for x in cmd]
            op = "export" if len(c) > 1 and c[1] == str(s.migrate) else c[1]
            for f in faults.values():
                if f["on"] and f["op"] == op and (f.get("count") is None or f["used"] < f["count"]):
                    f["used"] += 1
                    s.calls.append((op, c))
                    if f.get("commit"):
                        if f.get("evidence") and evidence:
                            pid = new_id()
                            record_attempt(pid)
                            ids["remote"] = pid if f["evidence"] is True else new_id()
                        s.r2_epoch += 1
                    return f["rc"], copy.deepcopy(f["out"])
            rc, out = orig(cmd, env, timeout)
            if fencing_status and op == "status" and rc == 0:
                local = s.vol.get("epoch")
                fenced = local is not None and (int(s.r2_epoch) > int(local) or (s.owner and s.owner != HOST))
                out = dict(out, fenced=bool(fenced), local_epoch=local)
            return rc, out
        s.command = command

        def action(a):
            t = a["type"]
            if t == "write":
                s.write(a["path"], a["value"])
            elif t == "delete":
                (s.source / a["path"]).unlink()
            elif t == "sqlite":
                s.db.write_text(a["value"])
            elif t == "set":
                assert a["key"] in ("fail_snapshot", "race_on_flush", "budget", "owner"), a
                setattr(s, a["key"], a["value"])
            elif t == "inc_r2_epoch":
                s.r2_epoch += 1
            elif t == "fault":
                faults[a["id"]]["on"] = a["on"]
            elif t == "live_resume":
                (s.statep.parent / "resume-requests.json").write_text(json.dumps([DS]))
            else:
                raise AssertionError(f"unknown action {t}")

        root, migrate = str(s.root), str(s.migrate)

        def dataset_state():
            st = json.loads(s.statep.read_text()) if s.statep.exists() else {}
            return _norm(_opaque(st.get("datasets", {}).get(DS, {})), root, migrate)

        checkpoints = []
        for steps in vec["runs"]:
            for step in steps:
                acts = step["actions"]
                s.at(step["t"], (lambda acts=acts: [action(a) for a in acts]) if acts else None)
            s.run(daemon)
            # State each daemon process leaves behind, so a restart cannot mask a lost field.
            checkpoints.append({"calls": len(s.calls), "volume": _norm(s.vol, root, migrate),
                                "dataset": dataset_state(), "snapshots": len(s.snapshots)})
        events = []
        if s.events.exists():
            # "ts" (wall clock) and "pid" are process facts, not daemon behaviour.
            events = [{k: v for k, v in json.loads(l).items() if k not in ("ts", "pid")}
                      for l in s.events.read_text().splitlines() if l.strip()]
        state = json.loads(s.statep.read_text()) if s.statep.exists() else {}
        return {
            "calls": [_argv_to_call(op, c, root, migrate) for op, c in s.calls],
            "events": _norm(events, root, migrate),
            "volume": _norm(s.vol, root, migrate),
            "dataset": _norm(_opaque(state.get("datasets", {}).get(DS, {})), root, migrate),
            "snapshots": len(s.snapshots),
            "snapshot_matches_live": s.snapshot == s.live,
            "last_snapshot": s.snapshot,
            **({"promote_handover": json.loads(handover.read_text()) if handover.exists() else None,
                "remote_promote_id": ids["remote"]} if evidence else {}),
            "runs": checkpoints,
        }
    finally:
        s.close()


def load_vectors():
    return [json.loads(p.read_text()) for p in sorted(VECTORS.glob("*.json"))]


def record():
    VECTORS.mkdir(parents=True, exist_ok=True)
    for sc in SCENARIOS:
        first, second = replay(sc), replay(sc)
        if first != second:
            raise SystemExit(f"{sc['name']}: trace is not deterministic")
        vec = {"schema": SCHEMA, **sc, "expect": first}
        (VECTORS / f"{sc['name']}.json").write_text(json.dumps(vec, indent=2, sort_keys=False) + "\n")
        print(f"recorded {sc['name']}: {len(first['calls'])} calls, {len(first['events'])} events")


class DaemonParityVectors(unittest.TestCase):
    def test_vectors_match_scenarios(self):
        names = {v["name"] for v in load_vectors()}
        self.assertEqual(names, {s["name"] for s in SCENARIOS})
        for v in load_vectors():
            self.assertEqual(v["schema"], SCHEMA)
            sc = next(s for s in SCENARIOS if s["name"] == v["name"])
            self.assertEqual({k: v for k, v in v.items() if k not in ("schema", "expect")}, json.loads(json.dumps(sc)),
                             f"{v['name']}: inputs changed; re-record")

    def test_python_daemon_reproduces_vectors(self):
        vectors = load_vectors()
        self.assertGreaterEqual(len(vectors), 20)
        for v in vectors:
            with self.subTest(v["name"]):
                got = replay(v)
                for key in ("calls", "volume", "dataset", "events", "snapshots", "snapshot_matches_live",
                            "last_snapshot", "runs", "promote_handover", "remote_promote_id"):
                    if key in ("promote_handover", "remote_promote_id") and key not in v["expect"]:
                        continue
                    self.assertEqual(got[key], v["expect"][key], f"{v['name']}: {key} differs")


if __name__ == "__main__":
    if "--record" in sys.argv:
        record()
    else:
        unittest.main()

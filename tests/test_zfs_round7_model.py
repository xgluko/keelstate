#!/usr/bin/env python3
"""Round 7: deterministic interleaving explorer for the distributed lease state machine.

Model assumptions (see docs/zfs-failover-spec.md):
- Each host has its own pool and one pool gate; steps that touch a pool's datasets run under that gate.
- Every transition to writable checks the witness under the gate of the pool being mounted, and
  re-checks it right after mounting, undoing the mount if the grant is gone.
- Planned handover fences the source under the SOURCE pool gate, and re-fences it under that gate
  before the destination is activated.
- Unplanned takeover publishes a non-writable 'fencing' phase, then requires the old holder to be
  stopped (fence hook that kills/powers off) or explicit operator confirmation.
- A frozen holder executes no userspace step until it resumes; on resume its watchdog re-checks the
  witness and self-fences if the grant is gone. A holder stopped by the fence hook never resumes.

The explorer enumerates every interleaving (depth-first, memoised on state) and checks after every
step that at most one host has the dataset mounted writable.
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))

HOSTS = ("A", "B")


def granted(w, host, lease):
    return w[1] == host and w[2] == lease and w[0] in ("active", "transferred")


class Explorer:
    def __init__(self, procs, stop_fence=True):
        # procs: list of (kind, ...)
        self.procs = procs
        self.stop_fence = stop_fence
        self.seen = set()
        self.violations = []
        self.states = 0

    def initial(self):
        # witness: (phase, owner, lease); pcs per proc; gates per host; rw; stopped; frozen
        pcs = tuple(0 for _ in self.procs)
        return (("active", "A", "L1"), pcs, (None, None), (True, False), frozenset(), frozenset({"A"} if self.frozen else set()))

    frozen = False

    def rw_count(self, s):
        return sum(1 for x in s[3] if x)

    def step(self, s, i):
        """Return list of successor states for process i, or [] if blocked/done."""
        w, pcs, gates, rw, stopped, frozen = s
        proc = self.procs[i]
        pc = pcs[i]
        kind = proc[0]
        host = proc[1]
        if host in stopped or host in frozen:
            return []
        gates = list(gates); rw = list(rw); pcs = list(pcs); w = list(w)
        out = []

        def emit(npc=None, **_):
            p2 = list(pcs)
            if npc is not None:
                p2[i] = npc
            out.append((tuple(w), tuple(p2), tuple(gates), tuple(rw), frozenset(stopped), frozenset(frozen)))

        def hidx(h):
            return HOSTS.index(h)

        if kind == "activate":
            lease = proc[2]
            h = hidx(host)
            if pc == 0:  # take own pool gate
                if gates[h] is not None:
                    return []
                gates[h] = i
                emit(1)
            elif pc == 1:  # witness check under gate
                emit(2 if granted(w, host, lease) else 9)
            elif pc == 2:  # mount writable
                rw[h] = True
                emit(3)
            elif pc == 3:  # post-check
                if not granted(w, host, lease):
                    rw[h] = False
                emit(4)
            elif pc == 4:
                gates[h] = None
                emit(10)
            elif pc == 9:
                gates[h] = None
                emit(10)
            return out

        if kind == "handover":
            src, dst = proc[1], proc[2]
            si, di = hidx(src), hidx(dst)
            if pc == 0:
                if not (w[0] == "active" and w[1] == src):
                    emit(10)
                else:
                    w[0] = "handover"
                    emit(1)
            elif pc == 1:  # fence source under source gate
                if gates[si] is not None:
                    return []
                gates[si] = i
                emit(2)
            elif pc == 2:
                rw[si] = False
                gates[si] = None
                emit(3)
            elif pc == 3:  # transfer ownership on witness (non-writable transferred phase)
                if w[0] != "handover":
                    emit(10)
                else:
                    w[:] = ["transferred", dst, "L2"]
                    emit(4)
            elif pc == 4:  # re-fence source under source gate
                if gates[si] is not None:
                    return []
                gates[si] = i
                emit(5)
            elif pc == 5:
                rw[si] = False
                gates[si] = None
                emit(6)
            elif pc == 6:  # activate destination under destination gate
                if gates[di] is not None:
                    return []
                gates[di] = i
                emit(7)
            elif pc == 7:
                if granted(w, dst, "L2"):
                    rw[di] = True
                emit(8)
            elif pc == 8:
                if not granted(w, dst, "L2"):
                    rw[di] = False
                gates[di] = None
                emit(9)
            elif pc == 9:
                if w[0] == "transferred" and w[1] == dst:
                    w[0] = "active"
                emit(10)
            return out

        if kind == "takeover":
            old, new = proc[2], proc[1]
            oi, ni = hidx(old), hidx(new)
            fence = proc[3]
            if pc == 0:
                if w[1] == new:
                    emit(10)
                else:
                    w[:] = ["fencing", new, "L3"]
                    emit(1)
            elif pc == 1:  # fence old holder
                if fence == "stop" or fence == "operator":
                    stopped = set(stopped); stopped.add(old)
                    rw[oi] = False
                    emit(2)
                else:  # unmount-only / cooperative from outside: does not take the old holder's pool gate
                    emit(11)
            elif pc == 11:
                rw[oi] = False
                emit(2)
            elif pc == 2:
                w[0] = "active"
                emit(3)
            elif pc == 3:
                if gates[ni] is not None:
                    return []
                gates[ni] = i
                emit(4)
            elif pc == 4:
                if granted(w, new, "L3"):
                    rw[ni] = True
                emit(5)
            elif pc == 5:
                if not granted(w, new, "L3"):
                    rw[ni] = False
                gates[ni] = None
                emit(10)
            return out

        if kind == "resume":  # frozen holder resumes and its watchdog re-checks the witness
            h = hidx(host)
            if pc == 0:
                if gates[h] is not None:
                    return []
                gates[h] = i
                emit(1)
            elif pc == 1:
                if not (w[1] == host and w[0] == "active"):
                    rw[h] = False
                gates[h] = None
                emit(10)
            return out
        return []

    def run(self):
        start = self.initial()
        stack = [start]
        self.seen.add(start)
        while stack:
            s = stack.pop()
            self.states += 1
            if self.rw_count(s) > 1:
                self.violations.append(s)
                continue
            succ = []
            for i in range(len(self.procs)):
                succ.extend(self.step(s, i))
            frozen = s[5]
            if frozen and not succ:
                # time passes: frozen holders resume (unless stopped)
                for h in frozen:
                    pcs = list(s[1])
                    procs2 = self.procs
                    idx = next((k for k, p in enumerate(procs2) if p[0] == "resume" and p[1] == h), None)
                    if idx is not None:
                        pcs[idx] = 0
                    succ.append((s[0], tuple(pcs), s[2], s[3], s[4], frozenset(frozen - {h})))
            for t in succ:
                if t not in self.seen:
                    self.seen.add(t)
                    stack.append(t)
        return self.violations


class TestInterleavings(unittest.TestCase):
    def test_handover_with_concurrent_stale_source_activations(self):
        ex = Explorer([("handover", "A", "B"), ("activate", "A", "L1"), ("activate", "A", "L1"),
                       ("activate", "B", "L2")])
        v = ex.run()
        print(f"MODEL_HANDOVER states={ex.states} violations={len(v)}")
        self.assertEqual(v[:2], [])

    def test_takeover_stop_fence_with_frozen_holder_and_inflight_activation(self):
        ex = Explorer([("takeover", "B", "A", "stop"), ("activate", "A", "L1"), ("resume", "A")])
        ex.frozen = True
        v = ex.run()
        print(f"MODEL_TAKEOVER_STOP_FROZEN states={ex.states} violations={len(v)}")
        self.assertEqual(v[:2], [])

    def test_takeover_operator_confirmation(self):
        ex = Explorer([("takeover", "B", "A", "operator"), ("activate", "A", "L1"), ("resume", "A")])
        ex.frozen = True
        v = ex.run()
        print(f"MODEL_TAKEOVER_OPERATOR states={ex.states} violations={len(v)}")
        self.assertEqual(v[:2], [])

    def test_unmount_only_fence_is_unsafe_with_inflight_activation(self):
        ex = Explorer([("takeover", "B", "A", "unmount"), ("activate", "A", "L1")])
        v = ex.run()
        print(f"MODEL_TAKEOVER_UNMOUNT_ONLY states={ex.states} violations={len(v)}")
        self.assertTrue(v, "unmount-only fencing must be shown unsafe by the model")


if __name__ == "__main__":
    unittest.main()

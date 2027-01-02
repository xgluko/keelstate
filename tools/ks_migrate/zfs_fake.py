"""Command-level fake of the subset of zfs used by ZfsCommandAdapter.

Datasets are directories under root/<pool>/<dataset>; snapshots are read-only copies under
<dataset>/.zfs/snapshot/<name>, like snapdir=visible. Properties and holds are kept in JSON.
"""
from __future__ import annotations

import json
import os
import shutil
import time
from typing import List, Optional, Tuple

from adapters import Runner, sync_tree


class ZfsCommandFake(Runner):
    def __init__(self, root: str) -> None:
        self.root = root
        os.makedirs(root, exist_ok=True)
        self.state_path = os.path.join(root, ".zfs-fake-state.json")
        self.calls: List[List[str]] = []

    def _state(self):
        if os.path.exists(self.state_path):
            with open(self.state_path) as f:
                return json.load(f)
        return {"datasets": {}}

    def _save(self, s):
        with open(self.state_path, "w") as f:
            json.dump(s, f)

    def _dir(self, ds: str) -> str:
        return os.path.join(self.root, ds)

    def run(self, argv: List[str], stdin: Optional[bytes] = None) -> Tuple[int, str, str]:
        self.calls.append(list(argv))
        assert argv[0] == "zfs", argv
        cmd = argv[1]
        s = self._state()
        try:
            if cmd == "create":
                props = {}
                it = iter(argv[2:])
                name = None
                for a in it:
                    if a == "-o":
                        k, v = next(it).split("=", 1)
                        props[k] = v
                    else:
                        name = a
                key = None
                if props.get("keyformat") == "raw":
                    if stdin is None or len(stdin) != 32:
                        return 1, "", "raw key must be 32 bytes"
                    key = stdin.hex()
                d = self._dir(name)
                os.makedirs(d, exist_ok=True)
                s["datasets"][name] = {"props": dict(props, mounted="yes", readonly=props.get("readonly", "off")),
                                       "snaps": {}, "key": key, "dir": d}
                self._save(s)
                return 0, "", ""
            if cmd == "list":
                args = argv[2:]
                snap = "-t" in args and args[args.index("-t") + 1] == "snapshot"
                cols = args[args.index("-o") + 1].split(",") if "-o" in args else ["name"]
                target = args[-1]
                if target not in s["datasets"]:
                    return 1, "", "cannot open dataset: dataset does not exist"
                if not snap:
                    return 0, target + "\n", ""
                lines = []
                for sn, info in s["datasets"][target]["snaps"].items():
                    row = []
                    for c in cols:
                        if c == "name":
                            row.append(target + "@" + sn)
                        elif c == "creation":
                            row.append(str(info["creation"]))
                        elif c == "guid":
                            row.append(str(info["guid"]))
                        else:
                            row.append(str(info["props"].get(c, "-")))
                    lines.append("\t".join(row))
                return 0, "\n".join(lines) + ("\n" if lines else ""), ""
            if cmd == "get":
                args = argv[2:]
                prop = [a for a in args if a not in ("-Hp", "-o", "value")][0]
                target = args[-1]
                ds, _, sn = target.partition("@")
                if ds not in s["datasets"]:
                    return 1, "", "dataset does not exist"
                props = s["datasets"][ds]["snaps"][sn]["props"] if sn else s["datasets"][ds]["props"]
                return 0, str(props.get(prop, "-")) + "\n", ""
            if cmd == "set":
                target = argv[-1]
                ds, _, sn = target.partition("@")
                props = s["datasets"][ds]["snaps"][sn]["props"] if sn else s["datasets"][ds]["props"]
                for a in argv[2:-1]:
                    k, v = a.split("=", 1)
                    props[k] = v
                self._save(s)
                return 0, "", ""
            if cmd == "snapshot":
                props = {}
                it = iter(argv[2:])
                target = None
                for a in it:
                    if a == "-o":
                        k, v = next(it).split("=", 1)
                        props[k] = v
                    else:
                        target = a
                ds, _, sn = target.partition("@")
                d = s["datasets"][ds]
                if sn in d["snaps"]:
                    return 1, "", "snapshot exists"
                sd = os.path.join(d["dir"], ".zfs", "snapshot", sn)
                os.makedirs(sd)
                sync_tree(d["dir"], sd)
                p = os.path.join(sd, ".zfs")
                if os.path.isdir(p):
                    shutil.rmtree(p)
                d["snaps"][sn] = {"creation": int(time.time()), "guid": len(d["snaps"]) + 1000, "props": props, "holds": []}
                self._save(s)
                return 0, "", ""
            if cmd == "holds":
                target = argv[-1]
                ds, _, sn = target.partition("@")
                hs = s["datasets"][ds]["snaps"][sn]["holds"]
                return 0, "".join(target + "\t" + h + "\t-\n" for h in hs), ""
            if cmd == "hold":
                tag, target = argv[2], argv[3]
                ds, _, sn = target.partition("@")
                h = s["datasets"][ds]["snaps"][sn]["holds"]
                if tag not in h:
                    h.append(tag)
                self._save(s)
                return 0, "", ""
            if cmd == "release":
                tag, target = argv[2], argv[3]
                ds, _, sn = target.partition("@")
                h = s["datasets"][ds]["snaps"][sn]["holds"]
                if tag in h:
                    h.remove(tag)
                self._save(s)
                return 0, "", ""
            if cmd == "destroy":
                target = argv[-1]
                ds, _, sn = target.partition("@")
                for one in sn.split(","):
                    info = s["datasets"][ds]["snaps"][one]
                    if info["holds"]:
                        return 1, "", "snapshot is held"
                    shutil.rmtree(os.path.join(s["datasets"][ds]["dir"], ".zfs", "snapshot", one))
                    del s["datasets"][ds]["snaps"][one]
                self._save(s)
                return 0, "", ""
            if cmd == "mount":
                return 0, "", ""
            return 1, "", "unsupported " + cmd
        except (KeyError, StopIteration) as e:
            return 1, "", "fake error " + repr(e)

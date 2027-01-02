**Bend 2 hybrid, experimental partial port.** **Not a v0.1.3 replacement:** 0 of 18 features work fully, 7 are partial, 11 are missing.

Bend 2.0.41 has no TLS, cryptography, JSON parser or directory operations, so a pure-Bend port cannot talk to R2. In the hybrid, Bend makes the protocol decisions and a Python shim (`shim/io_host.py`) does HTTP to a local mock S3, file writes and snapshot reads through the Python reference library.

```bash
bend PROOF.bend                                   # checks the formal laws
bend src/LiveMain.bend -o bin/keelstate-bend-live  # hybrid binary
python3 tests/replay_traces.py 30 12               # 360 operations vs Python, 0 mismatches
```

**What works in the hybrid, against local mock S3 only:** `promote` with epoch CAS and `--expect-epoch`, and fencing of a stale owner on `flush` and `unmount`. `history list` and `history restore` are executed by the Python reference library.
**What does not work:** no ZeroFS/FUSE mounts, no snapshot creation, no HTTPS, no fleet tools. An ambiguous write that should be retried returns rc 5 instead of retrying.

17 laws are checked by Bend; 8 of them are meaningful, the other 9 restate definitions.

Full description, laws and hybrid limitations: [Bend 2 hybrid details](docs/bend-details.md).

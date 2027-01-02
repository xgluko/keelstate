**Rattle / AnTT model, not an implementation.** A working Keelstate 0.1.3 in Rattle is not feasible today: there is no prebuilt compiler, and the language cannot start processes and has no TLS or cryptography. This repository holds a machine-checked model of the protocol written in AnTT, Rattle's contract and proof layer.

- **Proved:** 39 universally quantified theorems (19 distinct properties) about owner CAS promotion and rollback, stale-writer fencing across arbitrary traces, unmount guards, prune and deferred-snapshot guards, and cadence budget limits.
- **Tested:** 8 scenario declarations.
- **What does not work:** no CLI, no S3 access, no ZeroFS mounts, no snapshots. 4 of 18 features are covered only as proved protocol cores; the rest are missing.

```bash
# from the repository root, with AnTT built from the Rattle sources
antt check --no-cache src
```

# Roadmap

## v0.1.2

### Point-in-time recovery (PITR)

Handover races [R-01 through R-04](known-issues.md#experimental-history-pitr)
are fixed in the v0.1.2 release, with regression coverage in
`tests/test_pitr_r01_r04_races.py` and `tests/test_m9_lock_invariants.py`.
PITR remains experimental, off by default, and restore-to-path only.

### Experimental ZFS over NBD

[ZFS over ZeroFS NBD](experimental/zfs-over-nbd.md) remains unsupported and
off by default. The Linux kernel NBD test in [PR #9](https://github.com/xgluko/keelstate/pull/9)
reported two separate results.

- **Mid-write crash — FAIL.** After ZeroFS was killed during a write, the pool
  reimported but the live dataset failed to mount. A scrub reported 496 errors.
  A clone of the pre-crash snapshot passed all 513 SHA-256 checks on both identities.
- **Writer fencing — PASS.** After promotion of the second identity, a write
  through the old writer's existing NBD connection returned `EIO`.

## Native object-store vdev: OpenZFS master + Delphix DOSE port

This research track has no target release. The proposed Linux proof of concept
would run a ZFS pool directly on object storage through a native virtual device
(vdev) and a userspace agent, bypassing NBD.

The [Delphix DOSE tree](https://github.com/pcd1193182/zfs/tree/aaef9ace99ced52ecd53a0592deb241def92bfae)
(`pcd1193182/zfs@aaef9ace`) is based on the OpenZFS 2.2.99 development snapshot
`5f1479d9`. A trial port onto [OpenZFS master at `767f518a`](https://github.com/openzfs/zfs/commit/767f518aa50b0499b0f0560cbbe03194620f8556)
found **117 conflict hunks in 37 files** in the kernel and shared headers alone.

### Format and durability risks

- **Uberblock layout.** DOSE stores metadata deltas where master stores RAIDZ
  expansion state (`ub_raidz_reflow_info`). The port needs a versioned layout
  and must reject unknown formats on import.
- **Synchronous writes.** On an object-only pool without a separate log device,
  DOSE skips the ZFS intent log (ZIL) commit. A successful `fsync` therefore
  does not establish remote durability. The prototype should wait for the
  relevant transaction group (TXG) to commit remotely before acknowledging it.

### Agent and effort

The kernel driver carries CDDL headers. The Rust agent's
[`deny.toml`](https://github.com/pcd1193182/zfs/blob/aaef9ace99ced52ecd53a0592deb241def92bfae/cmd/zfs_object_agent/deny.toml#L20-L23)
describes its private packages as unlicensed, while the repository has a
default CDDL notice. Until reuse rights are confirmed, the plan is to
implement an independent agent against the C interface.

Estimated effort to reach a single-writer Linux proof of concept is
**17–29 engineer-weeks** with an independent agent, or **12–21 engineer-weeks**
if reuse of the Rust agent is confirmed. Both estimates assume new pools
and exclude upstream review and time spent obtaining permission.

### Proposed tests

1. **MinIO first.** Create a pool in an isolated Linux VM, write and snapshot
   data, then verify checksums after a cold import. Interrupt uploads, stop
   the agent during TXG publication and crash the VM immediately after a
   successful `fsync`. Record acknowledgements outside the VM.
2. **Small R2 trial.** Repeat only after recovery yields a consistent TXG,
   preserves every acknowledged synchronous write and passes scrub. Measure
   sync latency, request counts and stored bytes, then verify cleanup.

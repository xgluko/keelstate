# Keelstate ZFS failover: invariants and failure model

Status: design contract for the distributed (shared-witness) mode. Single-host mode without a witness keeps the legacy local epoch files and is out of scope for the single-writer claims below.

## Invariants

- **I1 Single writer.** For one lease scope (a host group and its dataset set), at most one host has any group dataset mounted with `readonly=off` at any instant.
- **I2 Witness decides.** A dataset may become writable on host H only if, at that moment, the shared witness record grants the scope to H: phase `active` with H as owner and H's current `(epoch, lease_id)`, or phase `handover` with stage `transferred` to H for the matching transaction.
- **I3 One gate per pool host.** Every operation that can make a dataset writable (promote/mount, `readonly=off`) or receive into it (`zfs recv`) runs on the host that owns the pool, inside that pool's gate: an exclusive `flock` on the fixed path `/run/lock/keelstate-zfs/<pool>.lock`. The witness check (I2) and the provenance check happen under that lock, and the lock is held until the mutation finishes.
- **I4 No bypass.** When a witness is configured, the library refuses local promote, `DurablePlannedHandover`, and in-place restore promote, whatever the caller.
- **I5 Fencing precedes ownership change.** A lease is released, handed over or taken over only after every group dataset on the previous holder is verified unmounted and `readonly=on`, or the previous holder process/host is stopped.
- **I6 Group atomicity.** Group membership is fixed for a lease instance; release, handover and takeover act on every member. No partial handover.
- **I7 Provenance.** A replica is activated RW only if it exists, has no resume token, is unmounted and `readonly=on`, has `written == 0`, and its head snapshot GUID equals the witness `heads[dataset]`. Missing dataset or missing provenance fails closed.
- **I8 Self-fencing.** A holder that cannot renew fences itself on its own monotonic deadline (`TTL - safety_margin`), without cross-host wall clocks.

## Failure model

In scope:
- Process crash, restart, or crash between any two steps of handover/takeover; recovery resumes from durable intent plus witness.
- Holder frozen (SIGSTOP, VM pause, D-state) for longer than the TTL. Userspace self-fencing cannot run while frozen, so unplanned takeover requires either a fence hook that stops the holder (kill or power off, verified by the hook returning success) or explicit operator confirmation that the old holder is down. Cooperative fencing of the old owner over SSH is not accepted.
- Network partition between hosts or from the witness; witness unavailability (operations fail closed).
- Concurrent handover, takeover, activation, replication and release attempts, including stale retries and reused transfer ids.
- Clock skew between hosts (no cross-host wall-clock comparisons).

Out of scope:
- A malicious or buggy root user issuing raw `zfs` commands outside the library.
- Storage media corruption beyond ZFS checksums; witness (S3/R2) losing acknowledged writes or violating conditional-write semantics.
- Fence hooks that report success without actually stopping the holder.
- Rollback of acknowledged writes after an unplanned takeover (RPO is bounded by replication lag, not zero).
- Lock directory tampering, and hosts whose `/run/lock` is not shared by all Keelstate processes on that host (for example separate containers).

## Status
Multi-host mode is **experimental**. Supported mode: single node.

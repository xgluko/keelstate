# ZFS over NBD after a server crash

Experimental only. Keep the pool single-writer. A mounted kernel surviving loss of its block server is a different failure from losing the ZFS host or restarting after a clean export.

## What can disappear

In [the original kernel run](https://github.com/xgluko/keelstate/pull/9), a mid-write SIGKILL followed by reconnect, clear and reimport left an unreadable live dataset (EIO, 496 scrub errors, object `0x20a`). All 513 snapshot hashes survived. There was no per-request trace to associate a missing sector with that object.

* ZeroFS [2.3.7 transmission loop](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/nbd/server.rs#L387-L459) awaits requests in order per connection. [WRITE with FUA and FLUSH](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/nbd/handler.rs#L288-L402) wait for [client_fsync](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/fs/boot.rs#L295-L304). The [coordinator](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/fs/flush_coordinator.rs#L75-L165) holds a commit barrier, seals segments, gates manifest publication and awaits the database flush. A failed flush returns an error or the server exits. The Keelstate cost patch leaves this path intact. Never use Keelstate's `mirror` profile here. It sets `ignore_fsync=true`, bypassing this barrier.
* An ordinary WRITE can complete with volatile state. [SlateDB WAL is off](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/cli/server.rs#L587). A disk cache is no recovery journal. With [sync_writes](https://github.com/Barre/ZeroFS/blob/v2.3.7/zerofs/src/fs/write_coordinator.rs#L658-L671), each successful nonempty batch waits for the same flush before replying.
* Linux 6.8 [can requeue some requests](https://github.com/torvalds/linux/blob/v6.8/drivers/block/nbd.c#L439-L484), but [explicit disconnect](https://github.com/torvalds/linux/blob/v6.8/drivers/block/nbd.c#L2132-L2149) [fails pending requests](https://github.com/torvalds/linux/blob/v6.8/drivers/block/nbd.c#L902-L929). An unacknowledged write has ambiguous completion. Neither reconnect nor `-persist` journals completed requests. Use one connection, 4096-byte blocks, explicit attach after verifying ownership and export identity. Never automatically reconnect a stale writer.
* OpenZFS 2.2.2 [flushes the txg before publishing the uberblock](https://github.com/openzfs/zfs/blob/zfs-2.2.2/module/zfs/vdev_label.c#L1960-L2012), but [zio_flush](https://github.com/openzfs/zfs/blob/zfs-2.2.2/module/zfs/zio.c#L1572-L1577) allows failure without propagation or retry. A surviving kernel can keep references to completed writes which vanished before the barrier. Retrying outstanding I/O cannot reconstruct those blocks. This explains a plausible route to the old failure without assuming a successful FLUSH lied. Changing failmode alone cannot restore lost writes.

## Conservative experiment

```toml
[filesystem]
ignore_fsync = false
[lsm]
sync_writes = true
```

Use `failmode=wait` to suspend on catastrophic pool failure, `cachefile=none`, `ashift=12`, dataset `sync=standard` and enabled cache flushes. Wait can block callers indefinitely. The existing PoC now defaults to durable writes. Its `ZFS_NBD_SYNC_WRITES=false` control is for disposable comparisons only. It still kills after export.

Run the separate barrier test with Keelstate's cost-patched binary, FUSE with allow_other enabled and permission to run noninteractive sudo truncate. It creates private file-backed stores, skips the conditional PUT probe only in those local children, kills its own server after the last reply and reads from a new cache. It never uses a cloud bucket.

```sh
python3 experiments/zfs_nbd_barriers.py --zerofs /path/to/zerofs-patched --allow-sudo-truncate
python3 experiments/test_zfs_peer_log.py
```

On both local storage and an independent libnbd probe against R2, WRITE + FLUSH and WRITE FUA survived, while a following plain acknowledged 4 KiB write read back as zeros after SIGKILL. With synchronous writes the plain write survived too. The buffered case may survive a racing background flush. The local script isolates each barrier. On R2 the first probe used both in succession. A second trial omitted FUA and recovered the FLUSH block alone.

## Does a log mirror solve latency?

Ubuntu 6.8, OpenZFS 2.2.2 and kernel NBD on OVH. A second disposable 2 GiB ZeroFS export used the default buffered write path, with fsync enabled. The 256 MiB local log was a file on the VPS. Its peer was a 256 MiB file served by nbdkit on the other machine through a loopback SSH reverse forward. Neither device was verified power-loss-protected NVMe. The strict pool was also active. These are short serial bursts, including the first write, not a sustained rate or a takeover test.

| 4 KiB write + fsync, 50 samples each | Mean ms | Median ms | p95 ms |
|---|---:|---:|---:|
| Original run, no separate log | 1313 | 1173 | 2202 |
| Repeat, no separate log after removal | 778.691 | 670.812 | 1265.159 |
| Local file | 18.437 | 2.458 | 26.564 |
| Local + remote log mirror | 8.731 | 8.308 | 11.545 |
| Mirror with remote leaf offline | 24.470 | 1.169 | 1.470 |

The first local write took 627 ms. With both leaves online, remote completed writes rose from 40 to 141 and flushes from 8 to 59. With the remote leaf administratively offline, all 50 fsyncs succeeded while the counters stayed at 165 and 67. **A green fsync does not certify two copies.** Polling pool health after a partition leaves a race.

To reproduce on an isolated disposable pool, run `python3 experiments/zfs_slog_latency.py POOL/data` on a mounted child before and after adding a file log with `zpool add POOL log LOCAL_FILE`. Attach an unused equal-sized remote device with `zpool attach POOL LOCAL_FILE REMOTE_DEVICE`, wait for resilver and verify both leaves in `zpool status`. Compare remote block counters before and after. Only on scratch storage, offline the peer temporarily, repeat, online it, wait for resilver and sync before removing the log mirror. Export before detaching devices. File vdevs are test fixtures.

## Replication decision

## Round 2 control and SLOG findings (2027-01-01)

The kernel-NBD interruption campaign used Ubuntu 24.04, kernel 6.8.0-155,
OpenZFS 2.2.2 and the same mid-write cut. The partial trace was extended
with a plain local-file nbdkit export:

| Case | Repeats in evidence | Pool suspended/I/O fault | Permanent ZFS data/metadata errors after reconnect and clear |
|---|---:|---:|---:|
| Plain local-file nbdkit | 5 accumulated trials | 5/5 | I/O suspension and permanent live/metadata errors; 1 direct trial reported 8 data errors |
| ZeroFS `sync_writes=true` | 1 R2 trace | 1/1 | 1/1 permanent `<metadata>` class errors in the prior recovery trace |
| ZeroFS default with FUA | 2 accumulated traces | 2/2 | pool suspended; no successful acked-write readback in those traces |

The plain-file control does not prove which layer lies. It proves that a
kernel-NBD disconnect with a wait-mode ZFS pool can suspend and permanently
record I/O/data errors even when the backend is a normal local file. Restart
storage before reconnecting, then clear is the only usable recovery order;
the operation is not a clean rerun of the interrupted write. Export/import
does not add durability and must not be used as a consistency claim.

SLOG measurements were 200 x 4 KiB write+fsync operations where available:

| SLOG configuration | p50 ms | p95 ms | Disconnect behavior |
|---|---:|---:|---|
| DRBD 8.4 protocol C + `on-no-data-accessible=suspend-io` | 2.209 ms (connected repeat) | 2.489 ms | after peer loss, state was `WFConnection`/`Outdated`, local I/O stalled; suspend-io prevents hidden local-only ACKs |
| Plain mirror, peer online | 8.308 ms (50-sample repeat) | 11.545 ms | peer loss not preconditioned: fsync must be prohibited or fenced |
| Plain mirror, peer OFFLINE | 1.169 ms (50-sample repeat) | 1.470 ms | 50/50 fsync calls returned while both block counters remained unchanged, demonstrating the degraded ACK gap |
| NVMe/TCP leaf | not claimed | not claimed | no durable peer-fencing prototype was completed in this round |

The recommendation for experimental mode is epoch-fenced protocol C DRBD
only as a transport below the SLOG, with `suspend-io`, external fencing and
no Solo/fallback ACK. DRBD alone cannot certify a peer is durable after every
partition; it is therefore insufficient for RPO=0 unless the local and remote
write contract is independently fenced and the epoch authority is part of
promotion. For a replacement, an epoch-fenced synchronous peer WAL is the
safer design. It has peer RTT plus stable append as the critical path, RPO=0
only for ACKed prefixes, and RTO dominated by fencing, tail verification and
ZIL replay. Incremental send/receive can remain the low-complexity recovery
copy, but it does not close the live-SLOG ACK gap.

A SLOG contains ZIL records for synchronous operations awaiting txg commit. It does not replicate the main vdev or protect already retired records. Takeover requires the **same** durable data pool and an up-to-date log, fencing before import and successful ZIL replay. Never force import with a missing log to claim zero loss. RPO below refers to acknowledged synchronous operations under one host loss. RTO components are estimates, not measured guarantees.

| Approach | Critical path and RPO | Recovery and operational cost |
|---|---|---|
| Local SLOG | Local stable write. Loss of host can lose pending sync records | Reattach original log or stop. Low complexity |
| DRBD protocol C under one SLOG | Peer RTT and durable writes. Zero only with enforced peer durability and suspension on partition | Fence old primary, promote current replica, import and replay. Medium, kernel and quorum management |
| ZFS log mirror over NBD, NVMe/TCP or iSCSI | Peer latency when healthy. Degraded mode can ACK locally | Revoke stale initiator, prove freshness, import and replay. Medium. Same degraded risk for a whole-pool local/remote mirror, with all data crossing the link |
| Incremental send/receive via zrepl or syncoid | Local sync, RPO since last fully received snapshot including lag | Fence, select completed snapshot, mount. Low to medium. Useful independent recovery copy |
| Object-store WAL | Durable object and ordered commit evidence before ACK. Zero possible, object latency remains | Read verified suffix and replay. High implementation cost |
| Epoch-fenced synchronous peer WAL | Peer RTT plus stable append, no Solo ACK. Target zero | Fence, verify contiguous tail, replay before import. High implementation cost |
| ublk replicated device | Same contract as peer WAL, kernel/userspace transport alone adds no durability | Recover queues and replay journal, additional kernel and daemon lifecycle |

**Prototype the peer WAL for the entire NBD write stream first.** Reuse ZeroFS batching where possible. Its [native HA](https://github.com/Barre/ZeroFS/blob/v2.3.7/documentation/src/app/high-availability/page.mdx) has a RAM tail and allows Solo writes. Require a durable peer receipt and disable fallback for this mode. Keeping a synchronous log below every write also closes the volatile ordinary-WRITE window. A SLOG alone cannot do that.

1. Bind the volume GUID, writer identity and Keelstate epoch to each connection and mutation. A trusted controller advances authority using conditional ownership updates. Revoke old data and log access, drain outstanding operations and fence the old kernel before admitting a new owner. If any step cannot be verified, stop. An epoch in S3 alone cannot evict a kernel or revoke a target.
2. Order writes, zeroes and discards. Persist payloads and sequence numbers locally and remotely before ACK. FLUSH must cover the contiguous prior prefix, FUA its data. Suspend on lost peer, lease uncertainty, gaps, disk error or full journal. Never acknowledge on local success alone.
3. On promotion, cut the old epoch at the receiver, reconcile the last durable object-store checkpoint and replay the verified suffix before exposing the device. Retain records until that checkpoint is durable. Then import once and replay ZIL. Measure RTO from detection through verified application reads.

`experiments/zfs_peer_log.py` exercises only a trusted, single-volume receiver with SQLite FULL commits, global sequence numbers, exact duplicate detection, serialized epoch changes and replay into a scratch image. The test reopens the database, rejects a stale writer, gaps and conflicting retries, and checks overwrite order. It has no authority client, transport, source-side persistence, checksummed framing, pruning or live NBD integration. Never use this model to authorize promotion. A two-host power-cut and partition campaign is still required.

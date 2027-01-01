# Experimental: real ZFS over ZeroFS NBD

Status: experimental proof of concept, planned for v0.1.2. Not supported, off by default, and not part of any release.
See [kernel crash recovery and replicated log measurements](zfs-replication.md) before trying this experiment.


Keelstate stores data in ZeroFS, a log-structured filesystem on S3. The name "ZFS on S3" from the research phase refers to a ZFS-inspired ownership record, not to ZFS itself. This page records a test of whether **real ZFS** can run on top of Keelstate: ZeroFS exports block devices over NBD, and a `zpool` is created on one of them, with the data ending up in S3 (Cloudflare R2).

## Result

It works, with caveats. On 1 January 2027 a zpool was created on a ZeroFS 2.3.7 NBD export backed by the R2 test bucket `grail-canary` (prefix `zfs-nbd-poc-1798764883/`). Data, a snapshot and a takeover survived, and every SHA-256 check matched.

The caveat is the host. The test machine (the Grok Bot box) cannot load kernel modules:

- The running kernel is `6.12.115+`, but the installed modules belong to `6.12.123+deb13-rt-amd64`. `modprobe nbd` fails with "Module nbd not found", and `insmod` of that `nbd.ko` fails with "Invalid module format" (dmesg: "section size must match the kernel's built struct module size"). There are no `/dev/nbd*` devices.
- There is no ZFS kernel module and no `/dev/zfs`. There is no `/dev/kvm`, so a guest VM with its own kernel is not practical either.

So the test used userspace substitutes for both kernel pieces:

| Layer | Normal Linux host | What the box test used |
|---|---|---|
| Object storage | ZeroFS 2.3.7 on R2 | same |
| NBD export as a device | `nbd-client` → `/dev/nbdN` (kernel `nbd`) | `nbdfuse` (libnbd) → a regular file, used by ZFS as a file vdev |
| ZFS | OpenZFS kernel module (`zfsutils-linux`) | `zfs-fuse` 0.7.0 (userspace, old ZFS port) |

`zfs-fuse` is real ZFS code, but it is an old, unmaintained port. It is good enough to show that the pool format, datasets, snapshots and scrubs work on top of the NBD export. It says nothing about OpenZFS performance or features (newer pool features, `zfs send` compatibility with current OpenZFS, encryption).

## What was tested

1. Start ZeroFS with 9P and NBD Unix sockets on `s3://grail-canary/zfs-nbd-poc-<ts>/zs`.
2. Mount 9P with `zerofs mount --access root`, then `truncate -s 2G <mnt>/.nbd/zvol0`. The export showed up in `nbdinfo --list` with flush, FUA, trim and multi-connection support.
3. `nbdfuse` exposed the export as a 2 GiB file. `zpool create zpoc <file>` took about 4 s. `zfs create zpoc/data`.
4. Wrote 3 × 8 MiB random files and 200 small files, recorded SHA-256, took `zpoc/data@s1`, then changed one file and deleted one.
5. `zpool export`, detached nbdfuse, **SIGKILL** of ZeroFS, restarted ZeroFS, re-attached, `zpool import`.
6. Measured throughput and counted R2 requests with a local counting proxy between ZeroFS and R2.
7. Takeover: a second prefix `.../ks/` was a Keelstate dataset. `grailctl promote` on host A gave epoch 1. The Keelstate-generated `zerofs.toml` has no `[servers.nbd]` section, so the watchdog was paused and ZeroFS was restarted by hand with `[servers.nbd]` added. A pool `kspoc` was created, data written, exported. `grailctl promote` on host B gave epoch 2. B's ZeroFS was likewise restarted by hand with NBD, and the pool was imported on B.

## Measurements

All numbers are from this one run on the box, through nbdfuse and zfs-fuse. They are not OpenZFS or kernel-NBD numbers.

| Step | Time / throughput | R2 Class A | R2 Class B |
|---|---|---|---|
| Sequential write, 64 MiB, `dd conv=fsync` | 13.36 s, 5.0 MB/s | 56 | 116 |
| Sequential read, 64 MiB, cold (ZeroFS restarted, its disk cache cleared) | 4.54 s, 14.8 MB/s | 10 | 144 |
| Sequential read, 64 MiB, warm cache | 0.26 s, 261 MB/s | 0 | 0 |
| 50 × 4 KiB writes, each with fsync | 65.26 s total, about 1.3 s each | 345 | 988 |
| Idle, 30 s, pool imported | — | 19 | 100 |
| `zpool import` after restart with cold cache | 18.48 s | 214 | 286 |

Class counts include ZeroFS background work (manifest polls, compaction) that happened during each step. The idle row shows that background is not negligible. "Cold" read SHA-256 matched the written file.

Integrity:

- After SIGKILL and restart, the live dataset kept the post-snapshot changes (203 files listed; the changed file and the deleted file were as left). The clone of `zpoc/data@s1` matched all 203 SHA-256 sums recorded before the snapshot. `zpool scrub` reported no errors.
- Takeover: B imported `kspoc` at epoch 2, the payload SHA-256 matched (`cab175a4…9533a`), the snapshot `kspoc/data@e1` was present, and scrub reported no errors.
- Stale writer: after B's promote, A's ZeroFS logged `Fenced` from SlateDB. Its NBD socket stayed open, but new NBD clients were refused ("no export named zpool0", "Broken pipe"). A could not attach the device, so it could not write to the pool. B's data was unchanged afterwards.

Cleanup: 1181 objects under `zfs-nbd-poc-1798764883/` were deleted; a final listing showed 0 left.

## Limitations

- Not tested with kernel NBD or kernel OpenZFS. That needs a host whose kernel can load `nbd` and `zfs`.
- `grailctl promote` does not enable the ZeroFS NBD server. The takeover test added `[servers.nbd]` by hand and paused the watchdog. A supported mode needs Keelstate to write the NBD section, track the NBD client, and export the pool before a handover.
- ZFS assumes it is the only writer of its vdevs. Two hosts must never import the same pool read-write. Today only ZeroFS/Keelstate fencing prevents that, and only while the stale host cannot reach the NBD export. The pool should be exported before ownership moves, and imported only after the new epoch is confirmed.
- `zpool export` flushes, but a crash of the NBD client or ZeroFS between ZFS transaction groups relies on ZeroFS honouring FLUSH/FUA. The SIGKILL test passed once; it is not a crash-consistency study.
- File vdevs and zfs-fuse add overhead. Do not use these numbers for capacity planning.
- Small synchronous writes are expensive: about 1.3 s and about 7 Class A plus 20 Class B per 4 KiB fsync in this setup.

## What a production version needs

1. A host with loadable `nbd` and OpenZFS modules (for example a normal VM or VPS kernel, not this box).
2. Keelstate option to enable `[servers.nbd]` on the Unix socket, and to create the export file.
3. Lifecycle hooks: attach NBD and `zpool import` after promote; `zpool export` and detach before unmount or handover; refuse to import if this host is not the S3 owner.
4. Fencing check: confirm a stale host's NBD client gets errors and that ZFS on it suspends rather than writing elsewhere.
5. Repeat the measurements with kernel NBD and OpenZFS, including crash tests during writes.

## Reproducing

`experiments/zfs_nbd_poc.sh` runs the sequence above against a canary bucket. It reads credentials only from the environment and refuses any bucket other than the one named in `ZFS_NBD_BUCKET` when it is `grail-canary`. It deletes its prefix at the end.

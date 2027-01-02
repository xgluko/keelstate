# Keelstate 0.1.4 release checklist

Roadmap 0.1.4 item 3. Draft of 2 Jan 2027. Commits compared: Python `4cf6b52`, Rust `0c0c826`. See `parity-matrix-0.1.4.md`.

## Parity gate

- [ ] `python3 tests/test_daemon_parity_vectors.py` passes on the Python release candidate (20 vectors).
- [ ] A replayer in `keelstate-rs` replays every file in `tests/fixtures/daemon-parity/` (from the Python repo) against `keelstate watch-sync` and reports 0 DIFF on `calls[].op`, `dataset.paused_reason`, `dataset.known_epoch`, presence of `dataset.pitr_pending`, `volume.status`, `volume.epoch` and `snapshots`.
- [ ] Every other port that claims 0.1.4 (Blood, Rattle, Verus, MoonBit, Bend 2) replays the same vectors with 0 DIFF; otherwise it reports partial parity.
- [ ] The gate detects the known gap: on a Rust build without #59 the vector `ambiguous_promote_own_committed_with_evidence_adopted` must be DIFF.

## Parity matrix

- [ ] Every **fix** row of `parity-matrix-0.1.4.md` is closed in Rust or reclassified with a reason: wrapped CAS timeout (#53), transient marker (#55), resume reconciliation (#51), adopt own promote (#59), read-back retry (#57), sweeper quarantine (#54), Rust replayer.
- [ ] The matrix names the final release-candidate commits of both repos.

## Upgrade and rollback

- [ ] On a local S3 server, upgrade from the previous release `v0.1.3` to the release candidate and roll back, with and without PITR: read, verify and restore PITR snapshots, continue writing, and check fencing. CI runs `tests/test_upgrade_rollback.py` against both `v0.1.2` and `v0.1.3`.
- [ ] Existing S3-only configs without a backend setting still select S3/ZeroFS, with `ks_backend_guard` off.
- [ ] Changelog and upgrade guide describe every rollback caveat, including a pending operator resume ([Troubleshooting](troubleshooting.md#rollback-to-v013-from-a-later-version)) and datasets that use native ZFS.

Tested on 2 Jan 2027 between `v0.1.3` (`0d54303`) and Python `dd5a4f5`, using local rclone S3 and stock ZeroFS 2.3.7: five upgrade, rollback and installation tests passed, as did an additional check of SQLite and multi-file snapshots. Repeat on the final release candidate. See [Upgrade guide](examples.md#upgrading-from-v013-to-the-upcoming-014).

## Documentation and infographics

- [ ] Before tagging or publishing the release, recheck README and the shared README, documentation, dashboard and measured-results infographics, Rust vs Python and Blood vs Rust comparisons, known issues, and release notes.
- [ ] In each released repository, commit `docs/release-review/<version>.json` with every item marked `updated` or `rechecked-unchanged`, the versions of the measurements, and current SHA-256 hashes. See [Documentation review](release-review/README.md).
- [ ] `python3 scripts/check_release_docs.py release v0.1.4` passes for the exact release version in each released repository. No tag or release before this check passes.

## Release rules

- [ ] Python and Rust ship 0.1.4 together with the same feature set.
- [ ] Storage format unchanged; owner.json CAS epoch fencing, PITR ring fencing and fail-closed checks unchanged.
- [ ] Canary TXG 1 retention constraint (roadmap item 6) holds.
- [ ] Native OpenZFS backend: PR #60 merged as `1e1f4fb`; it is opt-in and currently Python-only. It is not part of 0.1.4 unless Rust has the same backend, or it is behind a clearly marked experimental flag in both.
- [ ] No release or tag before all boxes above are checked.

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

## Release rules

- [ ] Python and Rust ship 0.1.4 together with the same feature set.
- [ ] Storage format unchanged; owner.json CAS epoch fencing, PITR ring fencing and fail-closed checks unchanged.
- [ ] Canary TXG 1 retention constraint (roadmap item 6) holds.
- [ ] Native OpenZFS backend: PR #60 was open on 2 Jan 2027. If it lands, it is opt-in and Python-only, so it is not part of 0.1.4 unless Rust has the same backend, or it is behind a clearly marked experimental flag in both.
- [ ] No release or tag before all boxes above are checked.

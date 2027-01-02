# Contributing to Keelstate

Thanks for helping improve Keelstate. Please follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Before you start

- Search existing [issues](https://github.com/xgluko/keelstate/issues) and open one to describe a bug or propose a feature. For larger changes, discuss the approach first.
- Use [Discussions](https://github.com/xgluko/keelstate/discussions) for questions.
- Report security vulnerabilities privately as described in [SECURITY.md](SECURITY.md).
- Never include credentials, encryption passwords, or private data in issues, logs, or commits.

## Making a change

1. Fork the repository and create a branch from `main`.
2. On Linux x86-64, with `/dev/fuse`, Python 3.11+, and a recent `rclone`, install the dependencies:

   ```bash
   python3 -m pip install "cryptography>=51.0.1"
   scripts/install-keelstate.sh
   ```

3. Keep the change focused and update the documentation when behavior changes.
4. Run the local demo and any relevant tests:

   ```bash
   demo/takeover-failback-demo.sh --fast
   ```

   The full set of checks is in [.github/workflows/ci.yml](.github/workflows/ci.yml).

   Compatibility and experimental integration tests use a local S3 server and
   require stock ZeroFS at ./bin/zerofs:

   ```bash
   git fetch --no-tags --depth=1 origin 1ed285d6bc3b289056a6d6ee603afea566d22612
   python3 tests/test_upgrade_rollback.py
   python3 experiments/test_cost2_pagination.py
   python3 experiments/test_wan_profiles.py
   ```

   The upgrade test checks datasets created by pinned v0.1.2 and by the current
   checkout, with and without PITR, including fencing, crash recovery, and
   snapshot restoration. The cost experiments run their stock checks when
   `bin/zerofs-patched` is absent and explicitly report skipped patched checks.
   Pass `--require-patched` to require the full comparison.
   The WAN test builds its proxy automatically if `bin/wan-s3-proxy` is absent
   (requires Go 1.24+). These experimental tests save JSON reports only when
   given `--report PATH`, leaving the recorded reports in the repository unchanged.
5. Open a pull request against `main`, describe what changed and how you tested it, and make sure CI passes.

## Preparing a release

Before every release, human contributors and automated agents must recheck documentation and infographics and commit a completed review record for that exact version. Follow [the documentation review procedure](docs/release-review/README.md). Update documentation when a change affects behavior, and run `python3 scripts/check_release_docs.py ci`. Ordinary pull requests do not need a release review record.

## License

By contributing, you agree that your contributions to Keelstate's own code are licensed under the [MIT License](LICENSE). Changes to the optional ZeroFS patch in `patches/` remain under AGPL-3.0. See [NOTICE](NOTICE).

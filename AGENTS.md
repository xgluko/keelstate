# Instructions for coding agents

Read [CONTRIBUTING.md](CONTRIBUTING.md). Keep changes focused and add tests. Never commit credentials or private data.

When a change affects user-visible behavior, update the affected documentation and infographics. The README is shared across Keelstate implementations; its source is [docs/shared-readme in xgluko/keelstate](https://github.com/xgluko/keelstate/tree/main/docs/shared-readme).

## Every release

Before every release, recheck and, where needed, update the README and shared README, documentation, desktop and mobile infographics, cross-implementation comparisons, known issues, and release notes. Record each item as `updated` or `rechecked-unchanged` in `docs/release-review/<version>.json`, including measurement versions and infographic hashes. Do not tag or publish a release unless `python3 scripts/check_release_docs.py release <version>` passes. See [the full procedure](docs/release-review/README.md).

Ordinary changes must pass `python3 scripts/check_release_docs.py ci`; they do not require a release sign-off.

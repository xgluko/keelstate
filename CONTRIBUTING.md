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
5. Open a pull request against `main`, describe what changed and how you tested it, and make sure CI passes.

## License

By contributing, you agree that your contributions to Keelstate's own code are licensed under the [MIT License](LICENSE). Changes to the optional ZeroFS patch in `patches/` remain under AGPL-3.0. See [NOTICE](NOTICE).

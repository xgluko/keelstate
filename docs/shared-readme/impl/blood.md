**Blood implementation, experimental pre-release (`0.1.3-dev`, Blood v0.0.30).** **Partial port: it does not implement all of v0.1.3.**

> **Pre-alpha language and unaudited cryptography/TLS.** Blood's `std.crypto` and `tls` packages are unaudited. Do not point it at production data or live HTTPS endpoints.

```bash
sudo apt-get install clang sqlite3 python3
git clone https://github.com/xgluko/keelstate-blood.git && cd keelstate-blood
blood build -o bin/keelstate
./bin/keelstate --help
```

**What works:** `cadence` and `history list/show/snapshot/restore/prune` (2 of 18 features).
**What is partial (12):** `preflight`, `promote`, `status`, `flush`, `unmount`, `usage`, `sweep-orphans` (`--apply` fails closed), `provision-password`, `pitr-check`, `pitr-reset-storage`, `verify`/`inspect`, and the fleet tools. Promote, flush and unmount do not mount, flush or unmount a live ZeroFS volume.
**What is missing (4):** `reconcile`, `sqlite-lane`, `bot-ws`, and the `keelstate-history` wrapper.

**Compared with [Rust](https://github.com/xgluko/keelstate-rs):** faster startup (0.62 ms vs 1.70 ms) and `history list` (1.78 ms vs 7.36 ms), lower peak memory (15.8 MiB vs 22.6 MiB) and a smaller stripped binary (1.67 MiB vs 13.0 MiB). Rust restores snapshots faster (111 ms vs 242 ms), covers the full v0.1.3 surface (18/18 working features vs 2/18 plus 12 partial in Blood) and uses audited cryptography and TLS (see [Comparison: Blood vs Rust](#comparison-blood-vs-rust)). Full comparison and parity matrix: [Blood edition details]({{SELF}}docs/blood-details.md).

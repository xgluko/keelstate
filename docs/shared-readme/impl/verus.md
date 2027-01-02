**Rust + Verus implementation.** The Rust edition with a formally verified safety-critical core (`crates/keelstate-verified`). Local branch, not published as a release. The crate version still reads 0.1.0, while the feature set matches Rust v0.1.3.

```bash
sudo apt-get install build-essential pkg-config python3 openssl libzstd1 libargon2-1
cargo build --locked --workspace --release
verus --crate-type=lib crates/keelstate-verified/src/lib.rs --time   # 69 verified, 0 errors
cargo test --locked --workspace                                      # 222/222 passed
```

Verus proves 19 distinct safety properties of the decision functions the runtime calls: epoch CAS promotion and rollback, flush leases, PITR ring fencing and handover, prune guards, orphan-sweeper guards and Class A budget limits. Proofs do not cover I/O, JSON/XML parsing or the S3 service itself.

**Advantage over Python:** same as the Rust edition, startup and local commands several times faster (see [Speed: Rust vs Python](#speed-rust-vs-python)), plus machine-checked safety properties.

**Known gaps vs Python:** the same as the Rust edition for abbreviated flags and JSON integers above 64 bits. `flush` accepts `--skip-owner-update` and inline `--pitr-*` flags.

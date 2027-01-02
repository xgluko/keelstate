**Rust implementation, released as v0.1.3** alongside the [Python reference](https://github.com/xgluko/keelstate). Experimental: try it on copies of your data first.

```bash
sudo apt-get install build-essential pkg-config python3 openssl libzstd1 libargon2-1
git clone https://github.com/xgluko/keelstate-rs.git && cd keelstate-rs
cargo build --locked --workspace --release
./target/release/keelstate --help
```

Usage matches Python: `keelstate preflight|promote|flush|unmount --config keelstate.json --dataset my-agent --json`. Fleet tools are built into the binary, for example `keelstate watch-sync --manifest fleet.json --mode once` and `keelstate healthcheck --manifest-file fleet.json`.

**Advantage over Python:** startup 19.2×–37.4× faster, local commands 8.5×–32.0× faster, S3/PITR commands 1.7×–2.5× faster, 1.7×–6.6× less peak memory (see [Speed: Rust vs Python](#speed-rust-vs-python)). Two self-contained binaries, no Python runtime needed.

**Known gaps vs Python:** experimental `promote` lease/hook flags (`--fencing-poll-secs`, `--lease-ttl-secs`, `--takeover-hook`, `--takeover-hook-timeout-secs`) are not exposed; abbreviated flags such as `--p` are not accepted; JSON integers above 64 bits are not preserved. Build, test and differential-test instructions: [Rust edition details]({{SELF}}docs/rust-details.md).

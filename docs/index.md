# Keelstate

<p align="center">
  <img src="assets/logo-512.png" alt="Keelstate logo" width="160">
</p>

**Durable, encrypted state for AI agents, with one fenced writer and verified takeover in seconds.**

Keelstate keeps AI agent workspaces — files, SQLite databases, and git trees — replicated into encrypted [ZeroFS](https://github.com/Barre/ZeroFS) / SlateDB volumes on S3-compatible object storage (such as Cloudflare R2), with single-writer epoch fencing enforced by S3 conditional writes (`If-None-Match` / `If-Match`) and no separate lock service.

## Key Capabilities

- **Single-writer epoch fencing in S3:** Ownership lives in `owner.json` updated via atomic conditional writes. Stale writers are fenced automatically without etcd, Consul, or ZooKeeper.
- **Verified takeover in seconds:** 6.3 s to writable ready state, 18.6 s with full SHA-256 verification of 2,143 files and SQLite integrity checks.
- **Encrypted at rest:** Per-dataset encryption keys derived via HMAC-SHA256; secrets never appear in JSON stdout or logs.
- **R2 free-tier friendly:** Idle volumes unmount automatically. A 35-dataset fleet stays within Cloudflare R2's free tier ($0/month projected).
- **Point-in-Time Recovery (PITR):** CAS-fenced Uberblock ring + AES-256-GCM encrypted `.kpack` snapshots.

## Quickstart

```bash
git clone https://github.com/xgluko/keelstate.git
cd keelstate
./scripts/install-keelstate.sh
./demo/takeover-failback-demo.sh --fast
```

## Documentation Map

- **[Architecture](architecture.md)** — Components, S3 epoch fencing protocol, encryption, and ZeroFS/SlateDB layout.
- **[Fleet Mode](fleet-mode.md)** — Running copy-only replication across dozens of agent workspaces with budget guards.
- **[Failover Runbook](failover-runbook.md)** — Step-by-step standby takeover, verification, and failback procedures.
- **[Benchmarks & Cost Model](benchmarks.md)** — Live Cloudflare R2 Class A/B request counts and monthly cost projections.
- **[Comparison](comparison.md)** — How Keelstate compares to backup tools, SQLite replicators, and managed agent state platforms.
- **[Known Issues](known-issues.md)** — Current limitations and v0.1.1 caveats.

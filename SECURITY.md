# Security

## Reporting a vulnerability

Please report security issues privately through GitHub Security Advisories for [xgluko/keelstate](https://github.com/xgluko/keelstate/security/advisories/new) instead of opening a public issue. Include the version or commit, steps to reproduce, and the impact. We aim to acknowledge reports within 7 days.

## What Keelstate protects

- **Confidentiality at rest in the bucket.** ZeroFS encrypts data before uploading it. The encryption key derives from the per-dataset password (`ZEROFS_PASSWORD`). Anyone who has both the bucket credentials and the password can read the data.
- **Single-writer integrity.** The epoch protocol uses conditional writes so that only the current owner can publish. A stale writer is refused on flush (`rc=4`, or `rc=6` in some cases; both mean fenced).
- **Durability of acknowledged flushes.** `keelstate flush` returns success only after ZeroFS has flushed to the bucket and ownership is confirmed.

## What it does not protect

- A host that holds valid credentials is trusted. Keelstate does not defend against a malicious owner.
- Fencing stops stale writes from being published; it does not stop processes on the old host, and a stale idle mount can serve cached reads until its next manifest poll (up to about 30 s with `--cost-tuning`, measured 25.0–25.4 s; about 5 s on stock ZeroFS).
- Data in local agent folders is outside the encrypted volume in replication mode.
- Metadata under `<prefix>/_grail_meta/` is stored unencrypted in the bucket: `owner.json` holds the dataset name, `host_id`, epoch and a salted password verifier, and usage snapshots may be stored there too. New mounts write a tagged PBKDF2-HMAC-SHA256 verifier (600,000 iterations). For legacy HMAC-SHA256 records, promotion and mount reuse verify the password through a read-only ZeroFS open before upgrading the verifier. This requires extra storage requests during migration. Older clients may perform a read-only password check and write a legacy verifier again. Upgrade all writers and use a high-entropy random `ZEROFS_PASSWORD` (for example 24 or more random characters, no `$`).

## Secret handling

- Credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `ZEROFS_PASSWORD`) are read from the environment, from `GRAIL_BUNDLE`, from `GRAIL_BUNDLE` (format `ACCESS_KEY_ID:SECRET_ACCESS_KEY:MASTER_KEY`, which derives per-dataset passwords; the `GRAIL_` prefix is kept from the development codename), or resolved from `pass://` references through an optional Proton Pass wrapper.
- Secret-bearing ZeroFS configuration is written with mode `0600` to the runtime directory (`/dev/shm` tmpfs by default, or `/tmp` if `/dev/shm` is unavailable) and removed on a clean unmount.
- Commands do not print secret values. `keelstate provision-password` (optional Proton Pass helper) verifies a stored password by comparing hashes.
- Use bucket-scoped credentials with access only to the buckets Keelstate uses.

## Recommendations for operators

- Keep buckets private; do not enable public bucket URLs.
- Use a separate bucket or prefix for drills and tests.
- Rotate credentials if a host is compromised, and change the dataset password only with a planned migration.
- Scan your repository, for example with gitleaks or trufflehog, before publishing forks or configuration, to make sure no credentials were committed.

## Supported versions

| Version | Supported |
|---|---|
| 0.1.x | yes |

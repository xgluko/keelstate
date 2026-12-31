# Examples

| File | Purpose |
|---|---|
| `primary-config.json` | Config for the primary host |
| `standby-config.json` | Config for a standby host (same bucket and prefix, different `host_id`) |
| `env.example` | Environment variables and optional secret-manager references |
| `local-minio.sh` | Run the demo against a local MinIO server |

The takeover/failback flow itself is in [`demo/takeover-failback-demo.sh`](../demo/takeover-failback-demo.sh).

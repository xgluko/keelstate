# Demo: takeover and failback

`takeover-failback-demo.sh` runs a short, narrated failover on one machine:

1. `host-a` promotes dataset `demo-bot` and writes a file.
2. `host-a` flushes to S3.
3. `host-b` takes over; the epoch advances and `host-b` reads `host-a`'s file.
4. `host-a` comes back and tries to write; its flush is rejected as fenced (`rc=4`, or `rc=6` if its watchdog already stopped ZeroFS) and the stale write is not published.
5. `host-b` writes, flushes and unmounts.
6. `host-a` takes the dataset back and sees `host-b`'s write.

Prerequisites: `/dev/fuse`, ZeroFS (installed by `scripts/install-keelstate.sh`, or set `ZEROFS_BIN`), and `rclone` for the default local S3 server. By default it starts a local S3 server with `rclone serve s3`. To use MinIO or an R2 canary bucket, set `DEMO_S3_ENDPOINT`, `DEMO_S3_BUCKET`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Use a dedicated bucket or prefix for demos.

```bash
demo/takeover-failback-demo.sh          # narrated, with short pauses
demo/takeover-failback-demo.sh --fast   # no pauses
```

## Recording

With [asciinema](https://asciinema.org):

```bash
asciinema rec -c "demo/takeover-failback-demo.sh" demo/takeover-failback.cast
# optional GIF: agg demo/takeover-failback.cast demo/takeover-failback.gif
```

`render-gif.py` renders a GIF from a `script` typescript without asciinema or ffmpeg (needs Python Pillow only):

```bash
script -q -c "demo/takeover-failback-demo.sh" demo/demo.typescript
demo/render-gif.py demo/demo.typescript demo/takeover-failback.gif
```

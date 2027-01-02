**Python implementation (reference), released as v0.1.3.** Status: working system that runs a 38-dataset fleet, not a finished product.

Try a takeover and failback on your own machine, with a local S3 server and no cloud account:

```bash
git clone https://github.com/xgluko/keelstate.git && cd keelstate
export PATH="$HOME/.local/bin:$HOME/bin:$PATH"
export TMPDIR=/tmp
scripts/install-keelstate.sh
demo/takeover-failback-demo.sh --fast
```

Needs Linux x86-64, `/dev/fuse`, `fusermount3`, Python 3.11+ and `rclone`. Connecting a real bucket, fleet mode and the demo are described in [reference details]({{PY}}docs/readme-details.md#quick-start).

All features listed below are implemented. The optional patched ZeroFS build is not included in releases.

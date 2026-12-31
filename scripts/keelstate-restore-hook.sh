#!/usr/bin/env bash
# keelstate-restore-hook.sh — Idempotent post-update / autostart hook for Keelstate.
# Compatible with <RESTORE_SCRIPT> (step pattern: --check and apply modes).
# Runs `grailctl reconcile --autostart --json` ONLY when config exists; NEVER steals foreign volumes.
#
# To wire into <RESTORE_SCRIPT> (do NOT auto-edit shared startup files without approval):
#   step "grail volumes" "./scripts/keelstate-restore-hook.sh --check" "./scripts/keelstate-restore-hook.sh"
set -euo pipefail

GRAILCTL="${GRAILCTL_BIN:-$(dirname "$(readlink -f "$0")")/../bin/grailctl}"
GRAIL_CFG="${GRAIL_CONFIG:-${XDG_CONFIG_HOME:-$HOME/.config}/keelstate/config.json}"
GRAIL_R2_CFG="${GRAIL_R2_CONFIG:-${XDG_CONFIG_HOME:-$HOME/.config}/keelstate/r2-config.json}"
MODE="apply"
if [[ "${1:-}" == "--check" ]]; then
  MODE="check"
fi

if [[ ! -x "$GRAILCTL" ]]; then
  echo "[keelstate-restore-hook] grailctl not executable at $GRAILCTL" >&2
  exit 1
fi

if [[ ! -f "$GRAIL_CFG" ]]; then
  # No rollout config staged yet -> safe no-op
  echo "[keelstate-restore-hook] no config at $GRAIL_CFG (skip)" >&2
  exit 0
fi

export PATH="$HOME/.local/bin:$PATH"

if [[ "$MODE" == "check" ]]; then
  # Check mode: verify no desired_mounted local volumes are crashed/missing watchdog (read-only)
  python3 - "$GRAIL_CFG" <<'PY'
import json, os, sys
cfg = json.load(open(sys.argv[1]))
rdir = cfg.get("registry_dir", "")
wroot = os.path.join(rdir, "workspaces")
if not os.path.isdir(wroot):
    sys.exit(0)
sys.path.insert(0, os.path.join(os.path.dirname(os.environ.get("GRAILCTL_BIN", "./bin/grailctl")), "..", "lib"))
import bot_ws_lib as lib
for name in os.listdir(wroot):
    st = lib.read_json_safe(os.path.join(wroot, name, "state.json")) or {}
    if st.get("desired_mounted"):
        ok = (
            lib.pid_matches(st.get("srv_pid"), st.get("srv_starttime"))
            and lib.pid_matches(st.get("watchdog_pid"), st.get("watchdog_starttime"))
            and lib.is_fuse_mounted(st.get("mnt", ""), expected_mount_id=st.get("mount_id"))
        )
        if not ok:
            sys.exit(1)
sys.exit(0)
PY
  exit $?
fi

# Apply mode: bounded timeout, never steals foreign volumes (reconcile --autostart checks S3 owner == host_id)
timeout 90 "$GRAILCTL" reconcile --config "$GRAIL_CFG" --r2-config "$GRAIL_R2_CFG" --autostart --json

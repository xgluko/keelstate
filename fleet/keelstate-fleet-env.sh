# keelstate-fleet-env.sh — shared, configurable defaults for the Keelstate fleet tools.
# Source this file from the fleet shell scripts. Every value can be overridden from the environment.
# Nothing here refers to a specific machine, account, or secret store.

KEELSTATE_FLEET_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KEELSTATE_ROOT="$(dirname "$KEELSTATE_FLEET_DIR")"

KEELSTATE_CONFIG_DIR="${KEELSTATE_CONFIG_DIR:-${XDG_CONFIG_HOME:-$HOME/.config}/keelstate}"
KEELSTATE_STATE_DIR="${KEELSTATE_STATE_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/keelstate}"

KEELSTATE_CONFIG="${KEELSTATE_CONFIG:-$KEELSTATE_CONFIG_DIR/config.json}"
KEELSTATE_MANIFEST="${KEELSTATE_MANIFEST:-$KEELSTATE_CONFIG_DIR/manifest.json}"
KEELSTATE_IMPORT_DIR="${KEELSTATE_IMPORT_DIR:-$KEELSTATE_STATE_DIR/standby-imports}"

if [[ -z "${KEELSTATE_CTL:-}" ]]; then
  if [[ -x "$KEELSTATE_ROOT/bin/keelstate" ]]; then
    KEELSTATE_CTL="$KEELSTATE_ROOT/bin/keelstate"
  elif command -v keelstate >/dev/null 2>&1; then
    KEELSTATE_CTL="$(command -v keelstate)"
  else
    KEELSTATE_CTL="$KEELSTATE_ROOT/bin/keelstate"
  fi
fi

# Expand a leading ~/ so a quoted "~/..." override resolves like keelstate_paths.py does.
for _ks_var in KEELSTATE_CONFIG_DIR KEELSTATE_STATE_DIR KEELSTATE_CONFIG KEELSTATE_MANIFEST KEELSTATE_IMPORT_DIR; do
  _ks_value="${!_ks_var}"
  case "$_ks_value" in
    "~") printf -v "$_ks_var" '%s' "$HOME" ;;
    "~/"*) printf -v "$_ks_var" '%s/%s' "$HOME" "${_ks_value#??}" ;;
  esac
done
unset _ks_var _ks_value

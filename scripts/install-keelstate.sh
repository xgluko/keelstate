#!/usr/bin/env bash
# install-keelstate.sh — Idempotent, rootless-capable installer for the Keelstate engine.
# Works on a fresh Grok box or Hermes WSL2 without sudo.
# Fetches pinned ZeroFS v2.3.7 with SHA-256 verification and installs all engine files.
set -euo pipefail

ZEROFS_VERSION="2.3.7"
ZEROFS_COMMIT="e7483c87677376864260f6b9c9b3af235a3e7026"
ZEROFS_TARBALL="zerofs-pgo-multiplatform.tar.gz"
ZEROFS_URL="https://github.com/Barre/ZeroFS/releases/download/v${ZEROFS_VERSION}/${ZEROFS_TARBALL}"
ZEROFS_TARBALL_SHA256="8efa26f7abee82e5b720e57ef9c307d0f745a22cd0d81a6d3bbc095db56707c8"
ZEROFS_BIN_SHA256="4dc30fa42b8577398f0524e395a15632e7457e4b6d5318fabd7ddc0a2bcc414f"

PREFIX="${GRAIL_PREFIX:-$HOME/.local/share/keelstate}"
BIN_LINK_DIR="${GRAIL_BIN_DIR:-$HOME/.local/bin}"
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOCAL_ZEROFS=""
PATCHED_ZEROFS=""
PATCHED_ZEROFS_SHA256=""
BUILD_PATCHED_ZEROFS=0
SKIP_DOWNLOAD=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --prefix) PREFIX="$2"; shift 2 ;;
    --bin-dir) BIN_LINK_DIR="$2"; shift 2 ;;
    --source-dir) SRC_DIR="$2"; shift 2 ;;
    --local-zerofs) LOCAL_ZEROFS="$2"; shift 2 ;;
    --patched-zerofs) PATCHED_ZEROFS="$2"; shift 2 ;;
    --patched-zerofs-sha256) PATCHED_ZEROFS_SHA256="$2"; shift 2 ;;
    --build-patched-zerofs) BUILD_PATCHED_ZEROFS=1; shift ;;
    --skip-download) SKIP_DOWNLOAD=1; shift ;;
    -h|--help)
      echo "Usage: $0 [--prefix DIR] [--bin-dir DIR] [--source-dir DIR] [--local-zerofs PATH] [--patched-zerofs PATH] [--patched-zerofs-sha256 SHA] [--build-patched-zerofs] [--skip-download]"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

echo "[install-keelstate] prefix=$PREFIX bin_dir=$BIN_LINK_DIR"
mkdir -p "$PREFIX/bin" "$PREFIX/lib" "$PREFIX/scripts" "$BIN_LINK_DIR"

# 1. Install Python engine files (idempotent atomic copy)
# Libraries first: bin/grailctl is a launcher for lib/grailctl_cli.py, so the implementation
# must be in place before the launcher replaces a previous version.
for f in "$SRC_DIR"/lib/*.py; do
  install -m 644 "$f" "$PREFIX/lib/$(basename "$f")"
done
# ZFS backend modules and data files (lib/backends) and the zfs-migrate implementation (tools/ks_migrate).
mkdir -p "$PREFIX/lib/backends" "$PREFIX/tools/ks_migrate"
for f in "$SRC_DIR"/lib/backends/*.py "$SRC_DIR"/lib/backends/*.json; do
  [[ -f "$f" ]] && install -m 644 "$f" "$PREFIX/lib/backends/$(basename "$f")"
done
for f in "$SRC_DIR"/tools/ks_migrate/*.py; do
  [[ -f "$f" ]] && install -m 644 "$f" "$PREFIX/tools/ks_migrate/$(basename "$f")"
done
for f in bin/grailctl bin/keelstate bin/bot-ws; do
  install -m 755 "$SRC_DIR/$f" "$PREFIX/$f"
done
if [[ -f "$SRC_DIR/scripts/keelstate-restore-hook.sh" ]]; then
  install -m 755 "$SRC_DIR/scripts/keelstate-restore-hook.sh" "$PREFIX/scripts/keelstate-restore-hook.sh"
fi

# 2. Install pinned ZeroFS v2.3.7 with strict SHA-256 verification
DEST_ZEROFS="$PREFIX/bin/zerofs"
verify_bin_sha() {
  local p="$1"
  [[ -x "$p" ]] && [[ "$(sha256sum "$p" | awk '{print $1}')" == "$ZEROFS_BIN_SHA256" ]]
}

if [[ -n "$PATCHED_ZEROFS" ]]; then
  if [[ ! -x "$PATCHED_ZEROFS" ]]; then
    echo "[install-keelstate] ERROR: --patched-zerofs is not executable: $PATCHED_ZEROFS" >&2
    exit 1
  fi
  if [[ -n "$PATCHED_ZEROFS_SHA256" ]]; then
    GOT_PSHA="$(sha256sum "$PATCHED_ZEROFS" | awk '{print $1}')"
    if [[ "$GOT_PSHA" != "$PATCHED_ZEROFS_SHA256" ]]; then
      echo "[install-keelstate] ERROR: --patched-zerofs SHA-256 mismatch: got $GOT_PSHA expected $PATCHED_ZEROFS_SHA256" >&2
      exit 1
    fi
  fi
  if ! "$PATCHED_ZEROFS" --version 2>&1 | grep -Eq "^zerofs ${ZEROFS_VERSION}(\\b|$)"; then
    echo "[install-keelstate] ERROR: --patched-zerofs version mismatch (expected $ZEROFS_VERSION)" >&2
    exit 1
  fi
  install -m 755 "$PATCHED_ZEROFS" "$DEST_ZEROFS"
  echo "[install-keelstate] installed opt-in patched zerofs v${ZEROFS_VERSION} from --patched-zerofs"
elif [[ "$BUILD_PATCHED_ZEROFS" -eq 1 ]]; then
  PATCH_FILE="$SRC_DIR/patches/zerofs-v${ZEROFS_VERSION}-keelstate-cost-knobs.patch"
  if [[ ! -f "$PATCH_FILE" ]]; then
    echo "[install-keelstate] ERROR: patch file missing: $PATCH_FILE" >&2
    exit 1
  fi
  BUILD_DIR="$(mktemp -d /var/tmp/grail-zerofs-build.XXXXXX)"
  chmod 700 "$BUILD_DIR"
  trap 'rm -rf "$BUILD_DIR"' EXIT
  echo "[install-keelstate] cloning ZeroFS v${ZEROFS_VERSION} (pinned ${ZEROFS_COMMIT}) and applying $PATCH_FILE..."
  git clone --depth 1 --branch "v${ZEROFS_VERSION}" https://github.com/Barre/ZeroFS.git "$BUILD_DIR/ZeroFS"
  GOT_COMMIT="$(git -C "$BUILD_DIR/ZeroFS" rev-parse HEAD)"
  if [[ "$GOT_COMMIT" != "$ZEROFS_COMMIT" ]]; then
    echo "[install-keelstate] ERROR: upstream commit mismatch: got $GOT_COMMIT expected $ZEROFS_COMMIT" >&2
    exit 1
  fi
  git -C "$BUILD_DIR/ZeroFS" apply "$PATCH_FILE"
  (cd "$BUILD_DIR/ZeroFS/zerofs" && CARGO_TARGET_DIR="$BUILD_DIR/target" nice -n 15 cargo build --locked --profile ci --no-default-features --bin zerofs -j 2)
  install -m 755 "$BUILD_DIR/target/ci/zerofs" "$DEST_ZEROFS"
  echo "[install-keelstate] built and installed opt-in patched zerofs v${ZEROFS_VERSION}"
elif verify_bin_sha "$DEST_ZEROFS"; then
  echo "[install-keelstate] zerofs v${ZEROFS_VERSION} already installed and verified"
elif [[ -n "$LOCAL_ZEROFS" ]]; then
  if ! verify_bin_sha "$LOCAL_ZEROFS"; then
    echo "[install-keelstate] ERROR: --local-zerofs SHA-256 mismatch (expected $ZEROFS_BIN_SHA256)" >&2
    exit 1
  fi
  install -m 755 "$LOCAL_ZEROFS" "$DEST_ZEROFS"
  echo "[install-keelstate] installed verified zerofs from --local-zerofs"
elif [[ -x "$SRC_DIR/bin/zerofs" ]] && verify_bin_sha "$SRC_DIR/bin/zerofs"; then
  install -m 755 "$SRC_DIR/bin/zerofs" "$DEST_ZEROFS"
  echo "[install-keelstate] installed verified zerofs from source-dir"
elif [[ "$SKIP_DOWNLOAD" -eq 1 ]]; then
  echo "[install-keelstate] ERROR: zerofs binary not found and --skip-download set" >&2
  exit 1
else
  TMPD="$(mktemp -d)"
  trap 'rm -rf "$TMPD"' EXIT
  echo "[install-keelstate] downloading ZeroFS v${ZEROFS_VERSION} from GitHub Releases..."
  curl -fsSL --retry 3 --max-time 120 "$ZEROFS_URL" -o "$TMPD/$ZEROFS_TARBALL"
  GOT_TAR_SHA="$(sha256sum "$TMPD/$ZEROFS_TARBALL" | awk '{print $1}')"
  if [[ "$GOT_TAR_SHA" != "$ZEROFS_TARBALL_SHA256" ]]; then
    echo "[install-keelstate] ERROR: tarball SHA-256 mismatch: got $GOT_TAR_SHA expected $ZEROFS_TARBALL_SHA256" >&2
    exit 1
  fi
  tar -xzf "$TMPD/$ZEROFS_TARBALL" -C "$TMPD"
  ARCH="$(uname -m)"
  case "$ARCH" in
    x86_64)      CAND="$TMPD/zerofs-linux-amd64-pgo" ;;
    aarch64|arm64) CAND="$TMPD/zerofs-linux-arm64-pgo" ;;
    *)           CAND="" ;;
  esac
  if [[ -n "$CAND" && ! -f "$CAND" ]]; then CAND=""; fi
  if [[ -z "$CAND" ]]; then
    echo "[install-keelstate] ERROR: could not locate zerofs binary for arch $ARCH in tarball" >&2
    exit 1
  fi
  chmod +x "$CAND"
  if [[ "$ARCH" == "x86_64" ]] && ! verify_bin_sha "$CAND"; then
    echo "[install-keelstate] ERROR: extracted x86_64 zerofs binary SHA-256 mismatch" >&2
    exit 1
  fi
  install -m 755 "$CAND" "$DEST_ZEROFS"
  echo "[install-keelstate] downloaded and verified zerofs v${ZEROFS_VERSION}"
fi

# 3. Symlink CLIs into BIN_LINK_DIR (idempotent)
ln -sfn "$PREFIX/bin/grailctl" "$BIN_LINK_DIR/grailctl"
ln -sfn "$PREFIX/bin/keelstate" "$BIN_LINK_DIR/keelstate"
ln -sfn "$PREFIX/bin/bot-ws" "$BIN_LINK_DIR/bot-ws"
ln -sfn "$PREFIX/bin/zerofs" "$BIN_LINK_DIR/zerofs"

# 4. Smoke verification
"$PREFIX/bin/keelstate" --help >/dev/null
"$PREFIX/bin/grailctl" --help >/dev/null
"$PREFIX/bin/bot-ws" --help >/dev/null
"$PREFIX/bin/zerofs" --version
python3 -m py_compile "$PREFIX/bin/grailctl" "$PREFIX/bin/bot-ws" "$PREFIX/lib/bot_ws_lib.py" "$PREFIX/lib/s3_epoch.py" "$PREFIX/lib/r2_usage.py"
echo "[install-keelstate] OK: installed to $PREFIX (symlinks in $BIN_LINK_DIR)"

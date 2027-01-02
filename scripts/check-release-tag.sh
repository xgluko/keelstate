#!/usr/bin/env bash
# Verify documentation sign-off in the exact commit referenced by a release tag.
set -euo pipefail
tag="${1:?release tag is required}"
if [[ ! "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "Invalid release tag: $tag" >&2
  exit 1
fi
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$tag" in
  v0.1.0|v0.1.1|v0.1.2|v0.1.3)
    echo "$tag predates the documentation review gate; skipping."
    exit 0
    ;;
esac
git fetch --no-tags origin "+refs/tags/$tag:refs/remotes/origin/release-docs-tag"
commit="$(git rev-parse 'refs/remotes/origin/release-docs-tag^{commit}')"
if [[ "${2:-}" == "--match-head" ]]; then
  if [[ "$(git rev-parse HEAD)" != "$commit" ]]; then
    echo "Checked-out commit does not match release tag $tag" >&2
    exit 1
  fi
fi
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
git archive "$commit" | tar -x -C "$tmp"
python3 "$here/check_release_docs.py" --root "$tmp" release "$tag"

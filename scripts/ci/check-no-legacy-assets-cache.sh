#!/usr/bin/env bash
# scripts/ci/check-no-legacy-assets-cache.sh
#
# Step 6/8 — canonical-purity CI gate.
#
# The legacy /app/RemoteCodex/assets_cache bind mount is dead weight
# after the canonical VELOX_STATE_DIR cut-over. This script grep-fails
# if the path re-appears in any non-documentd source file.
#
# Allowlist (exact paths; docs are excluded as documentation):
#   - cleanup_worker.yml + RemoteCodex/scripts/cleanup-worker.sh
#     (transitional scrub is the only sanctioned use)
#   - pkg/doctor/state_dir_validator.go + state_dir_test.go
#     (the deprecation warning explicitly references the legacy path
#     so operators can recognise it during migration)
#   - docs/** (canonical-purity documentation)
#
# Run: ./scripts/ci/check-no-legacy-assets-cache.sh
# Exit codes:
#   0 → no forbidden references
#   1 → forbidden reference(s) found (printed below)

set -euo pipefail

LEGACY="/app/RemoteCodex/assets_cache"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

echo "[check-no-legacy-assets-cache] scanning for $LEGACY (allowlist applied)…"

# Scan tracked inputs and exclude only the documented paths. Pathspecs keep
# an unrelated file with the same basename inside the gate's scope.
matches="$(git grep -nF "$LEGACY" -- \
  . \
  ':!docs/**' \
  ':!DataServer/data/ansible/playbooks/cleanup_worker.yml' \
  ':!RemoteCodex/scripts/cleanup-worker.sh' \
  ':!RemoteCodex/native/worker-agent-go/pkg/doctor/state_dir_validator.go' \
  ':!RemoteCodex/native/worker-agent-go/pkg/doctor/state_dir_test.go' \
  ':!scripts/ci/check-no-legacy-assets-cache.sh' 2>/dev/null || true)"

if [ -n "$matches" ]; then
  echo "FAIL: $LEGACY referenced outside the exact-path allowlist:"
  echo
  echo "$matches"
  echo
  echo "If this is intentional, add the exact path to the exclusions in"
  echo "scripts/ci/check-no-legacy-assets-cache.sh with a justification."
  echo "Otherwise, move the reference under"
  echo "\$VELOX_STATE_DIR (default /var/lib/velox/worker)."
  exit 1
fi

echo "[check-no-legacy-assets-cache] OK"

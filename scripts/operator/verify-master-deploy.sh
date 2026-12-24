#!/usr/bin/env bash
# scripts/operator/verify-master-deploy.sh
# ─────────────────────────────────────────────────────────────────────────────
# Post-deploy verification for the Master (TP-09 punto 5).
#
# Verifies, against a running Master:
#   - GET /health returns 200 with the expected version (and commit, when given)
#   - OPTIONS on the Producer<->Master contract routes is NOT 404:
#       /api/v1/jobs/pre
#       /api/v1/jobs/{id}/finalize
#       /api/v1/assets/prewarm
#       /api/v1/jobs/capabilities
#
# A 404 (or unreachable endpoint) fails the deploy: it means the binary that
# was just started is not serving the expected contract surface.
#
# Usage:
#   verify-master-deploy.sh <base_url> [expected_version] [expected_commit]
# ─────────────────────────────────────────────────────────────────────────────
set -Eeuo pipefail

BASE="${1:?usage: verify-master-deploy.sh <base_url> [expected_version] [expected_commit]}"
EXPECTED_VERSION="${2:-}"
EXPECTED_COMMIT="${3:-}"
BASE="${BASE%/}"

fail() { printf '[verify-master-deploy] FATAL: %s\n' "$*" >&2; exit 1; }
log()  { printf '[verify-master-deploy] %s\n' "$*"; }

health_body="$(curl -fsS --max-time 5 "$BASE/health")" || fail "GET /health unreachable at $BASE"
if [[ "${VELOX_VERIFY_JSON_PARSER:-}" == "python3" ]] || command -v python3 >/dev/null 2>&1; then
    read -r health_status health_version health_commit <<<"$(printf '%s' "$health_body" | python3 -c 'import json,sys; b=json.load(sys.stdin); print(b.get("status",""), b.get("version",""), b.get("commit",""))')" \
        || fail "GET /health returned invalid JSON: $health_body"
    [[ "$health_status" == "healthy" ]] || fail "/health status=$health_status body=$health_body"
    expected_norm="${EXPECTED_VERSION#v}"
    health_norm="${health_version#v}"
    if [[ -n "$EXPECTED_VERSION" && "$health_norm" != "$expected_norm" ]]; then
        fail "/health version=$health_version, expected=$EXPECTED_VERSION"
    fi
    if [[ -n "$EXPECTED_COMMIT" && "$health_commit" != "$EXPECTED_COMMIT" ]]; then
        fail "/health commit=$health_commit, expected=$EXPECTED_COMMIT"
    fi
    log "GET /health OK (version=$health_version commit=$health_commit)"
else
    [[ "$health_body" == *'"status":"healthy"'* ]] || fail "/health body not healthy: $health_body"
    if [[ -n "$EXPECTED_VERSION" ]]; then
        expected_norm="${EXPECTED_VERSION#v}"
        [[ "$health_body" == *"\"version\":\"$EXPECTED_VERSION\""* || "$health_body" == *"\"version\":\"$expected_norm\""* ]] || fail "/health version mismatch, expected $EXPECTED_VERSION: $health_body"
    fi
    if [[ -n "$EXPECTED_COMMIT" ]]; then
        [[ "$health_body" == *"\"commit\":\"$EXPECTED_COMMIT\""* ]] || fail "/health commit mismatch, expected $EXPECTED_COMMIT: $health_body"
    fi
    log "GET /health OK"
fi

check_route() {
    local method="$1" path="$2" code
    code="$(curl -sS -o /dev/null -w '%{http_code}' -X "$method" --max-time 5 "$BASE$path" 2>/dev/null || echo 000)"
    case "$code" in
        404|000) fail "$method $path returned $code (route missing or Master unreachable)" ;;
    esac
    log "$method $path -> $code"
}

check_route OPTIONS /api/v1/jobs/pre
check_route OPTIONS /api/v1/jobs/00000000-0000-0000-0000-000000000000/finalize
check_route OPTIONS /api/v1/assets/prewarm
check_route GET /api/v1/jobs/capabilities

log "deploy verification passed"

#!/usr/bin/env bash
# Negative/positive preflight fixtures for scripts/api/jobs_smoke.sh.
# Every case runs with --preflight, so no request can reach production.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SCRIPT="$ROOT/scripts/api/jobs_smoke.sh"

pass() { printf 'PASS: %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

run_script() {
  env -u VELOX_ADMIN_TOKEN -u TOKEN_FILE -u VELOX_MASTER_URL \
      -u VELOX_SMOKE_REQUIRE_HTTPS -u VELOX_ALLOWED_MASTER_HOSTS "$@" \
      bash "$SCRIPT" --preflight
}

expect_failure() {
  local name="$1" pattern="$2" output
  shift 2
  set +e
  output="$(run_script "$@" 2>&1)"
  rc=$?
  set -e
  [[ "$rc" == "2" ]] || fail "$name: expected exit 2, got $rc: $output"
  [[ "$output" == *"$pattern"* ]] || fail "$name: output missing '$pattern': $output"
  pass "$name"
}

output="$(run_script VELOX_ADMIN_TOKEN=dummy-token VELOX_MASTER_URL=https://master.velox.test 2>&1)" \
  || fail "valid preflight failed: $output"
[[ "$output" == *"PREFLIGHT_OK"* ]] || fail "valid preflight missing PREFLIGHT_OK: $output"
[[ "$output" != *"dummy-token"* ]] || fail "preflight leaked token"
pass "valid https preflight succeeds without network and keeps token private"

expect_failure "missing token" "VELOX_ADMIN_TOKEN" \
  VELOX_MASTER_URL=https://master.velox.test
expect_failure "placeholder host" "placeholder hostname" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_SMOKE_REQUIRE_HTTPS=1 \
  VELOX_MASTER_URL=https://velox.example.com
expect_failure "http rejected in production preflight" "must be HTTPS" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_SMOKE_REQUIRE_HTTPS=1 \
  VELOX_MASTER_URL=http://master.velox.test
expect_failure "missing URL rejected in production preflight" "VELOX_MASTER_URL not configured" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_SMOKE_REQUIRE_HTTPS=1
expect_failure "unauthorized host rejected by allowlist" "not authorized" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_SMOKE_REQUIRE_HTTPS=1 \
  VELOX_MASTER_URL=https://other.velox.test \
  VELOX_ALLOWED_MASTER_HOSTS=master.velox.test
expect_failure "credentials in URL rejected" "must not embed credentials" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_MASTER_URL=https://user:pass@master.velox.test
expect_failure "non-http scheme rejected" "must use http:// or https://" \
  VELOX_ADMIN_TOKEN=dummy-token VELOX_MASTER_URL=ftp://master.velox.test

pass "all jobs-smoke preflight fixtures passed"

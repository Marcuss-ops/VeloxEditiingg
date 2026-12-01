#!/usr/bin/env bash
# scripts/ci/verify.sh
#
# Single canonical entry point for repository-wide verification. BOTH local
# developers and GitHub Actions must invoke this script via `make verify`.
# Replicating these steps inline anywhere else is a regression by definition.
#
# Hardening opts (via env):
#   SKIP_HEAVY=1  skip cmake + docker image builds (fast local feedback)
#   SKIP_LIGHT=1  skip gofmt/vet/test suite (used for image-only CI jobs)
#   VERIFY_SKIP_HARNESS_SELF_TESTS=1
#                  skip the fixture-based guard self-tests (the CI
#                  workflow runs them only when their guarded surfaces change)
#
# Exit non-zero (any failure) bubbles up through `set -euo pipefail`.
set -euo pipefail

# Resolve repo root from the script location (works under `make verify`
# and direct invocation alike).
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$REPO_ROOT"

SKIP_LIGHT=${SKIP_LIGHT:-0}
SKIP_HEAVY=${SKIP_HEAVY:-0}

log()  { printf '\u2192 %s\n' "$*"; }
fail() { printf '\u2717 %s\n' "$*" >&2; exit 1; }

# ── 0. Working-tree safety ──────────────────────────────────────────────────
# BASE_REF-scoped checks only see files committed between BASE_REF and
# HEAD. Uncommitted/untracked working-tree edits would silently slip
# past every check, giving developers a false-green on dirty runs.
# Catch this loudly. ALLOW_DIRTY=1 opts in for power-users who
# understand the implication.
if [[ -n "$(git status --porcelain 2>/dev/null)" ]]; then
  if [[ "${ALLOW_DIRTY:-0}" != "1" ]]; then
    printf '\u26a0 WORKING TREE DIRTY: uncommitted/untracked changes\n' >&2
    printf '  Mechanism: BASE_REF-scoped checks ONLY see committed files\n' >&2
    printf '  between BASE_REF...HEAD. Your dirty edits remain invisible\n' >&2
    printf '  to the architecture / migration / single-writer / db-access\n' >&2
    printf '  / registry / no-legacy / secrets checks. Only the file-\n' >&2
    printf '  system sniffer (refactored/, *_legacy.go, etc.) would see\n' >&2
    printf '  them. Commit first, then re-run `make verify`.\n' >&2
    printf '  Optional: ALLOW_DIRTY=1 to continue -- you accept the\n' >&2
    printf '  silent-pass on the dirty subset.\n' >&2
    exit 1
  fi
  log 'WARN: working tree dirty + ALLOW_DIRTY=1 -- continuing (dirty edits invisible to BASE_REF-scoped checks)'
fi

# ── 1. Architectural invariants ─────────────────────────────────────────────
log "check-architecture"
./scripts/ci/check-architecture.sh
log "check-telemetry-catalog"
./scripts/ci/check-telemetry-catalog.sh
log "check-video-profile-catalog"
./scripts/ci/check-video-profile-catalog.sh
log "check-telemetry-architecture"
./scripts/ci/check-telemetry-architecture.sh
log "check-contract-schema (canonical wire schemas + generated Go/C++ bindings)"
./scripts/ci/check-contract-schema.sh
log "check-no-legacy"
./scripts/ci/check-no-legacy.sh
log "test-check-no-legacy"
./scripts/ci/test-check-no-legacy.sh
log "check-handler-mounts"
./scripts/ci/check-handler-mounts.sh
log "check-secrets"
./scripts/ci/check-secrets.sh
log "check-worker-rollout-compatibility"
: "${BASE_REF:?BASE_REF must identify an explicitly fetched compatibility base}"
python3 "$REPO_ROOT/scripts/ci/check-worker-rollout-compatibility.py"
log "check-migrations"
./scripts/ci/check-migrations.sh
log "check-single-writer"
./scripts/ci/check-single-writer.sh
log "check-task-runtime-invariants"
./scripts/ci/check-task-runtime-invariants.sh
log "check-completion-protocol-invariants"
# Seed a fresh empty-schema DB (same pattern as .github/workflows/ci.yml
# Phase 1.5 step) so the 4 invariant closure queries have a target.
# Empty DB → 0 rows → exit 0. Without this the script exits 2
# (DB_PATH required) when invoked standalone via `make verify`.
CP_DB="$(mktemp /tmp/velox-cp-fixture.XXXXXX.db)"
trap 'rm -f "$CP_DB"' EXIT
(cd "$REPO_ROOT/DataServer" && go run ./cmd/seed-velox-db-fixture "$CP_DB")
./scripts/ci/check-completion-protocol-invariants.sh "$CP_DB"
log "check-db-access"
./scripts/ci/check-db-access.sh
log "check-registry"
./scripts/ci/check-registry.sh
log "check-compatibility-alias-registry"
./scripts/ci/check-compatibility-alias-registry.sh
log "check-share-cert (RW-PROD-001 A7)"
./scripts/ci/check-share-cert.sh
log "check-no-binaries"
./scripts/ci/check-no-binaries.sh
log "check-no-console-service (Step 3/8 canonical-purity)"
./scripts/ci/check-no-console-service.sh
log "check-no-legacy-assets-cache (Step 6/8 canonical-purity)"
./scripts/ci/check-no-legacy-assets-cache.sh
log "test-check-payload-canonical-form (Step 8/8 closure gate self-test)"
./scripts/ci/test-check-payload-canonical-form.sh
log "check-payload-canonical-form (Step 7+8/8 canonical-purity closure)"
./scripts/ci/check-payload-canonical-form.sh
log "test-validate-canonical-payload (Step 8/8 closure — semantic validator self-test)"
./scripts/ci/test-validate-canonical-payload.sh
log "validate-canonical-payload (Step 8/8 closure — semantic validator over ops/jobs/*.json fixtures)"
# Step 8/8 closure DATA-side counterpart to check-payload-canonical-form.sh
# (SOURCE-side). Walks every *.json under ops/jobs/ and drives
# contract.ValidatePayload over the parsed map — the same gate the master
# enqueue preflight invokes at runtime, so a green run here means every
# operator fixture will survive the canonical-purity preflight on submit.
(cd "$REPO_ROOT/shared" && go run ./contract/cmd/validate-canonical-payload "$REPO_ROOT")
log "check-dsn-busy-timeout (Blocco 5 / B1 follow-up)"
./scripts/ci/check-dsn-busy-timeout.sh
log "check-forwarding-resolver-only (Area 3 architectural invariant)"
./scripts/ci/check-forwarding-resolver-only.sh

# ── 1.5. Operational harness self-tests ────────────────────────────────────
# Deterministic offline wrapper tests only; live remote-worker certification
# remains an explicit operator/deploy gate and is never invoked by CI. The
# CI workflow moves these tests to a path-filtered lane so unrelated commits
# do not pay for fixture setup repeatedly. Local make verify keeps them on by
# default.
if [[ "${VERIFY_SKIP_HARNESS_SELF_TESTS:-0}" != "1" ]]; then
  log "test-check-no-legacy (guard self-test)"
  ./scripts/ci/test-check-no-legacy.sh
  log "test-check-payload-canonical-form (guard self-test)"
  ./scripts/ci/test-check-payload-canonical-form.sh
  log "test-validate-canonical-payload (guard self-test)"
  ./scripts/ci/test-validate-canonical-payload.sh
  log "test-ac-taskresult-convergence (guard self-test)"
  ./scripts/ci/test-ac-taskresult-convergence.sh
  log "test-certify-fleet (offline certification-runner self-test)"
  ./scripts/cert/test-certify-remote-fleet.sh
  log "test-worker-rollout-offline (Docker activation contract self-test)"
  ./scripts/ci/test-worker-rollout-offline.sh
  log "test-worker-set-config-offline (worker.env mutator contract self-test)"
  ./scripts/ci/test-worker-set-config-offline.sh
  ./scripts/ci/test-worker-runtime-provision-offline.sh
  log "test-verify-fmp4-rollout-offline (fMP4 gate state matrix self-test)"
  ./scripts/ci/test-verify-fmp4-rollout-offline.sh
  log "test-verify-fmp4-producer-job-offline (fMP4 producer-job acceptance self-test)"
  ./scripts/ci/test-verify-fmp4-producer-job-offline.sh
  log "test-canary-worker-rollout (single-worker canary contract self-test)"
  ./scripts/ci/test-canary-worker-rollout.sh
else
  log "guard self-tests skipped (VERIFY_SKIP_HARNESS_SELF_TESTS=1)"
fi

# ── 2. Go modules: gofmt + vet + test (-race) ──────────────────────────────
#
# `gofmt -w .` is destructive on purpose: when devs pull main, all files end
# up formatted immediately. The subsequent `git diff --exit-code` makes the
# build fail loudly if anything was reformatted but not committed \u2014 the
# canonical signal that someone bypassed `make verify` before pushing.
if [[ "$SKIP_LIGHT" -ne 1 ]]; then
  for mod in DataServer RemoteCodex/native/worker-agent-go shared; do
    log "go-fmt: ${mod}"
    (
      set -euo pipefail
      cd "$REPO_ROOT/$mod"
      gofmt -w .
      cd "$REPO_ROOT"
      git diff --exit-code -- "$mod"
    )
  done
  log "go-vet + go-test -race (parallel across 3 modules)"
  pids=()
  failures=()
  for mod in DataServer RemoteCodex/native/worker-agent-go shared; do
    (
      set -euo pipefail
      cd "$REPO_ROOT/$mod"
      log "go-vet: ${mod}"
      go vet ./...
      log "go-test -race: ${mod}"
      go test -race -count=1 -timeout 300s ./...
    ) &
    pids+=($!)
  done
  rc=0
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
      rc=1
    fi
  done
  if [[ $rc -ne 0 ]]; then
    fail "go vet/test failed in at least one module"
  fi
fi

# ── 3. Pre-existing mutation guard (DataServer-specific legacy removal) ────
if [[ -x "$REPO_ROOT/DataServer/ci/guard_legacy_mutation.sh" ]]; then
  log "guard-legacy-mutation (DataServer)"
  bash "$REPO_ROOT/DataServer/ci/guard_legacy_mutation.sh"
fi

# ── 4. Heavy steps: native engine + docker image builds ─────────────────────
if [[ "$SKIP_HEAVY" -ne 1 ]]; then
  log "cmake: configure + build video engine"
  cmake \
    -S "$REPO_ROOT/RemoteCodex/native/video-engine-cpp" \
    -B /tmp/velox-engine \
    -DCMAKE_BUILD_TYPE=Release
  # The default `--parallel` uses every reported CPU. GitHub-hosted runners
  # expose more CPUs than their memory budget can safely compile at once;
  # cap this build to avoid cc1plus OOM kills during the full verification.
  cmake --build /tmp/velox-engine --parallel "${CMAKE_BUILD_PARALLEL_LEVEL:-2}"

  log "ctest: run C++ video engine tests"
  ctest --test-dir /tmp/velox-engine --output-on-failure

  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    log "docker build: velox-server + velox-worker (parallel)"
    docker build -f "$REPO_ROOT/DataServer/Dockerfile" -t velox-server:verify . &
    pid_server=$!
    docker build -f "$REPO_ROOT/RemoteCodex/native/worker-agent-go/Dockerfile" -t velox-worker:verify "$REPO_ROOT" &
    pid_worker=$!
    wait $pid_server || fail "docker build velox-server failed"
    wait $pid_worker || fail "docker build velox-worker failed"
    log "verify canonical worker image: engine ABI + SHA-256 + image ID"
    "$REPO_ROOT/RemoteCodex/scripts/verify-worker-image.sh" velox-worker:verify
  else
    if [[ "${CI:-}" == "true" ]]; then
      fail "Docker daemon unreachable or Docker not installed (required in CI)"
    else
      log "WARN: docker daemon unreachable — skipping image builds"
      log "(this is fine for local dev; CI must run with a working daemon)"
    fi
  fi
fi

log "VERIFY OK"

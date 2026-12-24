# LEAN-09 (P1) — No Andon / quarantine for repeated asset failures

**Priority:** P1
**Area:** Asset admission / failure handling
**Status:** open

## 1. Evidence

- Repeated deterministic failures on the same asset key across jobs: the same
  `final-fragment-*` / asset SHA appears in multiple failed jobs (2026-12-23
  cluster of `asset_not_registered` failures).
- `prefetch.asset_failed` = 16,094; the same asset can be scheduled again
  immediately with no memory of the previous failure.
- No quarantine table or event exists: grep shows no `quarantine` in
  `DataServer/internal/assets`; `VELOX_QUARANTINE_GC_DAYS` exists only as a
  retention knob.
- Result: the system keeps "pulling the Andon cord" without stopping the
  line — the same defect burns worker downloads and lease attempts repeatedly.

## 2. Root cause (5 Whys)

1. Why does the same asset fail repeatedly? Admission and prefetch have no
   failure memory for an asset.
2. Why no memory? Failures are recorded per job (`job_events`) but never
   aggregated at asset level.
3. Why not aggregated? Asset lifecycle has states `READY/PENDING`, not
   `QUARANTINED`; no state transition on repeated failure.
4. Why no state transition? No threshold policy defined and no Andon hook in
   admission/prefetch.
5. Why not caught? No test exercising 3 consecutive failures of one asset.

## 3. Structural fix

### 3.1 New asset state

`DataServer/internal/assets/registry.go`:
```go
const AssetStatusQuarantined AssetStatus = "QUARANTINED"
```
Add `QuarantineAsset(ctx, assetID, reason string, until time.Time) error`
and `IsQuarantined(ctx, assetID) (bool, string, error)` in the repo
interface. Residual `asset_quarantined` map/table:
migration `147_asset_quarantine.sql`:
```sql
CREATE TABLE IF NOT EXISTS asset_quarantine (
  asset_id TEXT PRIMARY KEY,
  reason   TEXT NOT NULL,
  failures INTEGER NOT NULL DEFAULT 0,
  first_failed_at TEXT NOT NULL,
  quarantined_at  TEXT NOT NULL,
  expires_at      TEXT NOT NULL
);
```

### 3.2 Trip the Andon

In `DataServer/internal/assets/admission_preflight.go` (failure branch) and
the worker evidence writer, increment a sliding-window counter per asset in
`asset_quarantine`:
- threshold: **3 failures within 15 minutes** for the same `(asset_id, issue)`;
- on threshold, call `QuarantineAsset(assetID, issue, now+15m)` and emit a
  domain event `asset.quarantined` via the outbox (reuse `EmitOutboxTx`).
- `AdmissionPreflight` returns `State: "REJECTED", Issue: "asset_quarantined"`
  while quarantined (terminal, with reason).

### 3.3 Stop prefetch/reservation on quarantined assets

In `DataServer/internal/grpcserver/handler_futureasset.go` (with LEAN-06's
filter), skip candidates whose assets are quarantined with a new
`PrefetchSkipReason`: `SkipAssetQuarantined = "asset_quarantined"`.
In `handler_placement.go`, refuse to lease tasks that require a quarantined
asset, releasing the lease with a clear reason (`asset_quarantined`) so the
job fails fast with a typed code (`ASSET_QUARANTINED`, see LEAN-03) instead
of cycling.

### 3.4 Auto-release and operator override

- Quarantine expires by TTL (`expires_at`); on expiry the asset returns to
  admission checks.
- Add admin endpoint `POST /api/v1/admin/assets/:id/unquarantine` (in
  `DataServer/internal/handlers/server/api/`), audit-logged, requires admin
  token, documented in API docs.

### 3.5 Cleanup

`DataServer/cmd/server/bootstrap_supervisor.go` (with LEAN-07 prune loop):
delete expired quarantine rows after `VELOX_QUARANTINE_GC_DAYS`.

### 3.6 Observability

Metric `velox_assets_quarantined{reason}` gauge; event
`asset.quarantined` / `asset.quarantine_released` in `job_events` (or the
asset audit table). Alert when > 5 assets quarantined in an hour.

## 4. Tests

- `asset_quarantine_test.go`:
  - 1 failure → no quarantine;
  - 3 failures within 15 min with same issue → quarantined, state
    `asset_quarantined`;
  - after TTL → admitted again;
  - failures spread >15 min apart do not trip.
- `handler_futureasset_test.go`: quarantined asset skipped with reason.
- `handler_placement_test.go`: task requiring quarantined asset not leased,
  typed job failure `ASSET_QUARANTINED`.
- Admin unquarantine endpoint auth + audit test.

## 5. Acceptance criteria

- [ ] Deterministic single-asset failures stop after 3 attempts (no endless
      repetition across jobs).
- [ ] Quarantine state visible in logs, metrics, and job error code.
- [ ] Operator can clear via admin API with audit.
- [ ] Full module gate green.

## 6. KPI

- Repeated failures of the same asset: from clusters of 3+ → ≤ 1 job affected.
- `prefetch.asset_failed` tail events reduced.
- Andon response time (first failure → quarantine) < 15 min.

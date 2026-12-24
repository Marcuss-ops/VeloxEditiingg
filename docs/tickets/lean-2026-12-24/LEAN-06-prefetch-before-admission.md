# LEAN-06 (P1) — Prefetch downloads assets before admission (`asset not found`)

**Priority:** P1
**Area:** Future asset prefetch ↔ asset admission
**Status:** open

## 1. Evidence

- `prefetch.asset_failed` = **16,094** total; **3,911** on 2026-12-23/24.
- Top error from `raw_json`:
  `failed to download velox asset <sha>: asset not found (source=master_asset_bridge)`.
- Source label produced by the worker at
  `RemoteCodex/native/worker-agent-go/internal/worker/asset_downloader.go:54`
  and `worker_claim_prewarm.go:223`.
- The Master's future plan is built in
  `handler_futureasset.go:176 refreshFutureAssetPlan` from placement
  candidates; it does not filter through `AdmissionPreflight`. The worker
  then requests bytes from the Master asset bridge and gets 404 because the
  asset is not yet in the registry (`admission_preflight.go:89` returns
  `asset_not_registered`).

So the Master advertises assets it cannot serve; the worker starts a
download, fails it, logs an event, and may retry — pure transport waste.

## 2. Root cause (5 Whys)

1. Why did the download fail? The master asset bridge cannot find the asset.
2. Why was the asset advertised? `buildDesiredReservations` includes every
   asset of every READY candidate without checking admission state.
3. Why no admission filter? The prefetch planner was written before the
   admission gate existed and reads directly from the task payload.
4. Why doesn't the worker skip? The worker treats 404 as a generic failure
   and retries; there is no "not ready yet, do not schedule" signal.
5. Why not caught? No test asserts "every prefetched asset resolves in the
   registry at plan build time".

## 3. Structural fix

### 3.1 Extend `PrefetchSkipReason` — `DataServer/internal/grpcserver/prefetch_skip_reasons.go`

Add:
```go
// SkipAssetNotAdmitted — at least one asset of the candidate is not
// admitted (not registered / pending verification). Reserving it would
// produce a guaranteed asset_bridge 404 on the worker.
SkipAssetNotAdmitted PrefetchSkipReason = "asset_not_admitted"
```

### 3.2 `DataServer/internal/grpcserver/handler_futureasset.go`

In `buildDesiredReservations` (called at `:218`), before adding a candidate,
run a batched admission check using the existing `AssetAdmissionChecker`
already wired into the pipeline handler; if not available on the gRPC
handler, inject the same interface via `Handler` config:
```go
report, err := h.assetAdmission.AdmissionPreflight(ctx, requirements)
if err != nil { /* log, skip candidate with reason=admission_preflight_error */ }
for _, it := range report.Items {
    if it.State != "READY_LOCAL" && it.State != "READY_EXTERNAL" && it.State != "READY_WORKER" {
        skipCounts.add(SkipAssetNotAdmitted)
        continue candidateLoop
    }
}
```
Cache the result per candidate set for the refresh pass (already scoped to
one call). Emit skip reason in the existing `prefetch.plan_decision` log.

### 3.3 `DataServer/internal/assets/admission_preflight.go`

Add a batch helper that accepts a set of asset IDs and returns one report, to
avoid N+1 queries:
```go
func (s *AssetService) AdmissionPreflightByIDs(ctx context.Context, ids []string) (*AssetAdmissionReport, error)
```
Internally reuse the existing loop; one read per asset (the repo GetByID is
already local; consider a prepared statement if needed).

### 3.4 Worker side: do not retry a "not found" bridge response

`RemoteCodex/native/worker-agent-go/internal/worker/asset_downloader.go`
(around line 54) and `asset_transferer.go`:
- classify `asset not found` (bridge 404) as `terminal_skip`, not a
  retryable failure;
- do not emit `prefetch.asset_failed` with a retry counter, emit
  `prefetch.asset_skipped{reason="not_registered"}`;
- keep an allowlist: only retry 5xx / timeouts.

This is the worker-side Andon: stop burning bandwidth on an asset the Master
has not admitted yet.

### 3.5 Prefetch event contract

`DataServer/internal/store/sqlite_queue.go` and
`queue_telemetry.go`: recognise `prefetch.asset_skipped` and exclude it from
the failure count (`prefetchFailureEvents`), so
`CountRecentPrefetchFailures` no longer alarms on expected skips.

## 4. Tests

- `handler_futureasset_test.go`: candidate with an unregistered asset is
  skipped; `skip_reasons` includes `asset_not_admitted`; no plan contains the
  asset key.
- `asset_downloader_test.go`: bridge 404 → one `asset_skipped`, zero retries.
- `admission_preflight_test.go` for the batch helper: N assets, one report,
  deterministic order, no duplicate entries.

## 5. Acceptance criteria

- [ ] Zero `asset not found (source=master_asset_bridge)` in
      `prefetch.asset_failed` for plans built after the change.
- [ ] `prefetch_skip_reasons` log shows `asset_not_admitted` when applicable.
- [ ] Worker retry budget unchanged for genuine transient errors.
- [ ] Full module gate green.

## 6. KPI

- `prefetch.asset_failed` rate: 17% of `download_started` → <1%.
- `download_started` volume: 96k/30d → proportional to admitted assets only.

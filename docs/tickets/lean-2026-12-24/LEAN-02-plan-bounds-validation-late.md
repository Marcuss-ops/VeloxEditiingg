# LEAN-02 (P0) — Compiled plan bounds validated too late (at worker)

**Priority:** P0
**Area:** Producer contract → Master intake / prepare
**Status:** open

## 1. Evidence

Failures since 2026-12-15 (50 failed):

- 12 jobs: `task contract rejected: … source_range_out_of_bounds (expected
  source_in_us + source_duration_us <= 8000000, observed 0 + 36000000)`
  (worker-side executor rejection, e.g. `job` from 2026-12-17).
- 10 jobs: `finalized plan exceeds verified media bounds:
  video_tracks[0]…` from `asset_admission.go:374`
  (`ValidateCompiledRenderPlanV2(&verifiedPlan)`).

Both are rejected **after** the job has been queued, prefetched, downloaded
and leased to Worker 57. The worker downloads the sources before discovering
that the requested window is outside the media duration.

Code path today:
- `asset_admission.go:185` validates `ValidateCompiledRenderPlanV2(&verifiedPlan)`
  inside the admission check, but this runs only when a job is finalized, not
  at submit.
- `intake_validation.go` checks only field presence
  (`hasCompiledRenderPlan`, overlays, delivery); it does not load the
  referenced asset durations.
- The worker executor re-validates `source_range_out_of_bounds` after the
  compiled plan arrives over the lease.

## 2. Root cause (5 Whys)

1. Why did the job fail? The plan referenced windows longer than the source
   asset.
2. Why wasn't it rejected at submit? Intake validation is schema-only; it
   never resolves asset durations from the registry.
3. Why not? Asset duration verification only exists in the admission code,
   which runs at FINALIZE, and in the worker executor.
4. Why is validation duplicated? There is no single pure contract function
   that both Master intake and worker executor call with the same inputs.
5. Why? The contract evolution (V2 plan) added the check in the admission
   path only, not in the producer-facing compile step.

## 3. Structural fix

### 3.1 `shared/contract` — single pure validator

Expose one pure function (or reuse `ValidateCompiledRenderPlanV2` with an
explicit resolved-duration input):

```go
// shared/contract/render_plan_v2.go (new or extend)
func ValidateCompiledRenderPlanV2WithDurations(plan *CompiledRenderPlanV2, durations map[string]int64) error {
    cp := *plan
    // inject verified durations for every asset, then run the canonical checks
    ...
    return ValidateCompiledRenderPlanV2(&cp)
}
```
Return a typed error `*PlanBoundsError{AssetID, SegmentID, StartUS, DurUS,
AvailableUS}` so callers can map to a code.

### 3.2 `DataServer/internal/handlers/server/pipeline/job_submit_preflight.go`
(or `preflight.go` where submit preflight runs)

Before the job row is created, resolve durations for all plan asset refs
through the existing registry lookup (same source as
`validateFinalizedPlanAdmission`), and call the shared validator:

```go
if errs := validateCompiledPlanBounds(ctx, h.assetService, planJSON); len(errs) > 0 {
    c.JSON(http.StatusUnprocessableEntity, gin.H{
        "ok": false, "error_code": "PLAN_SOURCE_RANGE_OUT_OF_BOUNDS",
        "retryable": false, "details": errs,
    })
    return
}
```
`validateCompiledPlanBounds` lives in
`internal/handlers/server/pipeline/plan_bounds.go` (new) and reuses
`certifiedSourceWindowPastEnd` (already in `asset_admission.go:200`) plus the
registry duration map.

### 3.3 `DataServer/internal/handlers/server/pipeline/creator_push.go:135`

The creator-push path already parses the payload and calls
`contract.ValidateCompiledRenderPlanV2Payload`. Add the bounds check there
too, so both submit entry points share the same gate.

### 3.4 `DataServer/internal/handlers/server/pipeline/preflight.go`

The existing preflight response should include the computed bounds so the
producer can fail before submitting:

```go
"bounds": gin.H{"max_source_us": planMaxSourceUS, "available_us": assetDurUS},
```
Add structured codes to the publishing/error codes table
(`publishing_error_codes.go` if the code catalog lives there) so the Producer
can branch on them.

### 3.5 Worker

Keep `ValidateCompiledRenderPlanV2Payload` on the lease path as a defensive
poka-yoke, but the code should never be reachable for plans created after
this fix. Add a counter `velox_task_contract_bounds_rejected_total` only for
defense-in-depth, alert if > 0.

### 3.6 Producer (out of this repo)

`scripts/submit-and-poll.sh` and the Python compiler must run the same
bounds check against the manifest asset durations before POST /jobs; the
error response must be printed with the field paths. Add one fixture job with
a known out-of-bounds segment to the producer regression suite.

## 4. Tests

- `plan_bounds_test.go` (new): plan with segment 36s on 8s asset → 422 with
  `PLAN_SOURCE_RANGE_OUT_OF_BOUNDS` and the offending `asset_id`/`segment_id`.
- `job_submit_e2e_validation_test.go`: assert no job row is inserted on bounds
  failure.
- `asset_admission_test.go`: ensure `finalized plan exceeds verified media
  bounds` stays as a defense-in-depth invariant (now unreachable via HTTP
  submit).

## 5. Acceptance criteria

- [ ] Out-of-bounds submit returns 422 before a job exists (no queue, no
      prefetch, no worker lease).
- [ ] Error envelope includes `error_code`, `asset_id`, `segment_id`,
      `requested` and `available` durations.
- [ ] Zero `source_range_out_of_bounds` failures in production for new jobs.
- [ ] Full module gate green (AGENTS.md §1).

## 6. KPI

- Late contract rejections (worker-side): from 22 in 9 days → 0.
- Mean wasted download bytes per rejected job: → 0.

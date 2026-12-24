# LEAN-04 (P1) — Prefetch future-plan flood (456k events, 98% re-apply)

**Priority:** P1
**Area:** Master gRPC prefetch planner (`internal/grpcserver`)
**Status:** open

## 1. Evidence

- `prefetch.future_plan_sent` = **456,146** events; 1,857 SUCCEEDED jobs →
  ~245 plan-sent events per job.
- `prefetch.future_plan_received` 142,882 → `future_plan_applied` 139,685:
  97.8% of received plans re-apply the same state.
- Last 24h alone: 76,101 `future_plan_sent`.
- Downstream amplification: `prefetch.prefetch_queued` 259,291;
  `download_started` 96,193; `asset_ready` 57,298.
- On 2026-12-23, 35 jobs had >5 identical `future_plan_sent` events within the
  same day (query in audit).

Where it comes from:
- `handler_placement.go:308` calls `h.refreshFutureAssetPlan(ctx, workerID,
  tws.JobID)` on every placement pass.
- `handler_futureasset.go:176 refreshFutureAssetPlan` always builds a plan and
  unconditionally calls `SendFutureAssetPlan(ctx, plan)` at `:265`, then
  `persistPlanSent(...)` at `:271`.
- `handler_prefetch.go:21 SendFutureAssetPlan` constructs a new `MessageId`
  with `time.Now().UnixNano()` on every call and pushes it onto the control
  stream — no dedupe by content.
- `futureasset_events.go:38 persistPlanSent` writes one `prefetch.future_plan_sent`
  row per job in the plan, with all `asset_keys` (up to 222 seen), every time.

## 2. Root cause (5 Whys)

1. Why 456k events? Every placement tick refreshes and sends a full plan.
2. Why send a plan when nothing changed? The path treats "refresh" as
   "reconcile + send", and `buildFuturePlan` bumps `plan.Version` every pass.
3. Why no memoization? `workerSession` keeps no last-sent plan fingerprint.
4. Why no event suppression? `persistPlanSent` logs before comparing with
   previous plan; there is no per-job/per-plan-version dedupe.
5. Why wasn't it noticed? The worker re-applies idempotently so functionally
   nothing breaks, only the journal and the control channel absorb the waste.

## 3. Structural fix

### 3.1 `DataServer/internal/grpcserver/session.go` (or wherever `workerSession` lives)

Add fields to the per-worker session:
```go
type workerSession struct {
    ...
    lastFuturePlanHash string
    lastFuturePlanSent time.Time
}
```

### 3.2 `DataServer/internal/grpcserver/handler_futureasset.go`

Compute a canonical hash of the plan before sending. The `futureasset.Plan`
already has deterministic `PlanID`/`Version`, but the content is what matters.
Use the existing canonical JSON helper (`renderfingerprint.CanonicalSHA256`,
added in TP-09) or `sha256(json.Marshal(canonicalPlan))`:

```go
planHash := futurePlanContentHash(plan) // sorted jobs, sorted asset keys, protect set
sess := h.getSession(workerID)
if sess != nil && sess.lastFuturePlanHash == planHash {
    logGRPCf(ctx, logging.LevelInfo, logging.CodeGRPCPrefetch,
        "[PREFETCH] skip unchanged plan worker=%s version=%d", workerID, plan.Version)
    return
}
if err := h.SendFutureAssetPlan(ctx, plan); err != nil { ... }
sess.lastFuturePlanHash = planHash
sess.lastFuturePlanSent = time.Now().UTC()
```
`buildFuturePlan` must reuse a stable version when the content is unchanged;
if the content is unchanged, do not bump version.

### 3.3 `DataServer/internal/grpcserver/handler_prefetch.go`

Keep the send pure, but add a `planHash` field to the envelope or returned
value so the session cache can be updated only after a successful send. The
`MessageId` can become deterministic:
`fmt.Sprintf("future-asset-plan-%s-%d", plan.WorkerID, plan.Version)` (the
plan version already uniquely identifies content).

### 3.4 `DataServer/internal/grpcserver/futureasset_events.go` + store

Two-level event reduction:
1. `persistPlanSent` becomes conditional: log only when the plan version is
   newer than the last logged version for that job. Track it in the same
   session map or query
   `SELECT MAX(json_extract(raw_json,'$.plan_version')) FROM job_events WHERE
   job_id=? AND event='prefetch.future_plan_sent'` (cheap with an index on
   `(job_id, event)`).
2. Add a migration `144_events_prefetch_dedupe_index.sql`:
   ```sql
   CREATE INDEX IF NOT EXISTS idx_job_events_job_event ON job_events(job_id, event);
   ```
   (verify existing indexes first; if present, skip).

### 3.5 `RemoteCodex/native/worker-agent-go/.../prefetch` (worker side)

Skip re-emitting `future_plan_applied` when the applied plan digest matches
the last applied digest; only log transitions. This halves journal traffic
and gives a clean "plans applied" metric.

### 3.6 `DataServer/internal/metrics`

Add counters in `collector_prefetch.go`:
- `velox_prefetch_plans_built_total`
- `velox_prefetch_plans_sent_total`
- `velox_prefetch_plans_suppressed_total{reason="unchanged"}`

This makes the waste visible before it hits the journal.

## 4. Tests

- `handler_futureasset_test.go`: call `refreshFutureAssetPlan` twice with the
  same state → one send, one `persistPlanSent`; third call after a job
  addition → second send with a new version.
- Assert `future_plan_sent` event count for a simulated run equals the number
  of distinct plan versions, not the number of placement ticks.
- Worker prefetch test: same digest applied twice emits one
  `future_plan_applied`.

## 5. Acceptance criteria

- [ ] Steady-state `prefetch.future_plan_sent` per job < 5 (was ~245).
- [ ] `future_plan_received` ≈ `future_plan_applied` only on real changes.
- [ ] Control stream message rate drops proportionally
      (`velox_prefetch_plans_suppressed_total > 0`).
- [ ] No functional regression in prefetch warm-up latency (compare
      `prefetch_ready_lead` histogram before/after).

## 6. KPI

- Journal events/job: 488 → target < 50.
- `prefetch.future_plan_sent` 456k/30d → target < 5k/30d.
- Control stream bandwidth / SQLite writes per job down by >80%.

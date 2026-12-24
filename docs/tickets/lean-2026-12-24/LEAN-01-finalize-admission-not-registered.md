# LEAN-01 (P0) — Finalized asset rejected as `asset_not_registered`

**Priority:** P0 (highest defect-driven rework)
**Area:** Master finalize ↔ asset admission
**Status:** open

## 1. Evidence (genchi genbutsu)

Jobs created since 2026-12-15, `FAILED` breakdown (50 failed):

| Message group | Count |
|---|---|
| `finalized asset … is not admitted (asset_not_registered)` | 16 |
| `finalized plan exceeds verified media bounds` | 10 |
| `runtime assets were not finalized before the prepare TTL exp…` | 3 |
| other `finalized asset … not admitted` | 6 |

Live example `job_6031812b56fe7644` (2026-12-23):
`jobs.error_message = "finalized asset cf1ac32e1e23ce1429619dcd4198fc124de008a2857675b2fafb75a3244720c9 is not admitted (asset_not_registered)"`.
The job returned 32 FAILED out of 64 created in the last 24h (50%).

Call site: `DataServer/internal/handlers/server/pipeline/asset_admission.go:351`:
```go
return fmt.Errorf("finalized asset %s is not admitted (%s)", item.AssetID, item.Issue)
```
Admission preflight classifies the asset at
`DataServer/internal/assets/admission_preflight.go:89` and `:130` as
`Item.State = "REJECTED", Item.Issue = "asset_not_registered"` when:
- the immutable registry row is missing (`rec == nil`) and worker evidence is
  neither `verified` nor `in_progress`, or
- the record exists but `rec.Status != AssetStatusReady` (`:145` →
  `asset_not_ready`), or the evidence has not yet landed.

`validateFinalizedPlanAdmission` returns that as a **terminal** error unless
the pending path is explicitly selected (`pendingAssetAdmissionError`,
`asset_admission.go:338-349`). In the runtime finalizer
(`runtime_finalize.go:275`, `:361`) a non-pending error goes to `p.fail()`
(`runtime_finalize.go:484-510`) → `FailRuntimeFinalization` →
`sqlite_task_runtime_failure.go:197` sets `jobs.status='FAILED'` with no code
on the job row (see LEAN-03).

## 2. Root cause (5 Whys)

1. Why did the job fail? Because the finalizer saw a finalized asset that the
   admission checker did not recognize.
2. Why didn't admission recognize it? Because the asset's registry row /
   worker evidence had not become `READY_WORKER` at the moment of the check.
3. Why was it checked before ready? Because `validateFinalizedPlanAdmission`
   treats any non-`READY_*` item as terminal unless the item is in
   `PENDING_VERIFICATION`; `REJECTED/asset_not_registered` is handled as a
   hard failure.
4. Why is there a race? Because finalize and admission are two independent
   write paths (worker evidence write vs. finalizer read) with no ordering
   guarantee and no bounded wait: the finalizer expects the evidence to be
   there immediately.
5. Why is there no ordering guarantee? Because there is no single
   "finalized asset" lifecycle state machine that records the intent
   (finalize requested) and waits for the evidence transition with a TTL,
   and no contract test pinning "finalize ⇒ admitted before assemble".

## 3. Structural fix (file by file)

### 3.1 `DataServer/internal/assets/admission_preflight.go`

Do not collapse "not yet registered" with "impossible". Distinguish:
- **terminal**: `rec != nil && rec.Status == AssetStatusRejected`;
  `asset_identity_stale`; `worker_media_invalid`; `audio_track_ambiguous`;
  `audio_profile_incompatible`.
- **pending**: `rec == nil` with no evidence OR `in_progress` OR
  `verified == false && inProgress == false` only for assets that are
  referenced by a finalize request that is still `QUEUED`/`RUNNING`. In that
  case return `State: "PENDING_VERIFICATION", Issue: "asset_registration_pending"`
  instead of `REJECTED/asset_not_registered`.

```go
if rec == nil {
    ...
    switch {
    case evidenceErr != nil:
        return nil, fmt.Errorf("read worker asset evidence: %w", evidenceErr)
    case verified:
        // existing identity/media checks (unchanged)
    case inProgress:
        item.State, item.Issue = "PENDING_VERIFICATION", "worker_asset_transfer_in_progress"
    default:
        // CHANGED: an unregistered asset referenced by an in-flight finalize
        // is pending, not terminal. The finalizer owns the bounded wait.
        item.State, item.Issue = "PENDING_VERIFICATION", "asset_registration_pending"
    }
    report.Items = append(report.Items, item)
    continue
}
```
Keep a `Terminal bool` field on `AssetAdmissionItem` so callers can
differentiate explicitly instead of sniffing `Issue`.

### 3.2 `DataServer/internal/handlers/server/pipeline/asset_admission.go`

In `validateFinalizedPlanAdmission` (around lines 315-351) use the new
`Terminal` flag:

```go
if !item.Terminal {
    return &pendingAssetAdmissionError{
        Missing: []taskgraph.RuntimeMissingAsset{{AssetID: item.AssetID, Role: kindByID[item.AssetID], Status: "VERIFYING"}},
        Reason:  item.Issue,
    }
}
return fmt.Errorf("finalized asset %s is not admitted (%s)", item.AssetID, item.Issue)
```
Also add a typed sentinel `ErrFinalizeAdmissionTerminal` so the HTTP layer can
map it to `409 finalize_commit_rejected` (TP-10 already defines
`FinalizeCommitRejectedCode`).

### 3.3 `DataServer/internal/handlers/server/pipeline/runtime_finalize.go`

Make the wait bounded and observable:
- `waitForAssets` currently delegates to
  `failures.WaitRuntimeFinalizationForAssets` and fails when the task becomes
  ineligible. Add a 15-minute TTL (same as `PrefetchIssueTTL`) and periodic
  re-check (`NotifyTaskUpdated` on evidence write).
- Log a single `finalize.commit_rejected` event with `{asset_id, reason,
  task_id, job_id}` right before `p.fail` for terminal admission errors, so
  the projection added in TP-10 shows the cause in the poll response.

Concretely, in `processOne` / `waitForAssets`:
```go
if errors.As(err, &pending) {
    return p.waitForAssets(ctx, candidate, pending) // pending -> retry wait
}
if errors.Is(err, errFinalizeAdmissionTerminal) {
    return p.failWithCause(ctx, candidate, "FINALIZE_ADMISSION_REJECTED", err)
}
```
where `failWithCause` writes the `finalize.commit_rejected` event and passes
the typed code to `FailRuntimeFinalization` (also fixes LEAN-03).

### 3.4 `DataServer/internal/store/sqlite_task_runtime_failure.go`

`failRuntimeFinalization` must persist the error code on the job row
(LEAN-03), and should reject a terminal admission only after the wait TTL has
expired. Add the TTL check around the `WAITING_ASSETS` state instead of
failing on the first miss.

### 3.5 Where finalize writes the asset evidence

The missing registration is produced by the worker evidence path. Add the
invariant in the same transaction where the finalized asset reference is
persisted: call `assets.EnsureAdmissionRecord(ctx, assetID, sha, size)` (a new
helper in `DataServer/internal/assets/registry.go`) so the registry row exists
with `Status = AssetStatusPending` before the task payload commits. The
worker's media evidence then promotes `PENDING → READY_WORKER` atomically.

```go
// new: internal/assets/registry.go
func (s *AssetService) EnsureAdmissionRecord(ctx context.Context, assetID, sha string, size int64) error {
    return s.repo.UpsertPending(ctx, assetID, sha, size)
}
```

## 4. Tests

- `asset_admission_test.go`: table test
  - registry missing + in-progress evidence → `PENDING_VERIFICATION`, pending
    error returned;
  - registry missing + no evidence → pending, not terminal;
  - `AssetStatusRejected` → terminal error with
    `FINALIZE_ADMISSION_REJECTED`;
  - stale identity → terminal.
- `runtime_finalize_test.go`: finalizer waits on `asset_registration_pending`,
  then succeeds on the second pass after evidence write.
- New `contract_finalize_admission_test.go`: end-to-end (submit → finalize →
  evidence → assemble) with a fake worker evidence writer; assert zero
  `asset_not_registered` terminal failures.

## 5. Acceptance criteria

- [ ] No new job fails with `asset_not_registered`; the asset waits up to the
      15-minute TTL and completes once evidence arrives.
- [ ] Terminal admission failures produce `error_code = FINALIZE_ADMISSION_REJECTED`
      and a `finalize.commit_rejected` event.
- [ ] `go vet ./...`, `go build ./...`, `go test -count=1 ./...` green.
- [ ] Live: rerun a failing job payload from 2026-12-23; it succeeds or waits,
      never fails immediately.

## 6. KPI

- FPY (SUCCEEDED / new jobs): 47% today → target ≥ 85%.
- Count of `finalized asset … not admitted` failures → 0.

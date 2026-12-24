# LEAN-03 (P0) — FAILED jobs lack `error_code` and `job_failed` events

**Priority:** P0
**Area:** Failure persistence (all terminal failure paths)
**Status:** open

## 1. Evidence

- 617 / 620 `FAILED` jobs in production have `error_code = ''` and
  `last_error = ''`.
- `job_events` has only 97 `job_failed` events for 620 FAILED jobs.
- Example terminal failure via runtime finalizer
  (`sqlite_task_runtime_failure.go:197`):
  ```sql
  UPDATE jobs SET status='FAILED', updated_at=?, revision=revision+1,
    error_message=?, failed_at=?, failed_by='' WHERE job_id=? ...
  ```
  — it never sets `error_code`, `last_error`, and the code is only written in
  the task payload as `runtime_finalize_error_code`.
- Another path, `jobs_repository_transitions.go:118`, hardcodes
  `error_code = 'JOB_FAILED_GENERIC'` but its event payload does not include
  an `error_code` key at all (`{"error": reason}`), breaking the journal
  contract used by the state projection (`enqueue_persistence.go`).
- Paths that bypass `job_failed` entirely leave no event (97 events vs 620
  failures).

## 2. Root cause (5 Whys)

1. Why can't operators classify failures? `jobs.error_code` is empty and
   `job_failed` events are missing.
2. Why is the code empty? The runtime-finalizer SQL update does not include
   `error_code`/`last_error`, and the repository transition writes a
   different shape.
3. Why do the SQL paths differ? Each failure writer hand-rolls its own
   `UPDATE jobs ...` and event payload; there is no shared helper.
4. Why no shared helper? Failure persistence evolved per feature (runtime
   finalize, contract failure, prefetch reconciliation, assembly retry)
   without a single terminal-transition function.
5. Why wasn't it caught? There is no invariant test scanning terminal failure
   writers or asserting the closed `error_code` vocabulary.

## 3. Structural fix

### 3.1 Single terminal-failure writer

Create `DataServer/internal/store/job_terminal_failure.go`:

```go
type JobFailure struct {
    JobID     string
    Code      string
    Message   string
    Cause     map[string]any
    Source    string // "runtime_finalize" | "contract" | "prefetch" | ...
}

// FailJobTx is the ONLY place allowed to flip jobs.status to FAILED.
// It writes jobs.error_code, jobs.error_message, jobs.last_error,
// jobs.failed_at, one job_history row, one job_failed event (with error_code),
// and the outbox EventJobFailed entry inside the caller's transaction.
func FailJobTx(ctx context.Context, tx *sql.Tx, d Dialect, f JobFailure) (bool, error)
```
Guard:
- `f.Code` must match `^[A-Z0-9_]{3,64}$`; empty → `JOB_FAILED_UNKNOWN` and
  log a WARN (never silent).
- Error message trimmed to 2048 bytes.
- `job_failed` payload always `{"error_code": f.Code, "error": f.Message,
  "source": f.Source, "cause": f.Cause}`.

### 3.2 Replace every hand-written failure UPDATE

Files to migrate to `FailJobTx`:
- `sqlite_task_runtime_failure.go:197` (`failRuntimeFinalization`) — pass the
  typed code from the runtime finalizer (e.g.
  `FINALIZE_ADMISSION_REJECTED`, `RUNTIME_ASSET_PREFETCH_TIMEOUT`,
  `RUNTIME_FINALIZE_FAILED`).
- `sqlite_task_contract_failure.go:72` — `TASK_CONTRACT_REJECTED` (keep the
  detail message; `code` argument already exists).
- `prefetch_terminal_reconcile.go:125` and `:331` —
  `ASSET_PREPARATION_FAILED` (already has code; route through helper so the
  event shape is identical).
- `jobs_repository_transitions.go:118` / `:214` — replace hardcoded
  `JOB_FAILED_GENERIC` with the caller-provided code (default
  `JOB_FAILED_UNKNOWN`), and include `error_code` in the event payload.

After migration, forbid new raw writers with a CI grep check in
`scripts/ci/check-architecture.sh`:
```bash
# no direct status='FAILED' job update outside job_terminal_failure.go
! grep -rn "UPDATE jobs SET status='FAILED'" DataServer/internal/store/*.go \
    | grep -v "job_terminal_failure.go"
```

### 3.3 Backfill migration

`DataServer/internal/store/migrations/sqlite/143_backfill_failed_job_error_code.sql`:

```sql
-- Derive error_code for historical FAILED jobs from journal events and the
-- runtime finalize payload; never guess, fall back to JOB_FAILED_UNKNOWN.
UPDATE jobs
SET error_code = COALESCE(
  (SELECT json_extract(e.raw_json,'$.error_code')
   FROM job_events e
   WHERE e.job_id = jobs.job_id AND e.event = 'job_failed'
   ORDER BY e.id DESC LIMIT 1),
  CASE
    WHEN error_message LIKE '%is not admitted%' THEN 'FINALIZE_ADMISSION_REJECTED'
    WHEN error_message LIKE '%source_range_out_of_bounds%' THEN 'PLAN_SOURCE_RANGE_OUT_OF_BOUNDS'
    WHEN error_message LIKE '%finalized plan exceeds verified media bounds%' THEN 'PLAN_BOUNDS_REJECTED'
    WHEN error_message LIKE '%were not finalized before the prepare TTL%' THEN 'RUNTIME_ASSET_PREFETCH_TIMEOUT'
    ELSE 'JOB_FAILED_UNKNOWN'
  END,
  'JOB_FAILED_UNKNOWN'
),
last_error = COALESCE(NULLIF(last_error,''), error_message)
WHERE status = 'FAILED' AND COALESCE(error_code,'') = '';
```
Add a test pinning migration 143 (same pattern as migration 142 in
`validation/handler_test.go`).

### 3.4 State projection

`DataServer/internal/handlers/server/pipeline/state_projection.go`: surface the
new `error_code` in `StateSnapshot.FinalizerCause` when present so M2M poll
returns the code, not a free-form string.

## 4. Tests

- `job_terminal_failure_test.go`: every terminal path writes
  `error_code`, `error_message`, `last_error`, `failed_at`, one `job_failed`
  event, and one outbox row in the same tx; rollback on missing code guard.
- `sqlite_task_runtime_failure_test.go`: assert `jobs.error_code ==
  "RUNTIME_FINALIZE_FAILED"`.
- Migration test for 143 on a legacy DB with an empty-code FAILED job.
- Architecture grep test in `scripts/ci/check-architecture.sh` green.

## 5. Acceptance criteria

- [ ] 100% of FAILED jobs have non-empty `error_code` (live query target:
      `SELECT COUNT(*) FROM jobs WHERE status='FAILED' AND COALESCE(error_code,'')=''`
      = 0).
- [ ] `job_failed` event count equals FAILED job count (within the retention
      window).
- [ ] Event payload always contains `error_code`.
- [ ] Full module gate green.

## 6. KPI

- Operator MTTR: from "read JSON journal" to direct code lookup.
- Unclassified failures: 617 → 0.

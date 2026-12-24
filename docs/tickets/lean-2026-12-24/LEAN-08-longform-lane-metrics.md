# LEAN-08 (P2) — No per-lane queue/WIP metrics for the longform lane (TP-12)

**Priority:** P2
**Area:** Scheduling / queue observability (`jobs.script_longform_max_concurrent`)
**Status:** open (TP-12)

## 1. Evidence

- `velox_queue_wait_ms` exists
  (`DataServer/internal/metrics/collector_scheduling.go:31`) but it is global,
  not per lane / per resource class.
- There is no `script_longform_max_concurrent` symbol in this repo
  (`grep` across `DataServer/` and `shared/` returns none): the lane limit
  and the 2-vs-3 lane decision live outside the Master (Producer config or
  operator choice) and are not observable from the Master.
- `jobs` table has `job_required_resource_class`, `job_required_temporal_mode`,
  `job_required_deterministic`, `job_required_cacheable`,
  `job_required_min_bandwidth_mbps`, but no lane dimension is used in
  scheduling metrics.
- Queue telemetry (`queue_telemetry.go`) only produces per-job snapshots for
  M2M poll.

Consequence: no data to decide 2 vs 3 longform lanes; `prefetch_max_concurrent`
is operator-configurable up to 127 with no lane cap (`api/admin_workers_mutations_validation.go:108`),
which is a Muri risk (LEAN-04/06).

## 2. Root cause (5 Whys)

1. Why no lane metrics? The scheduler constrains by resource class, not by
   workload lane.
2. Why no lane notion? The longform lane was introduced as an operator/config
   concept, never modeled in task graph metadata.
3. Why not modeled? `script_longform_max_concurrent` is a producer-side
   parameter and the Master was never given the lane identifier.
4. Why does it matter? Without lane dimension, waits and throughput cannot
   be attributed; the 2-vs-3 decision is anecdotal.
5. Why wasn't it caught? Metrics catalog
   (`shared/telemetry/schema/catalog.json`) was not extended with lane-scoped
   queue metrics.

## 3. Structural fix

### 3.1 Model the lane in the job/task

- `DataServer/internal/handlers/server/pipeline/intake_types.go` (SubmitJobRequest):
  add optional `"lane"` string (enum `default|longform`), default `default`.
- Persist on `jobs` via migration
  `146_job_lane.sql`:
  ```sql
  ALTER TABLE jobs ADD COLUMN lane TEXT NOT NULL DEFAULT 'default';
  CREATE INDEX IF NOT EXISTS idx_jobs_lane_status ON jobs(lane, status);
  ```
- Task spec payload carries the lane for worker placement
  (`DataServer/internal/grpcserver/handler_placement.go` payload projection).

### 3.2 Concurrency limit enforced in Master

- Add config `VELOX_MAX_CONCURRENT_LONGFORM` (default 2, validated 1..8) read
  in `DataServer/cmd/server/bootstrap*.go` and stored in runtime config.
- In `handler_placement.go` (lease claim loop) skip leasing a `longform` task
  when active longform leases ≥ limit; emit skip reason
  `lane_capacity` via the existing skip counter pattern.
- This makes the limit enforceable regardless of Producer settings (single
  source of truth).

### 3.3 Metrics

`shared/telemetry/schema/catalog.json` (the SSOT per AGENTS.md §6) — add:
- `queue.lane.depth` gauge `velox_queue_lane_depth{lane,state}`
- `queue.lane.wait_ms` histogram `velox_queue_lane_wait_ms{lane}`
- `queue.lane.throughput` counter `velox_lane_completed_total{lane}`
- `queue.lane.active` gauge `velox_lane_active{lane}`

Regenerate the catalog binding via `cmd/cataloggen` and pin freshness with
`scripts/ci/check-telemetry-catalog.sh`.

Implementation in `DataServer/internal/metrics/collector_scheduling.go` and
`DataServer/internal/store/sqlite_queue.go`:
- On task enqueue/claim/complete, record lane label.
- Snapshot gauge query: counts by `(lane,status)` from `jobs`
  (`SELECT lane, status, COUNT(*) ... GROUP BY lane,status`), cached on the
  metrics scrape interval.

### 3.4 Benchmark and decision

Write `docs/benchmarks/2026-12-longform-lanes.md`:
- 3-video Whack benchmark on Worker 57 with lane limit 2 and 3.
- Record p50/p95 queue wait, throughput/hour, worker CPU saturation, prefetch
  hit ratio, failure rate.
- Decide 2 vs 3 based on data; record the decision in the ticket and a comment
  in the config default.

### 3.5 Config guard

`DataServer/internal/handlers/server/api/admin_workers_mutations_validation.go`:
also validate `prefetch_max_concurrent` against the worker's lane budget (not
just 127), and expose the current lane setting in `GET /api/v1/admin/workers`.

## 4. Tests

- Scheduler test: 3 longform jobs, limit 2 → third not leased; after one
  completes, third leased.
- Metrics test: labels `lane` present on all four families; values match DB
  snapshot.
- Catalog freshness test via `scripts/ci/check-telemetry-catalog.sh`.
- Migration 146 test on legacy DB.

## 5. Acceptance criteria

- [ ] `velox_queue_lane_*` metrics exposed and scraped.
- [ ] Longform concurrency enforced by Master config.
- [ ] Benchmark doc merged with the 2-vs-3 decision and raw numbers.
- [ ] No global regression in queue wait.

## 6. KPI

- Longform queue wait p95 visible and within budget.
- Throughput per lane measured; WIP capped (no Muri).

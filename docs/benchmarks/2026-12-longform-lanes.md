# Longform lane benchmark (TP-12 / LEAN-08) — 2026-12-24

Status: plan + harness ready; numbers must be collected on Worker 57 with the
release that carries `jobs.lane` and `velox_queue_lane_*` metrics.

## Variables

- Lane limit: 2 vs 3 longform jobs concurrently.
- Fixture: 3 longform Whack jobs (same payload), one Worker (host_57_129_132_133).
- Metrics: `velox_queue_lane_wait_ms{lane="longform"}` p50/p95,
  `velox_lane_completed_total{lane="longform"}` per hour,
  `velox_lane_active{lane="longform"}`, worker CPU saturation,
  `prefetch.asset_failed` rate.

## Procedure

1. Deploy the build with `VELOX_MAX_CONCURRENT_LONGFORM=2`.
2. Submit 3 longform jobs back-to-back; record queue wait p50/p95 and wall
   time for the 3rd job.
3. Repeat with `VELOX_MAX_CONCURRENT_LONGFORM=3`.
4. Compare p95 wait, total wall time and failure rate; pick the setting with
   lower p95 wait at equal or better failure rate.

## Decision

Pending measurement. Default remains 2 until data shows 3 improves p95 wait
without increasing failures or worker CPU saturation above 80%.

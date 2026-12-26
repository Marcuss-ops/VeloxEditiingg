# Longform lane benchmark (TP-12 / LEAN-08) — 2026-12-24

Status: lane comparison still pending. The 24 Dec production sample is recorded
below as a baseline for phase attribution; it is not a 2-vs-3 lane benchmark.

## Production baseline — 2026-12-24

Read-only Master DB evidence for Whack100 v23 (`job_ba1a6794dfe60ac7`,
Worker/engine v1.4.100):

| Interval / phase | Measured time |
|---|---:|
| Job creation → first accepted attempt (asset prefetch) | 143 s |
| Worker attempt wall | 307.168 s |
| `worker.output/validate` | 300.007 s |
| Attempt completion → terminal job status | 47 s |

The final validation phase consumed practically the full five-minute FFprobe
deadline. The old command counted frames across every stream. Release 1.4.103
keeps the independent exact video-frame count but first reads metadata without
counting, then scans only the video stream for the exact count. Measure this
same phase after rollout before claiming a speedup.

The 24 Dec Whack batch jobs in this sample were stored with `lane=default`, so
the Master longform cap was not applied. The Producer must submit
`lane=longform` for those jobs before a lane-cap comparison is meaningful.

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

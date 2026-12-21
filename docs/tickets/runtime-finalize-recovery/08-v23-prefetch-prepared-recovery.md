# 08 — 287-asset prefetch evidence and unaccepted-task recovery

Priority: P0 · Master 51, Worker 57

Status: implementation in progress on `main`; targeted tests pass. Production
deployment and a new canary are still required.

## Live evidence from 2026-12-21

Job `job_84ddce54e7a699d1` required 287 logical assets. The Master had
`MEDIA_VERIFIED` identity rows for all 287 exact asset IDs, SHA-256 values,
sizes, and Worker 57 at approximately 16:18Z, but only 83 rows in
`job_required_asset_transfers`; the other 204 were reported as missing logical
evidence. The assembly task remained READY and had no attempt. This identifies
an association gap in the Master journal; it does not indicate that 204 source
objects were necessarily absent.

The Worker emitted per-asset `prefetch_prepared` events. The Master persisted
their verified media identity and updated the in-memory placement gate, then
returned before writing the job-scoped logical transfer row. Migration 203
could only repair older evidence when a matching `job_asset_refs` row existed;
it could not reconstruct these per-asset prepared events without that bridge.

One source-certification task remained LEASED with a PENDING attempt and no
`started_at`. Its lease was still inside the normal 30-minute execution TTL.
The runtime projection emitted `TASK_RUNTIME_DISAPPEARED` with
`heartbeat_missing`. The lease reaper only reclaimed expired leases, so a task
that was never accepted could reserve its slot until the longer execution TTL.

The job was cancelled at 16:30:47Z through the M2M cancellation route. The
existing `m2m_audit_log` row identifies `creator-77-master-04`, method POST,
path `/api/v1/jobs/job_84ddce54e7a699d1/cancel`, status 200, and source IP
`77.93.152.122`. Cancellation attribution therefore already exists in the
request audit log; no additional cancellation audit feature is needed for
this incident.

## Fixes

1. On a per-asset `prefetch_prepared` event with verified media metadata, write
   `job_required_asset_transfers` evidence in the same logical scope as the
   accepted manifest. Require exact job, task, task revision, asset ID, SHA,
   size, active job/task state, and a matching `MEDIA_VERIFIED` identity from
   the reporting worker. Use `evidence_source=prefetch_prepared`; this proves
   worker-local prepared bytes but does not increment actual downloads. Keep
   stronger `download` and `cache_hit` evidence on conflict. No schema
   migration is needed.
2. Extend the Master task lease reaper to reclaim a LEASED task after a
   two-minute start timeout only when the exact current attempt is still
   PENDING. Keep the existing 30-minute lease for accepted/running work. The
   existing atomic reap closes the pending attempt, clears the stale lease,
   applies the retry budget, and uses the existing CAS fence against late
   accepts or renewals. Log `start_timeout` separately from `lease_expired`.
3. Keep Worker 57 heartbeat and media verification behavior unchanged unless
   the new canary shows an additional worker-side defect. The live evidence
   shows a missing Master association and a task that was never accepted; it
   does not establish a general worker crash.

## Verification

- Regression test: one prepared event becomes one verified logical row, does
  not count as a new download, and is refused when the task does not belong to
  the job.
- Lease test: an old PENDING attempt with a future execution lease is requeued
  after the start timeout and closed as `TIMED_OUT`; a fresh lease remains
  unchanged.
- Store, gRPC server, and taskgraph packages passed before the final logging
  refinement. The affected store regression tests were rerun afterward and
  passed.
- A new canary should confirm `verified_logical=287`,
  `missing_evidence=0`, assembly starts, and the final MP4 is delivered with
  its checksum verified.

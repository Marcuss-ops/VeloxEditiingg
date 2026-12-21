# Runtime FINALIZE recovery

Status: complete (code) as of v1.4.93 (2026-12-21). Core P0 fix deployed; Garlasco 01 canary passed on 2026-12-19. Ticket 07 (R1–R7) landed across v1.4.90–v1.4.93: BUILD_INFO SSOT, probe level + coalescing, audio facts (proto 37–39, migration 197, admission profile + track rules), job-scoped asset transfers (194–199, 203), FINALIZE-key lookup + blocking_reason (200–201, admin mirror), phase timings + `velox_job_phase_duration_seconds` (202), limiter enforcement tests + heartbeat effective limits. The only open item is operational: the 1→2→3 concurrency benchmark on Worker 57 and the Producer 77 "lookup before retry" client change.

## Order

1. [Unified asset admission](01-unified-asset-admission.md) — deployed and exercised by the canary.
2. [Worker verified media metadata](02-worker-verified-media-metadata.md) — closed: identity, format/codecs, duration, dimensions, sample rate, channels and audio track count persisted and compared against the plan profile.
3. [Durable FINALIZE asset wait](03-finalize-prefetch-race.md) — deployed and exercised by the canary.
4. [Durable job asset references](04-durable-job-asset-references.md) — closed: logical transfer rows, explicit cache-hit evidence, no-delete ingest and `/prefetch` evidence counters.
5. [Failed job recovery](05-failed-job-recovery.md) — tracked recovery deployed and used for the successful canary attempt.
6. [Garlasco 01 regression canary](06-garlasco01-regression-canary.md) — output assembled, admitted, and delivered to Drive.
7. [Residual remediation plan](07-residual-remediation-plan.md) — the plan written at `234ba0be` (v1.4.90); see its “Resolution status” section for the commit that closes each R1–R7.

## Release invariant

FINALIZE may dispatch only when each required asset is `READY_LOCAL`, `READY_EXTERNAL`, or `READY_WORKER`. `PENDING_VERIFICATION` is persisted and retried asynchronously. Conflicting identity, corrupt bytes, invalid media, or incompatible timeline is terminal. A worker's prefetch state is availability evidence only; it is not content or media-integrity evidence.

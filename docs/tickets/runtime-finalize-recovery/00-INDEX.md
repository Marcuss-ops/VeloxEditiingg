# Runtime FINALIZE recovery

Status: v1.4.93 core work is deployed, with a follow-up regression from the 2026-12-21 287-asset canary documented in [ticket 08](08-v23-prefetch-prepared-recovery.md). The canary found that individual `prefetch_prepared` events updated worker identity evidence but did not persist the job-scoped logical asset association; it also exposed a claimed task that remained LEASED/PENDING past the proposed start deadline. Ticket 08 is implemented in the current worktree and awaits release/deployment plus a fresh canary. Cancellation attribution already exists in `m2m_audit_log`; the live record names the authenticated client, so it is not an open code gap.

## Order

1. [Unified asset admission](01-unified-asset-admission.md) — deployed and exercised by the canary.
2. [Worker verified media metadata](02-worker-verified-media-metadata.md) — closed: identity, format/codecs, duration, dimensions, sample rate, channels and audio track count persisted and compared against the plan profile.
3. [Durable FINALIZE asset wait](03-finalize-prefetch-race.md) — deployed and exercised by the canary.
4. [Durable job asset references](04-durable-job-asset-references.md) — closed: logical transfer rows, explicit cache-hit evidence, no-delete ingest and `/prefetch` evidence counters.
5. [Failed job recovery](05-failed-job-recovery.md) — tracked recovery deployed and used for the successful canary attempt.
6. [Garlasco 01 regression canary](06-garlasco01-regression-canary.md) — output assembled, admitted, and delivered to Drive.
7. [Residual remediation plan](07-residual-remediation-plan.md) — the plan written at `234ba0be` (v1.4.90); see its “Resolution status” section for the commit that closes each R1–R7.
8. [287-asset prefetch and start-timeout regression](08-v23-prefetch-prepared-recovery.md) — current follow-up for Master 51 / Worker 57.

## Release invariant

FINALIZE may dispatch only when each required asset is `READY_LOCAL`, `READY_EXTERNAL`, or `READY_WORKER`. `PENDING_VERIFICATION` is persisted and retried asynchronously. Conflicting identity, corrupt bytes, invalid media, or incompatible timeline is terminal. A worker's prefetch state is availability evidence only; it is not content or media-integrity evidence.

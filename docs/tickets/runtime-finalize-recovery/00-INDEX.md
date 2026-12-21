# Runtime FINALIZE recovery

Status: core P0 fix deployed; Garlasco 01 canary passed on 2026-12-19. Tickets 02 and 04 retain follow-up work for richer audio facts and complete per-asset transfer/cache references. The live canary evidence and exact residual are in ticket 06.

## Order

1. [Unified asset admission](01-unified-asset-admission.md) — deployed and exercised by the canary.
2. [Worker verified media metadata](02-worker-verified-media-metadata.md) — identity and core media facts deployed; sample rate/channel evidence remains a follow-up.
3. [Durable FINALIZE asset wait](03-finalize-prefetch-race.md) — deployed and exercised by the canary.
4. [Durable job asset references](04-durable-job-asset-references.md) — manifest is durable; one required asset lacks an explicit job-to-transfer reference.
5. [Failed job recovery](05-failed-job-recovery.md) — tracked recovery deployed and used for the successful canary attempt.
6. [Garlasco 01 regression canary](06-garlasco01-regression-canary.md) — output assembled, admitted, and delivered to Drive.
7. [Residual remediation plan](07-residual-remediation-plan.md) — every problem still present at `234ba0be` (v1.4.90) with the complete file-by-file fix: `BUILD_INFO` drift, probe level/coalescing, audio facts outside the JSON blob, lossy/cross-job asset references, missing idempotency lookup, uncorrelated phase timings, limiter verification.

## Release invariant

FINALIZE may dispatch only when each required asset is `READY_LOCAL`, `READY_EXTERNAL`, or `READY_WORKER`. `PENDING_VERIFICATION` is persisted and retried asynchronously. Conflicting identity, corrupt bytes, invalid media, or incompatible timeline is terminal. A worker's prefetch state is availability evidence only; it is not content or media-integrity evidence.

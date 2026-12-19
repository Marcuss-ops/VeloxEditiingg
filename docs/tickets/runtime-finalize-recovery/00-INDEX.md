# Runtime FINALIZE recovery

Status: open. These tickets capture the required end-to-end correction for worker-owned runtime assets. The release gate is ticket 03 plus the media evidence contract in ticket 02; ticket 01 alone is not a sufficient fix.

## Order

1. [Unified asset admission](01-unified-asset-admission.md)
2. [Worker verified media metadata](02-worker-verified-media-metadata.md)
3. [Durable FINALIZE asset wait](03-finalize-prefetch-race.md)
4. [Durable job asset references](04-durable-job-asset-references.md)
5. [Failed job recovery](05-failed-job-recovery.md)
6. [Garlasco 01 regression canary](06-garlasco01-regression-canary.md)

## Release invariant

FINALIZE may dispatch only when each required asset is `READY_LOCAL`, `READY_EXTERNAL`, or `READY_WORKER`. `PENDING_VERIFICATION` is persisted and retried asynchronously. Conflicting identity, corrupt bytes, invalid media, or incompatible timeline is terminal. A worker's prefetch state is availability evidence only; it is not content or media-integrity evidence.

# 04 — Durable job asset references

Priority: P1 · High

## Required change

Persist the required asset manifest from the accepted compiled plan in Master-owned task/job state. Project its asset-to-transfer association into `job_asset_refs` when a transfer is observed or linked. Keep these records distinct: job manifest (obligations), identity catalog (verified content), `worker_asset_downloads` (transfer state), and `job_asset_refs` (job-transfer relation).

Worker progress remains useful for transfer telemetry but is not the authoritative source of required assets. Reconciliation must rebuild missing references from the manifest and latest transfer state without erasing shared-job references.

## Acceptance

- Accepted jobs retain required references even if worker telemetry is delayed or lost.
- Multiple jobs sharing one transfer retain all references.
- Stale progress cannot delete unrelated job references.
- Job inspect can reconcile every required asset to a transfer or explicit cache hit.

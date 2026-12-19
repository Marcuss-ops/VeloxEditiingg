# 04 — Durable job asset references

Priority: P1 · High

Status: partially deployed. The accepted manifest is persisted in `job_required_assets`; live canary telemetry populated 305 `job_asset_refs` for 165 required assets. One required cached fragment had no explicit job-to-transfer row and needs reconciliation coverage.

## Required change

Persist the required asset manifest from the accepted compiled plan in Master-owned task/job state. Project its asset-to-transfer association into `job_asset_refs` when a transfer is observed or linked. Keep these records distinct: job manifest (obligations), identity catalog (verified content), `worker_asset_downloads` (transfer state), and `job_asset_refs` (job-transfer relation).

Worker progress remains useful for transfer telemetry but is not the authoritative source of required assets. Reconciliation must rebuild missing references from the manifest and latest transfer state without erasing shared-job references.

## Acceptance

- Accepted jobs retain required references even if worker telemetry is delayed or lost.
- Multiple jobs sharing one transfer retain all references.
- Stale progress cannot delete unrelated job references.
- Job inspect can reconcile every required asset to a transfer or explicit cache hit.

## Live canary follow-up

For `job_12bcee1f86944f84`, the manifest contains 165 assets and 305 job references. Worker 57 reported 165/165 asset cache hits, and the sole unmatched manifest item had a fresh `MEDIA_VERIFIED` worker identity for the exact SHA and size. Its `job_asset_refs` row is absent, so the per-asset relation is not fully proven in the Master journal. Keep this ticket open until reconciliation records either the transfer relation or an explicit cache-hit association for every required asset.

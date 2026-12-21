# 04 — Durable job asset references

Priority: P1 · High

Status: closed (v1.4.93, 2026-12-21). The accepted manifest is persisted in `job_required_assets`; the logical relation `job_required_asset_transfers` carries download, cache-hit and verified evidence; `/prefetch` reports `asset_evidence` counters (`required_logical`, `verified_logical`, `unique_content`, `missing_evidence`, `actual_downloads`, `missing_asset_ids`).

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

## Resolution (2026-12-21)

- **Schema**: `194_job_required_assets`, `195_job_required_asset_transfers`, `196_backfill_required_asset_transfers`, `198_job_required_asset_transfer_evidence` (evidence source/timestamps/generation, index), `199_reconcile_required_asset_transfers_job_scoped` (removes the cross-job SHA join and re-derives job-scoped evidence), `203_repair_orphaned_transfer_evidence` (repairs rows whose legacy download carries no task binding, using the job's own `job_asset_refs` as the bridge — never another job's data; cache hits still require a `MEDIA_VERIFIED` identity for the exact asset+sha+size+worker).
- **Ingest** (`IngestAssetDownloadProgress`): no implicit DELETE; upserts only the `jobRefs` present in the message, generation-guarded, and ignores stale checkpoints. A progress message for job A can never delete job B's references (pinned by `TestIngestAssetDownloadProgressUpsertsLatestAndRetainsSharedJobRefs`).
- **Recovery reconciliation** (`reconcileJobAssetRefsFromManifest`): binds the download to a task owned by the same job (`d.task_id = t.task_id`) and scopes the refs to the job.
- **Diagnostics**: `ListPrefetchDownloadRecords` drives from the manifest, keeps the logical/manifest asset id primary with the physical content hash as `source_asset_id`, and falls back to `job_asset_refs` for jobs predating the manifest. `PrefetchAssetEvidence` computes the counters above (`TestPrefetchDownloadRecordsPreferManifestLogicalEvidence` pins 2 logical ids on 1 content hash → `required_logical=2, unique_content=1, verified_logical=1, missing_evidence=1`).
- **Identity conflicts**: an incoming `matched_sha256` that differs from the stored one for the same `(job_id, asset_id)` aborts the transaction and logs `asset_transfer_identity_conflict`.

ALTER TABLE job_required_asset_transfers ADD COLUMN evidence_source TEXT NOT NULL DEFAULT 'download';
ALTER TABLE job_required_asset_transfers ADD COLUMN verified_at TEXT NOT NULL DEFAULT '';
ALTER TABLE job_required_asset_transfers ADD COLUMN transfer_generation INTEGER NOT NULL DEFAULT 0;
ALTER TABLE job_required_asset_transfers ADD COLUMN job_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE job_required_asset_transfers ADD COLUMN task_id TEXT NOT NULL DEFAULT '';

ALTER TABLE job_asset_refs ADD COLUMN transfer_generation INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_job_required_asset_transfers_sha
    ON job_required_asset_transfers(job_id, matched_sha256);

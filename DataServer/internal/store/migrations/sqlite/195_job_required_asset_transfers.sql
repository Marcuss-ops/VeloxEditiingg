CREATE TABLE IF NOT EXISTS job_required_asset_transfers (
    job_id          TEXT NOT NULL,
    asset_id        TEXT NOT NULL,
    worker_id       TEXT NOT NULL,
    asset_key       TEXT NOT NULL,
    transfer_id     TEXT NOT NULL DEFAULT '',
    matched_sha256  TEXT NOT NULL CHECK(length(matched_sha256) = 64),
    created_at      TEXT NOT NULL,
    PRIMARY KEY (job_id, asset_id, worker_id, asset_key),
    FOREIGN KEY (job_id, asset_id) REFERENCES job_required_assets(job_id, asset_id)
);

CREATE INDEX IF NOT EXISTS idx_job_required_asset_transfers_lookup
    ON job_required_asset_transfers(job_id, worker_id, asset_key);

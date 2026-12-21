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

INSERT INTO job_required_asset_transfers
    (job_id, asset_id, worker_id, asset_key, transfer_id, matched_sha256, created_at)
SELECT r.job_id, r.asset_id, d.worker_id, d.asset_key, d.transfer_id, LOWER(r.sha256), d.received_at
  FROM job_required_assets r
  JOIN job_asset_refs refs ON refs.job_id = r.job_id
  JOIN worker_asset_downloads d
    ON d.worker_id = refs.worker_id AND d.asset_key = refs.asset_key
   AND LOWER(d.sha256) = LOWER(r.sha256)
 WHERE d.hash_verified = 1 AND d.state IN ('READY', 'CACHE_HIT')
ON CONFLICT(job_id, asset_id, worker_id, asset_key) DO NOTHING;

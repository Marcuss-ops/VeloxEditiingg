CREATE TABLE IF NOT EXISTS job_required_assets (
    job_id          TEXT NOT NULL,
    asset_id        TEXT NOT NULL,
    sha256          TEXT NOT NULL CHECK(length(sha256) = 64),
    size_bytes      INTEGER NOT NULL CHECK(size_bytes > 0),
    kind            TEXT NOT NULL,
    paths_json      TEXT NOT NULL DEFAULT '[]',
    manifest_sha256 TEXT NOT NULL CHECK(length(manifest_sha256) = 64),
    created_at      TEXT NOT NULL,
    PRIMARY KEY (job_id, asset_id),
    FOREIGN KEY (job_id) REFERENCES jobs(job_id)
);

CREATE INDEX IF NOT EXISTS idx_job_required_assets_manifest
    ON job_required_assets(job_id, manifest_sha256);

ALTER TABLE asset_prewarm_requests ADD COLUMN expires_at TEXT NOT NULL DEFAULT '';
ALTER TABLE asset_prewarm_requests ADD COLUMN expired_at TEXT NOT NULL DEFAULT '';

UPDATE asset_prewarm_requests
SET expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', created_at, '+45 minutes')
WHERE expires_at = '';

CREATE INDEX IF NOT EXISTS idx_asset_prewarm_expiry
    ON asset_prewarm_requests(state, expires_at);

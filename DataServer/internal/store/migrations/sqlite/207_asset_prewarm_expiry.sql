ALTER TABLE asset_prewarm_requests ADD COLUMN expires_at TEXT NOT NULL DEFAULT '';

UPDATE asset_prewarm_requests
SET expires_at = DATETIME(created_at, '+45 minutes')
WHERE expires_at = '';

ALTER TABLE asset_prewarm_request_items RENAME TO asset_prewarm_request_items_before_expiry;
DROP INDEX IF EXISTS idx_asset_prewarm_owner_created;
ALTER TABLE asset_prewarm_requests RENAME TO asset_prewarm_requests_before_expiry;

CREATE TABLE asset_prewarm_requests (
  request_id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL,
  owner_client_id TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','EXPIRED')),
  item_count INTEGER NOT NULL CHECK (item_count > 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  expires_at TEXT NOT NULL DEFAULT ''
);

INSERT INTO asset_prewarm_requests
    (request_id, worker_id, owner_client_id, request_hash, state, item_count, created_at, updated_at, expires_at)
SELECT request_id, worker_id, owner_client_id, request_hash, state, item_count, created_at, updated_at, expires_at
FROM asset_prewarm_requests_before_expiry;

CREATE TABLE asset_prewarm_request_items (
  request_id TEXT NOT NULL REFERENCES asset_prewarm_requests(request_id) ON DELETE CASCADE,
  asset_sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes > 0),
  kind TEXT NOT NULL,
  certify_video INTEGER NOT NULL DEFAULT 0 CHECK (certify_video IN (0,1)),
  state TEXT NOT NULL CHECK (state IN ('QUEUED','READY','CERTIFIED','FAILED','EXPIRED')),
  error_code TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL,
  PRIMARY KEY (request_id, asset_sha256)
);

INSERT INTO asset_prewarm_request_items
    (request_id, asset_sha256, size_bytes, kind, certify_video, state, error_code, updated_at)
SELECT request_id, asset_sha256, size_bytes, kind, certify_video, state, error_code, updated_at
FROM asset_prewarm_request_items_before_expiry;

DROP TABLE asset_prewarm_request_items_before_expiry;
DROP TABLE asset_prewarm_requests_before_expiry;

CREATE INDEX idx_asset_prewarm_owner_created
  ON asset_prewarm_requests(owner_client_id, created_at DESC, request_id);
CREATE INDEX idx_asset_prewarm_expiry
  ON asset_prewarm_requests(state, expires_at);

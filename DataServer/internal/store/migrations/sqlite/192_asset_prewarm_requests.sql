CREATE TABLE IF NOT EXISTS asset_prewarm_requests (
  request_id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL,
  owner_client_id TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('QUEUED','RUNNING','SUCCEEDED','FAILED')),
  item_count INTEGER NOT NULL CHECK (item_count > 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS asset_prewarm_request_items (
  request_id TEXT NOT NULL REFERENCES asset_prewarm_requests(request_id) ON DELETE CASCADE,
  asset_sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL CHECK (size_bytes > 0),
  kind TEXT NOT NULL,
  certify_video INTEGER NOT NULL DEFAULT 0 CHECK (certify_video IN (0,1)),
  state TEXT NOT NULL CHECK (state IN ('QUEUED','READY','CERTIFIED','FAILED')),
  error_code TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL,
  PRIMARY KEY (request_id, asset_sha256)
);

CREATE INDEX IF NOT EXISTS idx_asset_prewarm_owner_created
  ON asset_prewarm_requests(owner_client_id, created_at DESC, request_id);

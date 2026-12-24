-- LEAN-08: workload lane dimension on jobs for per-lane queue metrics/limits.
ALTER TABLE jobs ADD COLUMN lane TEXT NOT NULL DEFAULT 'default';
CREATE INDEX IF NOT EXISTS idx_jobs_lane_status ON jobs(lane, status);

-- LEAN-09: asset-level failure ledger used to trip quarantine after repeated
-- deterministic failures (asset_quarantine is also expressed as
-- assets.status='QUARANTINED').
CREATE TABLE IF NOT EXISTS asset_quarantine (
  asset_id TEXT PRIMARY KEY,
  reason TEXT NOT NULL,
  failures INTEGER NOT NULL DEFAULT 0,
  first_failed_at TEXT NOT NULL,
  quarantined_at TEXT NOT NULL,
  expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_asset_quarantine_expires ON asset_quarantine(expires_at);

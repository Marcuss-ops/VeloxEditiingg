-- Preserve an upstream Content-Range sample with the worker's HTTP status.
-- Empty remains the valid value for full-body and pre-upgrade checkpoints.
ALTER TABLE worker_asset_downloads
    ADD COLUMN content_range TEXT NOT NULL DEFAULT '';

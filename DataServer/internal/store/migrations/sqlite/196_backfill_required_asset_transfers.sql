-- Reconstruct logical asset uses for verified transfers recorded before
-- job_required_asset_transfers existed. One physical transfer may satisfy
-- multiple logical assets with identical bytes.
INSERT INTO job_asset_refs
    (job_id,worker_id,asset_key,transfer_id,asset_id,role,scene_ids_json,task_id,created_at)
SELECT r.job_id,d.worker_id,d.asset_key,d.transfer_id,r.asset_id,r.kind,'[]',d.task_id,datetime('now')
  FROM job_required_assets r
  JOIN worker_asset_downloads d ON LOWER(d.sha256)=LOWER(r.sha256)
 WHERE d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
ON CONFLICT(job_id,worker_id,asset_key) DO NOTHING;

INSERT INTO job_required_asset_transfers
    (job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at)
SELECT r.job_id,r.asset_id,d.worker_id,d.asset_key,d.transfer_id,LOWER(r.sha256),datetime('now')
  FROM job_required_assets r
  JOIN worker_asset_downloads d ON LOWER(d.sha256)=LOWER(r.sha256)
 WHERE d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
ON CONFLICT(job_id,asset_id,worker_id,asset_key) DO UPDATE SET
    transfer_id=excluded.transfer_id,
    matched_sha256=excluded.matched_sha256,
    created_at=excluded.created_at;

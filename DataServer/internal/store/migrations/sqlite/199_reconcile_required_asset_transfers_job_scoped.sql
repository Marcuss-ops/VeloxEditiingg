-- Remove transfer-derived associations that cannot be tied to a task owned by
-- the same job. Migration 196 joined globally by SHA and could cross jobs.
DELETE FROM job_required_asset_transfers
 WHERE evidence_source='download'
   AND NOT EXISTS (
       SELECT 1 FROM tasks t
       JOIN worker_asset_downloads d ON d.task_id=t.task_id
       WHERE t.job_id=job_required_asset_transfers.job_id
         AND d.worker_id=job_required_asset_transfers.worker_id
         AND d.asset_key=job_required_asset_transfers.asset_key
         AND LOWER(d.sha256)=LOWER(job_required_asset_transfers.matched_sha256)
         AND d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
   );

INSERT INTO job_asset_refs
    (job_id,worker_id,asset_key,transfer_id,asset_id,role,scene_ids_json,task_id,created_at,transfer_generation)
SELECT r.job_id,d.worker_id,d.asset_key,d.transfer_id,r.asset_id,r.kind,'[]',d.task_id,datetime('now'),d.transfer_generation
  FROM job_required_assets r
  JOIN tasks t ON t.job_id=r.job_id
  JOIN worker_asset_downloads d ON d.task_id=t.task_id AND LOWER(d.sha256)=LOWER(r.sha256)
 WHERE d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
   AND (d.cache_hit=0 OR EXISTS (
       SELECT 1 FROM asset_identity_catalog i
        WHERE i.asset_id=r.asset_id AND LOWER(i.sha256)=LOWER(r.sha256)
          AND i.size_bytes=r.size_bytes AND i.worker_id=d.worker_id
          AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1
   ))
ON CONFLICT(job_id,worker_id,asset_key) DO UPDATE SET
    transfer_id=excluded.transfer_id,asset_id=excluded.asset_id,role=excluded.role,
    task_id=excluded.task_id,transfer_generation=excluded.transfer_generation
WHERE excluded.transfer_generation>=job_asset_refs.transfer_generation;

INSERT INTO job_required_asset_transfers
    (job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at,evidence_source,verified_at,transfer_generation,job_revision,task_id)
SELECT r.job_id,r.asset_id,d.worker_id,d.asset_key,d.transfer_id,LOWER(r.sha256),datetime('now'),
       CASE WHEN d.cache_hit=1 THEN 'cache_hit' ELSE 'download' END,
       datetime('now'),d.transfer_generation,0,d.task_id
  FROM job_required_assets r
  JOIN tasks t ON t.job_id=r.job_id
  JOIN worker_asset_downloads d ON d.task_id=t.task_id AND LOWER(d.sha256)=LOWER(r.sha256)
 WHERE d.hash_verified=1 AND d.state IN ('READY','CACHE_HIT')
   AND (d.cache_hit=0 OR EXISTS (
       SELECT 1 FROM asset_identity_catalog i
        WHERE i.asset_id=r.asset_id AND LOWER(i.sha256)=LOWER(r.sha256)
          AND i.size_bytes=r.size_bytes AND i.worker_id=d.worker_id
          AND i.verification_status='MEDIA_VERIFIED' AND i.media_metadata_verified=1
   ))
ON CONFLICT(job_id,asset_id,worker_id,asset_key) DO UPDATE SET
    transfer_id=excluded.transfer_id,created_at=excluded.created_at,
    evidence_source=excluded.evidence_source,verified_at=excluded.verified_at,
    transfer_generation=excluded.transfer_generation,task_id=excluded.task_id
WHERE excluded.matched_sha256=job_required_asset_transfers.matched_sha256
  AND excluded.transfer_generation>=job_required_asset_transfers.transfer_generation;

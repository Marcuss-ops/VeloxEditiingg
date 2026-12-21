-- Migration 199 dropped transfer-derived associations that could not be tied
-- to a task owned by the same job at upgrade time. A download row written
-- before task binding existed (worker_asset_downloads.task_id empty) can
-- never satisfy that join, so an in-flight job would lose completed evidence
-- until the worker sends another progress message.
--
-- job_asset_refs is job-scoped by construction: the worker reports it under
-- the job whose own task performed the transfer. It is therefore a safe
-- bridge for exactly that gap — re-derive the download-evidence transfer
-- rows for jobs whose own ref points at a hash-verified READY/CACHE_HIT
-- download that carries no task binding. Cache hits still require a
-- MEDIA_VERIFIED identity for the exact asset+sha+size+worker, so a cache
-- flag alone never becomes content evidence.

INSERT INTO job_required_asset_transfers
    (job_id,asset_id,worker_id,asset_key,transfer_id,matched_sha256,created_at,evidence_source,verified_at,transfer_generation,job_revision,task_id)
SELECT r.job_id,r.asset_id,d.worker_id,d.asset_key,d.transfer_id,LOWER(r.sha256),datetime('now'),
       CASE WHEN d.cache_hit=1 THEN 'cache_hit' ELSE 'download' END,
       datetime('now'),d.transfer_generation,0,
       COALESCE(NULLIF(d.task_id,''),ref.task_id)
  FROM job_required_assets r
  JOIN worker_asset_downloads d
    ON LOWER(d.sha256)=LOWER(r.sha256) AND TRIM(COALESCE(d.task_id,''))=''
  JOIN job_asset_refs ref
    ON ref.job_id=r.job_id AND ref.worker_id=d.worker_id AND ref.asset_key=d.asset_key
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

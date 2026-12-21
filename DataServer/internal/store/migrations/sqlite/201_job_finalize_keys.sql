CREATE TABLE IF NOT EXISTS job_finalize_keys (
    idempotency_key TEXT PRIMARY KEY,
    job_id          TEXT NOT NULL,
    task_id         TEXT NOT NULL,
    plan_sha256     TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_job_finalize_keys_job ON job_finalize_keys(job_id);

INSERT OR IGNORE INTO job_finalize_keys(idempotency_key,job_id,task_id,plan_sha256,created_at)
SELECT json_extract(s.payload_json,'$.runtime_finalize_idempotency_key'),t.job_id,t.task_id,
       COALESCE(json_extract(s.payload_json,'$.compiled_render_plan_sha256'),''),t.created_at
  FROM tasks t JOIN task_specs s ON s.task_id=t.task_id
 WHERE COALESCE(json_extract(s.payload_json,'$.runtime_finalize_idempotency_key'),'')<>'';

-- LEAN-03: every terminal FAILED job must carry an error_code and an indexed
-- job_events lookup path. Historical rows derive the code from the journal or
-- from the canonical operator-visible message; unknown causes stay explicit.
UPDATE jobs
SET error_code = CASE
  WHEN COALESCE(error_code, '') <> '' THEN error_code
  WHEN EXISTS (
    SELECT 1 FROM job_events e
    WHERE e.job_id = jobs.job_id AND e.event = 'job_failed'
  ) THEN COALESCE((
    SELECT NULLIF(TRIM(json_extract(e.raw_json, '$.error_code')), '')
    FROM job_events e
    WHERE e.job_id = jobs.job_id AND e.event = 'job_failed'
    ORDER BY e.id DESC LIMIT 1
  ), 'JOB_FAILED_UNKNOWN')
  WHEN COALESCE(error_message, '') LIKE '%is not admitted%' THEN 'FINALIZE_ADMISSION_REJECTED'
  WHEN COALESCE(error_message, '') LIKE '%source_range_out_of_bounds%' THEN 'PLAN_SOURCE_RANGE_OUT_OF_BOUNDS'
  WHEN COALESCE(error_message, '') LIKE '%exceeds verified media bounds%' THEN 'PLAN_BOUNDS_REJECTED'
  WHEN COALESCE(error_message, '') LIKE '%were not finalized before the prepare TTL%' THEN 'RUNTIME_ASSET_PREFETCH_TIMEOUT'
  ELSE 'JOB_FAILED_UNKNOWN'
END,
last_error = COALESCE(NULLIF(last_error, ''), error_message)
WHERE status = 'FAILED' AND COALESCE(error_code, '') = '';

CREATE INDEX IF NOT EXISTS idx_job_events_job_event ON job_events(job_id, event);

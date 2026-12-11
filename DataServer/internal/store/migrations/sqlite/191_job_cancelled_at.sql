-- Persist the time a job entered the CANCELLED terminal state separately
-- from the generic completion timestamp.
ALTER TABLE jobs ADD COLUMN cancelled_at TEXT NOT NULL DEFAULT '';

UPDATE jobs
   SET cancelled_at = COALESCE(NULLIF(completed_at, ''), NULLIF(updated_at, ''), NULLIF(created_at, ''), '')
 WHERE UPPER(COALESCE(status, '')) IN ('CANCELLED', 'CANCELED')
   AND cancelled_at = '';

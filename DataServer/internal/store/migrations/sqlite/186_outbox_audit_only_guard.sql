-- Audit-only lifecycle facts must never re-enter the dispatcher queue.
-- Migration 185 drained existing PENDING/PROCESSING rows. Preserve historic
-- FAILED rows for incident analysis while rejecting new claimable rows.
CREATE TRIGGER IF NOT EXISTS trg_outbox_audit_only_insert
BEFORE INSERT ON outbox_events
FOR EACH ROW
WHEN NEW.event_type IN ('ARTIFACT_QUARANTINED', 'commit_protocol.committed', 'commit_protocol.expired')
 AND (NEW.status IN ('PENDING', 'PROCESSING')
      OR (NEW.status = 'PROCESSED' AND NEW.processed_at IS NULL))
BEGIN SELECT RAISE(ABORT, 'outbox audit-only events must be PROCESSED with processed_at'); END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_audit_only_update
BEFORE UPDATE OF status, event_type, processed_at ON outbox_events
FOR EACH ROW
WHEN NEW.event_type IN ('ARTIFACT_QUARANTINED', 'commit_protocol.committed', 'commit_protocol.expired')
 AND (NEW.status IN ('PENDING', 'PROCESSING')
      OR (NEW.status = 'PROCESSED' AND NEW.processed_at IS NULL))
BEGIN SELECT RAISE(ABORT, 'outbox audit-only events cannot be claimable'); END;

-- Repair audit rows written without event_id by the old quarantine producer.
-- Preserve their original created_at: artifact retention uses that timestamp.
UPDATE outbox_events
SET event_id = 'legacy-outbox-' || rowid,
    status = CASE WHEN event_type = 'ARTIFACT_QUARANTINED' THEN 'PROCESSED' ELSE status END,
    processed_at = CASE WHEN event_type = 'ARTIFACT_QUARANTINED' THEN created_at ELSE processed_at END
WHERE event_id IS NULL OR trim(event_id) = '';

-- SQLite permits NULL in a TEXT PRIMARY KEY on a rowid table. Reject new
-- unclaimable events without rewriting the applied 026 migration.
CREATE TRIGGER IF NOT EXISTS trg_outbox_events_event_id_insert BEFORE INSERT ON outbox_events FOR EACH ROW WHEN NEW.event_id IS NULL OR trim(NEW.event_id) = '' BEGIN SELECT RAISE(ABORT, 'outbox_events.event_id is required'); END;

CREATE TRIGGER IF NOT EXISTS trg_outbox_events_event_id_update BEFORE UPDATE OF event_id ON outbox_events FOR EACH ROW WHEN NEW.event_id IS NULL OR trim(NEW.event_id) = '' BEGIN SELECT RAISE(ABORT, 'outbox_events.event_id is required'); END;

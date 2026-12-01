package migrations

import (
	_ "embed"
	"testing"
)

//go:embed sqlite/186_outbox_audit_only_guard.sql
var outboxMigration186 string

func TestMigration186RejectsNewClaimableAuditFacts(t *testing.T) {
	db := openTestDB(t)
	applyMigrationSQL(t, db, outboxMigration026For185)
	applyMigrationSQL(t, db, outboxMigration120For185)
	applyMigrationSQL(t, db, outboxMigration184For185)
	applyMigrationSQL(t, db, outboxMigration185)
	applyMigrationSQL(t, db, outboxMigration186)

	for _, eventType := range []string{"ARTIFACT_QUARANTINED", "commit_protocol.committed", "commit_protocol.expired"} {
		if _, err := db.Exec(`INSERT INTO outbox_events
			(event_id,aggregate_type,aggregate_id,event_type,payload_json,status,available_at,created_at)
			VALUES (?, 'task', 'task-1', ?, '{}', 'PENDING', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
			"pending-"+eventType, eventType); err == nil {
			t.Errorf("claimable insert of %s succeeded", eventType)
		}
		if _, err := db.Exec(`INSERT INTO outbox_events
			(event_id,aggregate_type,aggregate_id,event_type,payload_json,status,available_at,created_at)
			VALUES (?, 'task', 'task-1', ?, '{}', 'PROCESSED', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
			"processed-without-time-"+eventType, eventType); err == nil {
			t.Errorf("processed insert without processed_at of %s succeeded", eventType)
		}
		if _, err := db.Exec(`INSERT INTO outbox_events
			(event_id,aggregate_type,aggregate_id,event_type,payload_json,status,available_at,processed_at,created_at)
			VALUES (?, 'task', 'task-1', ?, '{}', 'PROCESSED', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
			"audit-"+eventType, eventType); err != nil {
			t.Errorf("valid audit insert of %s: %v", eventType, err)
		}
		if _, err := db.Exec(`UPDATE outbox_events SET status='PROCESSING' WHERE event_id=?`, "audit-"+eventType); err == nil {
			t.Errorf("claimable update of %s succeeded", eventType)
		}
	}
	if _, err := db.Exec(`INSERT INTO outbox_events
		(event_id,aggregate_type,aggregate_id,event_type,payload_json,status,available_at,created_at)
		VALUES ('dispatch-job-failed', 'job', 'job-1', 'JOB_FAILED', '{}', 'PENDING', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`); err != nil {
		t.Fatalf("normal dispatch insert rejected: %v", err)
	}
}

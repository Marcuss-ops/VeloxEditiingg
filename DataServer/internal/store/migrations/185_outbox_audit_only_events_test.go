package migrations

import (
	"database/sql"
	_ "embed"
	"testing"

	"velox-server/internal/outbox"
)

//go:embed sqlite/026_outbox_v2.sql
var outboxMigration026For185 string

//go:embed sqlite/120_outbox_fencing_token.sql
var outboxMigration120For185 string

//go:embed sqlite/184_outbox_event_identity.sql
var outboxMigration184For185 string

//go:embed sqlite/185_outbox_audit_only_events.sql
var outboxMigration185 string

func TestMigration185DrainsOnlyAuditFactsFromDispatcherQueue(t *testing.T) {
	db := openTestDB(t)
	applyMigrationSQL(t, db, outboxMigration026For185)
	applyMigrationSQL(t, db, outboxMigration120For185)
	applyMigrationSQL(t, db, outboxMigration184For185)

	created := "2026-11-30T12:34:56.123456789Z"
	for _, row := range []struct {
		id, eventType, status string
	}{
		{"audit-quarantine", string(outbox.EventArtifactQuarantined), "PENDING"},
		{"audit-commit", string(outbox.EventCompletionCommitted), "PENDING"},
		{"audit-expire", string(outbox.EventCompletionExpired), "PROCESSING"},
		{"dispatch-job-failed", string(outbox.EventJobFailed), "PENDING"},
		{"historical-failure", string(outbox.EventCompletionCommitted), "FAILED"},
	} {
		if _, err := db.Exec(`INSERT INTO outbox_events
			(event_id, aggregate_type, aggregate_id, event_type, payload_json, status,
			 available_at, attempt_count, locked_by, locked_until, fence_token, created_at)
			VALUES (?, 'task', ?, ?, '{}', ?, ?, 2, 'old-worker', ?, 'old-fence', ?)`,
			row.id, row.id, row.eventType, row.status, created, created, created); err != nil {
			t.Fatalf("seed %s: %v", row.id, err)
		}
	}
	applyMigrationSQL(t, db, outboxMigration185)

	rows, err := db.Query(`SELECT event_id,status,processed_at,created_at,locked_by,locked_until,fence_token FROM outbox_events ORDER BY event_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, status, createdAt, fenceToken string
		var processedAt, lockedBy, lockedUntil sql.NullString
		if err := rows.Scan(&id, &status, &processedAt, &createdAt, &lockedBy, &lockedUntil, &fenceToken); err != nil {
			t.Fatal(err)
		}
		switch id {
		case "audit-quarantine", "audit-commit", "audit-expire":
			if status != "PROCESSED" || !processedAt.Valid || processedAt.String != createdAt || lockedBy.Valid || lockedUntil.Valid || fenceToken != "old-fence" {
				t.Errorf("audit row %s = status:%s processed:%v lock:%v/%v fence:%q", id, status, processedAt, lockedBy, lockedUntil, fenceToken)
			}
		case "dispatch-job-failed":
			if status != "PENDING" || processedAt.Valid {
				t.Errorf("dispatch row status/processed_at = %s/%v, want PENDING/null", status, processedAt)
			}
		case "historical-failure":
			if status != "FAILED" {
				t.Errorf("historical terminal row status = %s, want FAILED preserved", status)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

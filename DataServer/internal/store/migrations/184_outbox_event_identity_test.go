package migrations

import (
	"database/sql"
	_ "embed"
	"testing"
)

//go:embed sqlite/026_outbox_v2.sql
var outboxMigration026 string

//go:embed sqlite/184_outbox_event_identity.sql
var outboxMigration184 string

func TestMigration184_RepairsLegacyOutboxIdentityAndPreservesQuarantineTime(t *testing.T) {
	db := openTestDB(t)
	applyMigrationSQL(t, db, outboxMigration026)
	_, err := db.Exec(`INSERT INTO outbox_events
		(aggregate_type, aggregate_id, event_type, payload_json, status, available_at, created_at)
		VALUES ('artifact', 'a1', 'ARTIFACT_QUARANTINED', '{}', 'PENDING', '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'),
		       ('job', 'j1', 'JOB_FAILED', '{}', 'PENDING', '2026-01-03T00:00:00Z', '2026-01-03T00:00:00Z')`)
	if err != nil {
		t.Fatal(err)
	}
	applyMigrationSQL(t, db, outboxMigration184)
	rows, err := db.Query(`SELECT event_id, status, processed_at, created_at FROM outbox_events ORDER BY created_at`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var id, status, createdAt string
	var processedAt sql.NullString
	if !rows.Next() || rows.Scan(&id, &status, &processedAt, &createdAt) != nil {
		t.Fatal("quarantine row missing")
	}
	if id == "" || status != "PROCESSED" || !processedAt.Valid || processedAt.String != createdAt {
		t.Fatalf("quarantine row = (%q, %q, %v, %q)", id, status, processedAt, createdAt)
	}
	if !rows.Next() || rows.Scan(&id, &status, &processedAt, &createdAt) != nil {
		t.Fatal("command row missing")
	}
	if id == "" || status != "PENDING" || processedAt.Valid {
		t.Fatalf("command row = (%q, %q, %v)", id, status, processedAt)
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected extra rows or scan error: %v", rows.Err())
	}
	if _, err := db.Exec(`INSERT INTO outbox_events
		(aggregate_type, aggregate_id, event_type, payload_json, status, available_at, created_at)
		VALUES ('job', 'j2', 'JOB_FAILED', '{}', 'PENDING', '2026-01-03T00:00:00Z', '2026-01-03T00:00:00Z')`); err == nil {
		t.Fatal("missing event_id insert was accepted")
	}
	if _, err := db.Exec(`UPDATE outbox_events SET event_id=NULL WHERE aggregate_id='j1'`); err == nil {
		t.Fatal("NULL event_id update was accepted")
	}
}

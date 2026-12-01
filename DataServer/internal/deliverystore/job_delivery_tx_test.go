package deliverystore

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestInsertPendingJobDeliveryTxPreservesZeroAndConflictIdentity(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE job_deliveries (
		delivery_id TEXT PRIMARY KEY, artifact_id TEXT, publication_id TEXT,
		destination_id TEXT, status TEXT, max_attempts INTEGER,
		idempotency_key TEXT, created_at TEXT, updated_at TEXT,
		UNIQUE(artifact_id, publication_id, destination_id)
	)`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := InsertPendingJobDeliveryTx(context.Background(), tx, "delivery-first", "artifact", "publication", "destination", 0, "now-1"); err != nil {
		t.Fatalf("insert pending delivery: %v", err)
	}
	if err := InsertPendingJobDeliveryTx(context.Background(), tx, "delivery-replay", "artifact", "publication", "destination", 9, "now-2"); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var id, status, key, created, updated string
	var maxAttempts int
	if err := db.QueryRow(`SELECT delivery_id,status,idempotency_key,created_at,updated_at,max_attempts FROM job_deliveries`).
		Scan(&id, &status, &key, &created, &updated, &maxAttempts); err != nil {
		t.Fatal(err)
	}
	if id != "delivery-first" || status != "PENDING" || key != "artifact_publication_destination" || created != "now-1" || updated != "now-1" || maxAttempts != 0 {
		t.Fatalf("delivery = id:%q status:%q key:%q created:%q updated:%q attempts:%d; want first explicit-zero row", id, status, key, created, updated, maxAttempts)
	}
}

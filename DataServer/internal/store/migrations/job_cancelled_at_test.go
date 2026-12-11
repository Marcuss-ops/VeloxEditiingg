package migrations

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func TestMigration191AddsAndBackfillsCancelledAt(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "existing.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE jobs (job_id TEXT PRIMARY KEY,status TEXT,completed_at TEXT,updated_at TEXT,created_at TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO jobs(job_id,status,completed_at,updated_at,created_at) VALUES
		('cancelled-with-completion','CANCELLED','2026-12-01T10:00:00Z','2026-12-01T10:01:00Z','2026-12-01T09:00:00Z'),
		('cancelled-without-completion','CANCELED','','2026-12-02T10:01:00Z','2026-12-02T09:00:00Z'),
		('still-running','RUNNING','','2026-12-03T10:01:00Z','2026-12-03T09:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	sqlPath := filepath.Join("sqlite", "191_job_cancelled_at.sql")
	migration, err := os.ReadFile(sqlPath)
	if err != nil {
		t.Fatalf("read migration 191: %v", err)
	}
	if _, err := db.Exec(string(migration)); err != nil {
		t.Fatalf("apply migration 191 to existing jobs table: %v", err)
	}
	want := map[string]string{
		"cancelled-with-completion":    "2026-12-01T10:00:00Z",
		"cancelled-without-completion": "2026-12-02T10:01:00Z",
		"still-running":                "",
	}
	for id, expected := range want {
		var got string
		if err := db.QueryRow(`SELECT cancelled_at FROM jobs WHERE job_id=?`, id).Scan(&got); err != nil {
			t.Fatalf("read cancelled_at for %s: %v", id, err)
		}
		if got != expected {
			t.Errorf("cancelled_at for %s = %q, want %q", id, got, expected)
		}
	}
}

package store

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestPrunePrefetchEventsKeepsJobEvents(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE job_events (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		timestamp TEXT NOT NULL,
		job_id TEXT NOT NULL,
		event TEXT NOT NULL,
		raw_json TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	s := &SQLiteStore{db: db}
	ctx := context.Background()
	oldPrefetch := time.Now().UTC().AddDate(0, 0, -10).Format(time.RFC3339Nano)
	oldJob := time.Now().UTC().AddDate(0, 0, -10).Format(time.RFC3339Nano)
	if _, err := s.db.ExecContext(ctx, `INSERT INTO job_events(timestamp, job_id, event, raw_json) VALUES (?,?,?,?)`,
		oldPrefetch, "job-1", "prefetch.future_plan_sent", "{}"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO job_events(timestamp, job_id, event, raw_json) VALUES (?,?,?,?)`,
		oldJob, "job-1", "job_failed", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := s.PrunePrefetchEvents(ctx, 7, 100); err != nil {
		t.Fatalf("prune: %v", err)
	}
	var prefetch, job int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_events WHERE event LIKE 'prefetch.%'`).Scan(&prefetch); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM job_events WHERE event='job_failed'`).Scan(&job); err != nil {
		t.Fatal(err)
	}
	if prefetch != 0 || job != 1 {
		t.Fatalf("prefetch=%d job=%d, want 0 and 1", prefetch, job)
	}
}

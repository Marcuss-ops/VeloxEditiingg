package store

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func quarantineTestRepo(t *testing.T) *SQLiteAssetRepository {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
CREATE TABLE assets(asset_id TEXT PRIMARY KEY, status TEXT);
CREATE TABLE asset_quarantine(
  asset_id TEXT PRIMARY KEY, reason TEXT NOT NULL, failures INTEGER NOT NULL DEFAULT 0,
  first_failed_at TEXT NOT NULL, quarantined_at TEXT NOT NULL, expires_at TEXT NOT NULL);
INSERT INTO assets(asset_id,status) VALUES('a1','READY');`); err != nil {
		t.Fatal(err)
	}
	return NewSQLiteAssetRepository(&SQLiteStore{db: db})
}

func TestAssetQuarantineTripsAfterThreeFailuresAndExpires(t *testing.T) {
	repo := quarantineTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		tripped, err := repo.RecordAssetAdmissionFailure(ctx, "a1", "asset_not_registered", now.Add(time.Duration(i)*time.Minute), 15*time.Minute, 3, 15*time.Minute)
		if err != nil || tripped {
			t.Fatalf("attempt %d tripped=%v err=%v", i+1, tripped, err)
		}
	}
	tripped, err := repo.RecordAssetAdmissionFailure(ctx, "a1", "asset_not_registered", now.Add(2*time.Minute), 15*time.Minute, 3, 15*time.Minute)
	if err != nil || !tripped {
		t.Fatalf("third failure tripped=%v err=%v", tripped, err)
	}
	active, reason, err := repo.ActiveAssetQuarantine(ctx, "a1", now.Add(3*time.Minute))
	if err != nil || !active || reason != "asset_not_registered" {
		t.Fatalf("active=%v reason=%q err=%v", active, reason, err)
	}
	active, _, _ = repo.ActiveAssetQuarantine(ctx, "a1", now.Add(time.Hour))
	if active {
		t.Fatal("quarantine must expire after TTL")
	}
	released, err := repo.ReleaseAssetQuarantine(ctx, "a1")
	if err != nil || !released {
		t.Fatalf("release released=%v err=%v", released, err)
	}
}

func TestAssetQuarantineSlidingWindowResets(t *testing.T) {
	repo := quarantineTestRepo(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	if tripped, _ := repo.RecordAssetAdmissionFailure(ctx, "a1", "asset_blob_missing", now, 15*time.Minute, 3, 15*time.Minute); tripped {
		t.Fatal("unexpected trip")
	}
	if tripped, _ := repo.RecordAssetAdmissionFailure(ctx, "a1", "asset_blob_missing", now.Add(20*time.Minute), 15*time.Minute, 3, 15*time.Minute); tripped {
		t.Fatal("spread failures must reset the window")
	}
	if tripped, _ := repo.RecordAssetAdmissionFailure(ctx, "a1", "asset_blob_missing", now.Add(21*time.Minute), 15*time.Minute, 3, 15*time.Minute); tripped {
		t.Fatal("second failure should not trip")
	}
}

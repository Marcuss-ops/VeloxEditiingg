package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func directPublicationTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:?_busy_timeout=5000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE direct_social_publications(
		publication_id TEXT PRIMARY KEY,
		workspace_id INTEGER NOT NULL,
		idempotency_key TEXT NOT NULL,
		request_hash TEXT NOT NULL,
		response_json TEXT NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		UNIQUE(workspace_id, idempotency_key))`); err != nil {
		t.Fatal(err)
	}
	return &SQLiteStore{db: db}
}

func TestDirectPublicationIdempotency(t *testing.T) {
	st := directPublicationTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	rec := DirectPublicationRecord{
		PublicationID: "pub_1", WorkspaceID: 7, IdempotencyKey: "k1",
		RequestHash: "hash1", ResponseJSON: []byte(`{"ok":true}`),
	}
	stored, err := st.InsertDirectPublicationIdempotent(ctx, rec, now)
	if err != nil || stored != "hash1" {
		t.Fatalf("stored=%q err=%v", stored, err)
	}
	// Same key + same hash replays without duplicate.
	stored, err = st.InsertDirectPublicationIdempotent(ctx, rec, now)
	if err != nil || stored != "hash1" {
		t.Fatalf("replay stored=%q err=%v", stored, err)
	}
	// Same key + different hash is a conflict.
	rec.RequestHash = "hash2"
	if _, err := st.InsertDirectPublicationIdempotent(ctx, rec, now); !errors.Is(err, ErrDirectPublicationConflict) {
		t.Fatalf("want conflict, got %v", err)
	}
}

func TestDirectPublicationUpdateAndGet(t *testing.T) {
	st := directPublicationTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	rec := DirectPublicationRecord{PublicationID: "pub_2", WorkspaceID: 7, IdempotencyKey: "k2", RequestHash: "h", ResponseJSON: []byte(`{"v":1}`)}
	if _, err := st.InsertDirectPublicationIdempotent(ctx, rec, now); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateDirectPublicationResponse(ctx, "pub_2", []byte(`{"v":2}`), now); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetDirectPublication(ctx, 7, "pub_2")
	if err != nil || string(got.ResponseJSON) != `{"v":2}` {
		t.Fatalf("got %+v err=%v", got, err)
	}
	if err := st.UpdateDirectPublicationResponse(ctx, "missing", nil, now); !errors.Is(err, ErrDirectPublicationNotFound) {
		t.Fatalf("want not found, got %v", err)
	}
	if _, err := st.GetDirectPublication(ctx, 7, "missing"); !errors.Is(err, ErrDirectPublicationNotFound) {
		t.Fatalf("want not found, got %v", err)
	}
}

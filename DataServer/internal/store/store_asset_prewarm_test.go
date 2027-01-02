package store

import (
	"context"
	"errors"
	"testing"
)

func TestAssetPrewarmPersistenceTransitionsAndOwnership(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteStore(t.TempDir() + "/prewarm.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	req := AssetPrewarmRequestCreate{
		RequestID: "warm-1", WorkerID: "worker-1", OwnerClientID: "client-1", RequestHash: "request-hash",
		Items: []AssetPrewarmRequestItemCreate{
			{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 123, Kind: "video", CertifyVideo: true},
			{SHA256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SizeBytes: 456, Kind: "image"},
		},
	}
	created, err := db.CreateAssetPrewarmRequest(ctx, req)
	if err != nil || !created {
		t.Fatalf("create request created=%v err=%v", created, err)
	}
	created, err = db.CreateAssetPrewarmRequest(ctx, req)
	if err != nil || created {
		t.Fatalf("idempotent create created=%v err=%v", created, err)
	}
	if err := db.ApplyAssetPrewarmEvent(ctx, "worker-1", "warm-1", req.Items[0].SHA256, 123, "asset_prewarm_started"); err != nil {
		t.Fatal("started event should persist accepted worker work:", err)
	}
	if err := db.ApplyAssetPrewarmEvent(ctx, "worker-1", "warm-1", req.Items[0].SHA256, 123, "asset_prewarm_certified"); err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyAssetPrewarmEvent(ctx, "worker-1", "warm-1", req.Items[0].SHA256, 123, "asset_prewarm_certified"); err != nil {
		t.Fatal("duplicate certified event should be idempotent:", err)
	}
	if err := db.ApplyAssetPrewarmEvent(ctx, "worker-1", "warm-1", req.Items[1].SHA256, 456, "asset_prewarm_ready"); err != nil {
		t.Fatal(err)
	}
	view, err := db.GetAssetPrewarmRequestForClient(ctx, "warm-1", "client-1")
	if err != nil || view == nil {
		t.Fatalf("read request: view=%+v err=%v", view, err)
	}
	if view.State != "SUCCEEDED" || len(view.Items) != 2 || view.ExpiresAt == "" {
		t.Fatalf("unexpected view: %+v", view)
	}
	if other, err := db.GetAssetPrewarmRequestForClient(ctx, "warm-1", "client-2"); err != nil || other != nil {
		t.Fatalf("cross-client read returned data: view=%+v err=%v", other, err)
	}
	conflict := req
	conflict.WorkerID = "worker-2"
	if _, err := db.CreateAssetPrewarmRequest(ctx, conflict); !errors.Is(err, ErrAssetPrewarmIdempotencyConflict) {
		t.Fatalf("expected idempotency conflict, got %v", err)
	}
}

func TestAssetPrewarmExpiryIsDurableAndRejectsLateWorkerResults(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteStore(t.TempDir() + "/prewarm-expiry.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	req := AssetPrewarmRequestCreate{RequestID: "warm-expired", WorkerID: "worker-1", OwnerClientID: "client-1", RequestHash: "hash", Items: []AssetPrewarmRequestItemCreate{{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 10, Kind: "image"}}}
	if _, err := db.CreateAssetPrewarmRequest(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := db.db.ExecContext(ctx, `UPDATE asset_prewarm_requests SET expires_at='2000-01-01T00:00:00Z' WHERE request_id=?`, req.RequestID); err != nil {
		t.Fatal(err)
	}
	view, err := db.GetAssetPrewarmRequestForClient(ctx, req.RequestID, req.OwnerClientID)
	if err != nil || view == nil || view.State != "EXPIRED" || view.Items[0].State != "EXPIRED" {
		t.Fatalf("expired request state not persisted: view=%+v err=%v", view, err)
	}
	if err := db.ApplyAssetPrewarmEvent(ctx, "worker-1", req.RequestID, req.Items[0].SHA256, req.Items[0].SizeBytes, "asset_prewarm_ready"); !errors.Is(err, ErrAssetPrewarmRequestExpired) {
		t.Fatalf("late worker result error = %v; want ErrAssetPrewarmRequestExpired", err)
	}
}

func TestAssetPrewarmDispatchFailureIsDurable(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteStore(t.TempDir() + "/prewarm.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	req := AssetPrewarmRequestCreate{RequestID: "warm-fail", WorkerID: "worker-1", OwnerClientID: "client-1", RequestHash: "hash", Items: []AssetPrewarmRequestItemCreate{{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 10, Kind: "image"}}}
	if _, err := db.CreateAssetPrewarmRequest(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := db.FailAssetPrewarmDispatch(ctx, req.RequestID); err != nil {
		t.Fatal(err)
	}
	view, err := db.GetAssetPrewarmRequestForClient(ctx, req.RequestID, req.OwnerClientID)
	if err != nil || view == nil || view.State != "FAILED" || view.Items[0].ErrorCode != "dispatch_failed" {
		t.Fatalf("dispatch failure state not persisted: view=%+v err=%v", view, err)
	}
}

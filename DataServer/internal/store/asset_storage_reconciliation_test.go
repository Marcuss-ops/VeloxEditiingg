package store

import (
	"context"
	"path/filepath"
	"testing"
)

func TestAssetStorageReconciliationRepository(t *testing.T) {
	db, err := NewSQLiteStore(filepath.Join(t.TempDir(), "asset-reconcile.db"))
	if err != nil {
		t.Fatalf("open migrated store: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO assets(asset_id,kind,status,sha256,size_bytes,storage_provider,storage_key,created_at) VALUES('asset-a','video_segment','READY','sha-a',10,'local','/storage/assets/a','2026-12-01T00:00:00Z')`); err != nil {
		t.Fatalf("insert asset: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO asset_sources(source_id,asset_id,source_type,source_reference,created_at) VALUES('source-a','asset-a','video_segment','job-a','2026-12-01T00:00:00Z')`); err != nil {
		t.Fatalf("insert asset source: %v", err)
	}
	count, err := db.CountReadyLocalAssets(ctx)
	if err != nil || count != 1 {
		t.Fatalf("CountReadyLocalAssets = %d, %v; want 1, nil", count, err)
	}
	page, err := db.ListReadyLocalAssetRows(ctx, "", "", 10, false)
	if err != nil || len(page) != 1 || page[0].SourceTypes != "video_segment" {
		t.Fatalf("ListReadyLocalAssetRows = %+v, %v", page, err)
	}
	params := AssetStorageReconciliation{
		AssetID: "asset-a", StorageKey: "/storage/assets/a", ProposedStatus: "DELETED",
		OccurredAt: "2026-12-02T00:00:00Z", ActorID: "operator", EventID: "event-a",
		BeforeHash: "before", AfterHash: "after", MetadataJSON: "{}",
	}
	changed, err := db.ReconcileLocalAsset(ctx, params)
	if err != nil || !changed {
		t.Fatalf("ReconcileLocalAsset first call = %t, %v; want true, nil", changed, err)
	}
	changed, err = db.ReconcileLocalAsset(ctx, params)
	if err != nil || changed {
		t.Fatalf("ReconcileLocalAsset replay = %t, %v; want false, nil", changed, err)
	}
	var status, deletedAt string
	if err := db.DB().QueryRowContext(ctx, `SELECT status,deleted_at FROM assets WHERE asset_id='asset-a'`).Scan(&status, &deletedAt); err != nil {
		t.Fatalf("read reconciled asset: %v", err)
	}
	if status != "DELETED" || deletedAt != params.OccurredAt {
		t.Fatalf("asset state = %s/%s; want DELETED/%s", status, deletedAt, params.OccurredAt)
	}
	var auditCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_events WHERE id='event-a'`).Scan(&auditCount); err != nil || auditCount != 1 {
		t.Fatalf("reconciliation audit count = %d, %v; want 1, nil", auditCount, err)
	}
}

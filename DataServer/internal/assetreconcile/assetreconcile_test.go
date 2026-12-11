package assetreconcile

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"velox-server/internal/store"

	_ "github.com/mattn/go-sqlite3"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

const testSchema = `
CREATE TABLE assets (
    asset_id         TEXT PRIMARY KEY,
    kind             TEXT NOT NULL,
    status           TEXT NOT NULL,
    sha256           TEXT NOT NULL,
    mime_type        TEXT,
    size_bytes       INTEGER NOT NULL,
    storage_provider TEXT NOT NULL,
    storage_key      TEXT NOT NULL,
    metadata_json    TEXT,
    created_at       TEXT NOT NULL,
    verified_at      TEXT,
    deleted_at       TEXT,
    workspace_id     INTEGER DEFAULT NULL,
    UNIQUE(sha256),
    UNIQUE(storage_provider, storage_key),
    CHECK (status IN ('STAGING','READY','QUARANTINED','DELETED'))
);
CREATE TABLE asset_sources (
    source_id         TEXT PRIMARY KEY,
    asset_id          TEXT NOT NULL,
    source_type       TEXT NOT NULL,
    source_reference  TEXT NOT NULL,
    source_account_id TEXT,
    metadata_json     TEXT,
    created_at        TEXT NOT NULL
);
CREATE TABLE audit_events (
    id            TEXT PRIMARY KEY,
    occurred_at   TEXT NOT NULL,
    actor_type    TEXT,
    actor_id      TEXT,
    action        TEXT,
    resource_type TEXT,
    resource_id   TEXT,
    request_id    TEXT,
    trace_id      TEXT,
    before_hash   TEXT,
    after_hash    TEXT,
    metadata_json TEXT
);`

type fixture struct {
	db         *sql.DB
	assetsDir  string
	reconciler *Reconciler
	seq        int
}

type assetReconcileTestRepo struct{ db *sql.DB }

func (r assetReconcileTestRepo) CountReadyLocalAssets(ctx context.Context) (int, error) {
	var count int
	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM assets WHERE status='READY' AND storage_provider='local' AND storage_key<>''`).Scan(&count)
	return count, err
}

func (r assetReconcileTestRepo) ListReadyLocalAssetRows(ctx context.Context, afterCreated, afterID string, limit int, descending bool) ([]store.AssetStorageRow, error) {
	query := `SELECT a.asset_id,a.kind,a.storage_key,a.size_bytes,a.created_at,COALESCE((SELECT group_concat(DISTINCT source_type) FROM asset_sources WHERE asset_id=a.asset_id),'') FROM assets a WHERE a.status='READY' AND a.storage_provider='local' AND a.storage_key<>''`
	args := []any{}
	if descending {
		query += ` ORDER BY a.created_at DESC,a.asset_id DESC LIMIT ?`
		args = append(args, limit)
	} else if afterCreated != "" {
		query += ` AND (a.created_at>? OR (a.created_at=? AND a.asset_id>?)) ORDER BY a.created_at ASC,a.asset_id ASC LIMIT ?`
		args = append(args, afterCreated, afterCreated, afterID, limit)
	} else {
		query += ` ORDER BY a.created_at ASC,a.asset_id ASC LIMIT ?`
		args = append(args, limit)
	}
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var assets []store.AssetStorageRow
	for rows.Next() {
		var row store.AssetStorageRow
		if err := rows.Scan(&row.AssetID, &row.Kind, &row.StorageKey, &row.SizeBytes, &row.CreatedAt, &row.SourceTypes); err != nil {
			return nil, err
		}
		assets = append(assets, row)
	}
	return assets, rows.Err()
}

func (r assetReconcileTestRepo) ReconcileLocalAsset(ctx context.Context, p store.AssetStorageReconciliation) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var res sql.Result
	if p.ProposedStatus == StatusDeleted {
		res, err = tx.ExecContext(ctx, `UPDATE assets SET status='DELETED',deleted_at=? WHERE asset_id=? AND status='READY' AND storage_provider='local' AND storage_key=?`, p.OccurredAt, p.AssetID, p.StorageKey)
	} else {
		res, err = tx.ExecContext(ctx, `UPDATE assets SET status='QUARANTINED' WHERE asset_id=? AND status='READY' AND storage_provider='local' AND storage_key=?`, p.AssetID, p.StorageKey)
	}
	if err != nil {
		return false, err
	}
	changed, err := res.RowsAffected()
	if err != nil || changed != 1 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO audit_events (id,occurred_at,actor_type,actor_id,action,resource_type,resource_id,request_id,trace_id,before_hash,after_hash,metadata_json) VALUES (?,?,'operator',?,'ASSET_STORAGE_RECONCILED','asset',?,'','',?,?,?)`, p.EventID, p.OccurredAt, p.ActorID, p.AssetID, p.BeforeHash, p.AfterHash, p.MetadataJSON); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "assets.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(testSchema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	assetsDir := filepath.Join(t.TempDir(), "storage", "assets")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatalf("create assets dir: %v", err)
	}
	clock := fixedClock{now: time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)}
	reconciler, err := New(assetReconcileTestRepo{db: db}, assetsDir, clock)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &fixture{db: db, assetsDir: assetsDir, reconciler: reconciler}
}

func (f *fixture) insertAsset(t *testing.T, id, kind, key string, size int64) {
	t.Helper()
	f.seq++
	_, err := f.db.Exec(`
		INSERT INTO assets (asset_id, kind, status, sha256, size_bytes,
		                     storage_provider, storage_key, created_at)
		VALUES (?, ?, 'READY', ?, ?, 'local', ?, ?)`,
		id, kind, "sha-"+id, size, key, time.Date(2026, 12, 1, 0, f.seq, 0, 0, time.UTC).Format(time.RFC3339Nano))
	if err != nil {
		t.Fatalf("insert asset %s: %v", id, err)
	}
}

func (f *fixture) insertSource(t *testing.T, assetID, sourceType string) {
	t.Helper()
	f.seq++
	_, err := f.db.Exec(`
		INSERT INTO asset_sources (source_id, asset_id, source_type, source_reference, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		"src-"+assetID+"-"+sourceType, assetID, sourceType, sourceType+":ref",
		time.Date(2026, 12, 1, 0, f.seq, 0, 0, time.UTC).Format(time.RFC3339Nano))
	if err != nil {
		t.Fatalf("insert source %s/%s: %v", assetID, sourceType, err)
	}
}

func (f *fixture) writeFile(t *testing.T, key string, size int) {
	t.Helper()
	dir := filepath.Dir(key)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(key, make([]byte, size), 0o644); err != nil {
		t.Fatalf("write %s: %v", key, err)
	}
}

func (f *fixture) key(name string) string {
	return filepath.Join(f.assetsDir, name)
}

func (f *fixture) status(t *testing.T, assetID string) (string, string) {
	t.Helper()
	var status, deletedAt sql.NullString
	if err := f.db.QueryRow(`SELECT status, deleted_at FROM assets WHERE asset_id=?`, assetID).Scan(&status, &deletedAt); err != nil {
		t.Fatalf("read status %s: %v", assetID, err)
	}
	return status.String, deletedAt.String
}

func (f *fixture) auditCount(t *testing.T) int {
	t.Helper()
	var count int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM audit_events WHERE action='ASSET_STORAGE_RECONCILED'`).Scan(&count); err != nil {
		t.Fatalf("count audit events: %v", err)
	}
	return count
}

func TestApplyRetiresEphemeralMissingFileAsDeleted(t *testing.T) {
	f := newFixture(t)
	key := f.key("segment-a.mp4")
	f.insertAsset(t, "asset-segment", "video_segment", key, 1024)
	f.insertSource(t, "asset-segment", "video_segment")

	report, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if report.Mode != "apply" || report.Scanned != 1 || len(report.Applied) != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if got := report.Applied[0].Category; got != EphemeralMissingFile {
		t.Fatalf("category = %q, want %q", got, EphemeralMissingFile)
	}
	status, deletedAt := f.status(t, "asset-segment")
	if status != StatusDeleted || deletedAt == "" {
		t.Fatalf("status=%q deleted_at=%q, want DELETED with deleted_at", status, deletedAt)
	}
	if got := f.auditCount(t); got != 1 {
		t.Fatalf("audit events = %d, want 1", got)
	}
}

func TestApplyQuarantinesExternalMissingFile(t *testing.T) {
	f := newFixture(t)
	key := f.key("clip-b.mp4")
	f.insertAsset(t, "asset-clip", "clip", key, 2048)
	f.insertSource(t, "asset-clip", "drive_deferred")

	if _, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester"); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	status, deletedAt := f.status(t, "asset-clip")
	if status != StatusQuarantined || deletedAt != "" {
		t.Fatalf("status=%q deleted_at=%q, want QUARANTINED with no deleted_at", status, deletedAt)
	}
}

func TestApplyQuarantinesEphemeralKindWithExternalSource(t *testing.T) {
	f := newFixture(t)
	key := f.key("fragment-c.mp4")
	f.insertAsset(t, "asset-fragment", "prepared_video_fragment", key, 4096)
	f.insertSource(t, "asset-fragment", "creator_upload")

	if _, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester"); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	status, deletedAt := f.status(t, "asset-fragment")
	if status != StatusQuarantined || deletedAt != "" {
		t.Fatalf("status=%q deleted_at=%q, want QUARANTINED (external source wins)", status, deletedAt)
	}
}

func TestSizeMismatchIsQuarantined(t *testing.T) {
	f := newFixture(t)
	key := f.key("voice-d.mp4")
	f.insertAsset(t, "asset-voice", "voiceover", key, 4096)
	f.insertSource(t, "asset-voice", "drive_public")
	f.writeFile(t, key, 512)

	report, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(report.Applied) != 1 || report.Applied[0].Category != SizeMismatch {
		t.Fatalf("applied = %+v, want one size_mismatch", report.Applied)
	}
	if status, _ := f.status(t, "asset-voice"); status != StatusQuarantined {
		t.Fatalf("status = %q, want QUARANTINED", status)
	}
}

func TestPathOutsideRootIsNeverPurged(t *testing.T) {
	f := newFixture(t)
	outside := filepath.Join(filepath.Dir(f.assetsDir), "outside", "segment-e.mp4")
	f.insertAsset(t, "asset-outside", "video_segment", outside, 1024)
	f.insertSource(t, "asset-outside", "video_segment")
	f.writeFile(t, outside, 1024)

	report, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(report.Applied) != 1 || report.Applied[0].Category != PathOutsideRoot {
		t.Fatalf("applied = %+v, want one path_outside_root", report.Applied)
	}
	status, deletedAt := f.status(t, "asset-outside")
	if status != StatusQuarantined || deletedAt != "" {
		t.Fatalf("status=%q deleted_at=%q, want QUARANTINED", status, deletedAt)
	}
}

func TestDryRunWritesNothing(t *testing.T) {
	f := newFixture(t)
	key := f.key("segment-f.mp4")
	f.insertAsset(t, "asset-dry", "video_segment", key, 1024)
	f.insertSource(t, "asset-dry", "video_segment")

	report, err := f.reconciler.Reconcile(context.Background(), 100, false, "tester")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if report.Mode != "dry-run" || len(report.Findings) != 1 || len(report.Applied) != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if status, deletedAt := f.status(t, "asset-dry"); status != StatusReady || deletedAt != "" {
		t.Fatalf("dry-run mutated the row: status=%q deleted_at=%q", status, deletedAt)
	}
	if got := f.auditCount(t); got != 0 {
		t.Fatalf("dry-run wrote %d audit events", got)
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	f := newFixture(t)
	key := f.key("segment-g.mp4")
	f.insertAsset(t, "asset-replay", "video_segment", key, 1024)
	f.insertSource(t, "asset-replay", "video_segment")

	if _, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester"); err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	report, err := f.reconciler.Reconcile(context.Background(), 100, true, "tester")
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if report.Scanned != 0 || len(report.Findings) != 0 || report.Skipped != 0 {
		t.Fatalf("replay re-reported the terminal row: %+v", report)
	}
	if got := f.auditCount(t); got != 1 {
		t.Fatalf("audit events = %d, want 1", got)
	}
}

func TestProbeDetectsDriftWithoutWriting(t *testing.T) {
	f := newFixture(t)
	present := f.key("segment-h.mp4")
	missing := f.key("segment-i.mp4")
	f.insertAsset(t, "asset-present", "video_segment", present, 1024)
	f.insertSource(t, "asset-present", "video_segment")
	f.insertAsset(t, "asset-missing", "video_segment", missing, 1024)
	f.insertSource(t, "asset-missing", "video_segment")
	f.writeFile(t, present, 1024)

	result, err := f.reconciler.Probe(context.Background(), 0)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if result.ReadyLocal != 2 || result.Sampled != 2 || result.SampleMissing != 1 || !result.DriftDetected {
		t.Fatalf("unexpected probe: %+v", result)
	}
	if status, deletedAt := f.status(t, "asset-missing"); status != StatusReady || deletedAt != "" {
		t.Fatalf("probe mutated the row: status=%q deleted_at=%q", status, deletedAt)
	}
	if got := f.auditCount(t); got != 0 {
		t.Fatalf("probe wrote %d audit events", got)
	}
}

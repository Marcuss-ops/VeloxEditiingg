package migrations

import (
	"strings"
	"testing"
)

// TestMigration203RepairsOrphanedTransferEvidence pins the in-flight repair
// path: migration 199 deletes download-evidence rows whose worker download
// carries no task binding (legacy progress rows), and 203 re-derives them
// from the job's own job_asset_refs — never from another job's data.
func TestMigration203RepairsOrphanedTransferEvidence(t *testing.T) {
	db := openTestDB(t)
	applyProductionMigrationsUpTo(t, db, 202)

	sha := strings.Repeat("b", 64)
	otherSHA := strings.Repeat("c", 64)
	seed := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO jobs (job_id, status, migrated_at, created_at) VALUES (?, 'RUNNING', '2026-12-01T10:00:00Z', '2026-12-01T10:00:00Z')`, []any{"job-legacy"}},
		{`INSERT INTO jobs (job_id, status, migrated_at, created_at) VALUES (?, 'RUNNING', '2026-12-01T10:00:00Z', '2026-12-01T10:00:00Z')`, []any{"job-other"}},
		{`INSERT INTO tasks (task_id, job_id, executor_id, status, created_at, updated_at, depends_on) VALUES ('task-legacy', 'job-legacy', 'video.assemble.copy.v1', 'READY', '2026-12-01T10:00:00Z', '2026-12-01T10:00:00Z', '[]')`, nil},
		// Two logical assets on the same content, one job.
		{`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, manifest_sha256, created_at) VALUES ('job-legacy', 'clip-1', ?, 1024, 'video', ?, '2026-12-01T10:00:00Z')`, []any{sha, strings.Repeat("e", 64)}},
		{`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, manifest_sha256, created_at) VALUES ('job-legacy', 'clip-2', ?, 1024, 'video', ?, '2026-12-01T10:00:00Z')`, []any{sha, strings.Repeat("e", 64)}},
		// Another job requires the same content but owns no ref to the download.
		{`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, manifest_sha256, created_at) VALUES ('job-other', 'clip-other', ?, 1024, 'video', ?, '2026-12-01T10:00:00Z')`, []any{otherSHA, strings.Repeat("f", 64)}},
		// Legacy download row: hash verified, ready, but no task binding.
		{`INSERT INTO worker_asset_downloads (worker_id, asset_key, asset_id, state, sha256, hash_verified, transfer_generation, received_at) VALUES ('worker-1', 'cache-key-legacy', 'clip-1', 'READY', ?, 1, 4, '2026-12-01T10:00:00Z')`, []any{sha}},
		// The job's own ref points at that transfer.
		{`INSERT INTO job_asset_refs (job_id, worker_id, asset_key, transfer_id, asset_id, role, task_id, created_at, transfer_generation) VALUES ('job-legacy', 'worker-1', 'cache-key-legacy', 'transfer-legacy', 'clip-1', 'video', 'task-legacy', '2026-12-01T10:00:00Z', 4)`, nil},
		// A cache-hit download for another content with MEDIA_VERIFIED identity
		// owned by job-other's own ref: must resolve for job-other only.
		{`INSERT INTO worker_asset_downloads (worker_id, asset_key, asset_id, state, sha256, hash_verified, cache_hit, transfer_generation, received_at) VALUES ('worker-2', 'cache-key-hit', 'clip-other', 'CACHE_HIT', ?, 1, 1, 1, '2026-12-01T10:00:00Z')`, []any{otherSHA}},
		{`INSERT INTO job_asset_refs (job_id, worker_id, asset_key, transfer_id, asset_id, role, task_id, created_at, transfer_generation) VALUES ('job-other', 'worker-2', 'cache-key-hit', '', 'clip-other', 'video', 'task-other', '2026-12-01T10:00:00Z', 1)`, nil},
		{`INSERT INTO asset_identity_catalog (asset_id, sha256, size_bytes, verified_at, worker_id, kind, verification_status, media_metadata_verified) VALUES ('clip-other', ?, 1024, '2026-12-01T10:00:00Z', 'worker-2', 'video', 'MEDIA_VERIFIED', 1)`, []any{otherSHA}},
		// A cache-hit without any identity: memory evidence only, must not land.
		{`INSERT INTO job_required_assets (job_id, asset_id, sha256, size_bytes, kind, manifest_sha256, created_at) VALUES ('job-other', 'clip-unverified', ?, 1024, 'video', ?, '2026-12-01T10:00:00Z')`, []any{strings.Repeat("d", 64), strings.Repeat("f", 64)}},
		{`INSERT INTO worker_asset_downloads (worker_id, asset_key, asset_id, state, sha256, hash_verified, cache_hit, transfer_generation, received_at) VALUES ('worker-2', 'cache-key-unverified', 'clip-unverified', 'CACHE_HIT', ?, 1, 1, 1, '2026-12-01T10:00:00Z')`, []any{strings.Repeat("d", 64)}},
		{`INSERT INTO job_asset_refs (job_id, worker_id, asset_key, transfer_id, asset_id, role, task_id, created_at, transfer_generation) VALUES ('job-other', 'worker-2', 'cache-key-unverified', '', 'clip-unverified', 'video', 'task-other', '2026-12-01T10:00:00Z', 1)`, nil},
	}
	for _, stmt := range seed {
		if _, err := db.Exec(stmt.query, stmt.args...); err != nil {
			t.Fatalf("seed %q: %v", stmt.query, err)
		}
	}

	applyProductionMigrationsUpTo(t, db, 203)

	type transferRow struct {
		assetID, evidence, sha, taskID string
		generation                     int
	}
	rows, err := db.Query(`SELECT asset_id, evidence_source, matched_sha256, task_id, transfer_generation
		FROM job_required_asset_transfers WHERE job_id='job-legacy' ORDER BY asset_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []transferRow
	for rows.Next() {
		var r transferRow
		if err := rows.Scan(&r.assetID, &r.evidence, &r.sha, &r.taskID, &r.generation); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("legacy job transfers = %+v, want both logical assets repaired", got)
	}
	for _, r := range got {
		if r.evidence != "download" || r.sha != sha || r.taskID != "task-legacy" || r.generation != 4 {
			t.Fatalf("repaired row = %+v", r)
		}
	}

	var hitCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM job_required_asset_transfers
		WHERE job_id='job-other' AND asset_id='clip-other' AND evidence_source='cache_hit'`).Scan(&hitCount); err != nil {
		t.Fatal(err)
	}
	if hitCount != 1 {
		t.Fatalf("verified cache hit rows = %d, want 1", hitCount)
	}
	var unverifiedCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM job_required_asset_transfers
		WHERE job_id='job-other' AND asset_id='clip-unverified'`).Scan(&unverifiedCount); err != nil {
		t.Fatal(err)
	}
	if unverifiedCount != 0 {
		t.Fatalf("cache hit without MEDIA_VERIFIED identity landed %d rows, want 0", unverifiedCount)
	}
	// No cross-job leakage: the legacy download belongs to job-legacy's ref
	// only, so job-other's identical-SHA requirement must stay without a row.
	var leaked int
	if err := db.QueryRow(`SELECT COUNT(*) FROM job_required_asset_transfers WHERE job_id='job-other' AND matched_sha256=?`, sha).Scan(&leaked); err != nil {
		t.Fatal(err)
	}
	if leaked != 0 {
		t.Fatalf("cross-job attribution leaked %d rows", leaked)
	}
}

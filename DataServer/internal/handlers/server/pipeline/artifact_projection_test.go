package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"
)

func TestPrimaryReadyArtifactSelectionIsStableBeyondReadLimits(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
		ForwardingID: "cf-output", ExternalClientID: "owner", SourceProvider: ExternalAPISourceProvider,
		SourceJobID: "output-key", TargetExecutorID: JobSubmitTargetExecutorID,
		TargetJobID: "job-output", Status: string(forwardingcontract.CFStatusForwarded),
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		if err := db.InsertArtifact(&store.Artifact{
			ID: fmt.Sprintf("sidecar-%02d", i), JobID: "job-output", Type: "engine_progress_sidecar",
			Status: "READY", CreatedAt: fmt.Sprintf("2026-11-30T12:%02d:00Z", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, artifact := range []store.Artifact{
		{ID: "final", JobID: "job-output", Type: "final_video", Status: "READY", CreatedAt: "2026-11-29T12:00:00Z"},
		{ID: "quarantined", JobID: "job-output", Type: "final_video", Status: "QUARANTINED", CreatedAt: "2026-12-01T12:00:00Z"},
	} {
		if err := db.InsertArtifact(&artifact); err != nil {
			t.Fatal(err)
		}
	}
	selected, err := db.GetPrimaryReadyArtifactForClient(ctx, "job-output", "owner")
	if err != nil || selected == nil || selected.ID != "final" {
		t.Fatalf("selected=%+v err=%v, want final", selected, err)
	}
	if _, err := db.GetPrimaryReadyArtifactForClient(ctx, "job-output", "other-client"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-client lookup err=%v, want sql.ErrNoRows", err)
	}
}

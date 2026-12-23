package worker

import (
	"context"
	"strings"
	"testing"

	"velox-worker-agent/internal/executor"
	"velox-worker-agent/internal/spool"
	"velox-worker-agent/internal/taskrunner"
)

func TestMarkOutputSpoolReadyAcceptsMatchingEarlyUploadTransition(t *testing.T) {
	ctx := context.Background()
	store, err := spool.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	sha := strings.Repeat("a", 64)
	entry, _, err := store.Ensure(ctx, spool.SpoolEntry{
		TaskID: "task", AttemptID: "attempt", WorkerSpoolKey: "task:output:0",
		Status: spool.StatusRendering, SHA256: sha, SizeBytes: 123,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkReady(ctx, entry.SpoolID, sha, 123); err != nil {
		t.Fatal(err)
	}

	w := &Worker{outputSpool: store}
	entries := []spool.SpoolEntry{{SpoolID: entry.SpoolID, Status: spool.StatusRendering}}
	report := &taskrunner.TaskExecutionReport{Outputs: []executor.ArtifactRef{{Hash: sha, SizeBytes: 123}}}
	if err := w.markOutputSpoolReady(ctx, entries, report); err != nil {
		t.Fatalf("matching early-upload transition should be idempotent: %v", err)
	}
}

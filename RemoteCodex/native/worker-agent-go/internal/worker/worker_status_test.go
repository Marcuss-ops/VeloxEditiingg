package worker

import (
	"context"
	"io"
	"testing"

	"velox-worker-agent/internal/spool"
	"velox-worker-agent/pkg/logger"
)

func TestCancelJobRemovesPendingOffersAndPreservesOtherJobs(t *testing.T) {
	w := &Worker{
		logger:       logger.New(logger.InfoLevel, io.Discard),
		pendingTasks: make(map[string]*PendingTaskExecution),
		taskIDsByJob: make(map[string][]string),
		activeTasks:  make(map[string]*ActiveTaskExecution),
	}

	w.pendingTasks["task-cancel"] = &PendingTaskExecution{
		TaskID: "task-cancel",
		JobID:  "job-cancel",
	}
	w.pendingTasks["task-keep"] = &PendingTaskExecution{
		TaskID: "task-keep",
		JobID:  "job-keep",
	}

	if !w.cancelJob("job-cancel") {
		t.Fatal("cancelJob returned false for a pending offer")
	}

	if _, ok := w.pendingTasks["task-cancel"]; ok {
		t.Fatal("cancelled pending offer still consumes a worker slot")
	}
	if _, ok := w.pendingTasks["task-keep"]; !ok {
		t.Fatal("pending offer for another job was removed")
	}
}

func TestCancelJobRejectsEarlyUploadSpoolBeforePublicationOwnsIt(t *testing.T) {
	store, err := spool.Open(":memory:")
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := context.Background()
	entry, err := store.Insert(ctx, spool.SpoolEntry{
		TaskID: "task-early-cancel", AttemptID: "attempt-early-cancel",
		WorkerSpoolKey: "task-early-cancel:output:0", LocalPath: "/tmp/early-cancel.mp4",
		Status: spool.StatusRendering,
	})
	if err != nil {
		t.Fatalf("spool.Insert: %v", err)
	}
	if err := store.StashEarlyUploadPlan(ctx, entry.SpoolID, "upload-early-cancel", `{}`, "commit-token"); err != nil {
		t.Fatalf("StashEarlyUploadPlan: %v", err)
	}
	if err := store.MarkUploading(ctx, entry.SpoolID, 0); err != nil {
		t.Fatalf("MarkUploading: %v", err)
	}

	taskCtx, cancel := context.WithCancel(ctx)
	resumeCtx, cancelResume := context.WithCancel(ctx)
	w := &Worker{
		logger:       logger.New(logger.InfoLevel, io.Discard),
		outputSpool:  store,
		pendingTasks: make(map[string]*PendingTaskExecution),
		taskIDsByJob: map[string][]string{"job-early-cancel": {"task-early-cancel"}},
		activeTasks: map[string]*ActiveTaskExecution{
			"task-early-cancel": {TaskID: "task-early-cancel", JobID: "job-early-cancel", Cancel: cancel},
		},
	}
	w.earlyUploads.Store("task-early-cancel", &earlyUploadState{
		worker: w, spoolID: entry.SpoolID,
	})
	w.resumeUploadCancels.Store("task-early-cancel", context.CancelFunc(cancelResume))

	if !w.cancelJob("job-early-cancel") {
		t.Fatal("cancelJob returned false for active task")
	}
	if taskCtx.Err() != context.Canceled {
		t.Fatalf("task context error = %v, want context.Canceled", taskCtx.Err())
	}
	if resumeCtx.Err() != context.Canceled {
		t.Fatalf("resume context error = %v, want context.Canceled", resumeCtx.Err())
	}
	got, err := store.Get(ctx, entry.SpoolID)
	if err != nil {
		t.Fatalf("spool.Get: %v", err)
	}
	if got.Status != spool.StatusRejected {
		t.Fatalf("early upload spool status = %q, want REJECTED", got.Status)
	}
	candidates, err := store.ListUploadResumeCandidates(ctx, 10)
	if err != nil {
		t.Fatalf("ListUploadResumeCandidates: %v", err)
	}
	if len(candidates) != 0 {
		t.Fatalf("cancelled early upload remained resumable: %#v", candidates)
	}
}

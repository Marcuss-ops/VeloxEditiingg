package pipeline

import (
	"context"
	"testing"

	"velox-server/internal/forwardingcontract"
)

func TestBuildSubmittedJobResponseNilStoreFallsBackToForwardingStatus(t *testing.T) {
	h := &Handlers{}
	f := &forwardingcontract.CreatorForwarding{
		TargetJobID:    "job_1",
		Status:         "PENDING",
		SourceProvider: ExternalAPISourceProvider,
	}
	resp, err := h.buildSubmittedJobResponse(context.Background(), "job_1", "client_1", f)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp["status"] != "PENDING" {
		t.Fatalf("status=%v, want PENDING", resp["status"])
	}
	if resp["ok"] != true {
		t.Fatalf("ok=%v", resp["ok"])
	}
}

func TestTerminalPrefetchProjection(t *testing.T) {
	dispatch, plan, issue := terminalPrefetchProjection("FAILED", "boom", "prefetch_queued", "sent", nil)
	if dispatch != "job_failed" || plan != "failed" || issue == nil {
		t.Fatalf("dispatch=%s plan=%s issue=%v", dispatch, plan, issue)
	}
	dispatch, plan, issue = terminalPrefetchProjection("SUCCEEDED", "", "prefetch_queued", "sent", map[string]interface{}{"x": 1})
	if dispatch != "completed" || plan != "completed" || issue != nil {
		t.Fatalf("dispatch=%s plan=%s issue=%v", dispatch, plan, issue)
	}
}

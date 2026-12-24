package pipeline

import (
	"context"
	"testing"
	"time"

	"velox-server/internal/forwardingcontract"
)

func TestParseSubmittedJobWaitBounds(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  time.Duration
		bad   bool
	}{{"", 0, false}, {"25s", 25 * time.Second, false}, {"0s", 0, false}, {"26s", 0, true}, {"-1s", 0, true}, {"later", 0, true}} {
		got, err := parseSubmittedJobWait(tc.input)
		if (err != nil) != tc.bad || got != tc.want {
			t.Errorf("parseSubmittedJobWait(%q) = %s, %v; want %s, bad=%t", tc.input, got, err, tc.want, tc.bad)
		}
	}
}

func TestWaitForSubmittedJobStatusChangeReleasesWaiter(t *testing.T) {
	db := openHandlerTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	_, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
		ForwardingID: "cf-long-poll", ExternalClientID: "client-long-poll",
		SourceProvider: "test", SourceJobID: "source-long-poll",
		TargetExecutorID: "video.assemble.copy.v1", TargetJobID: "job-long-poll",
		Status: "PENDING", CreatedAt: time.Now().UTC().Format(time.RFC3339), UpdatedAt: time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("insert forwarding: %v", err)
	}
	h := &Handlers{store: db}
	go func() {
		time.Sleep(40 * time.Millisecond)
		_, _ = db.DB().ExecContext(ctx, `UPDATE creator_forwardings SET status='FAILED' WHERE forwarding_id='cf-long-poll'`)
	}()
	if err := h.waitForSubmittedJobStatusChange(ctx, "job-long-poll", "client-long-poll", time.Second); err != nil {
		t.Fatalf("waitForSubmittedJobStatusChange: %v", err)
	}
	if got := len(h.statusWaiterSlots); got != 0 {
		t.Fatalf("active waiter count=%d, want 0 after return", got)
	}
}

func TestStatusWaitersAreInstanceScoped(t *testing.T) {
	h1 := &Handlers{}
	h2 := &Handlers{}
	if !h1.acquireStatusWaiter() {
		t.Fatal("first handler should acquire")
	}
	defer h1.releaseStatusWaiter()
	if len(h1.statusWaiterSlots) != 1 {
		t.Fatalf("h1 slots=%d, want 1", len(h1.statusWaiterSlots))
	}
	if len(h2.statusWaiterSlots) != 0 {
		t.Fatal("second handler must not share the limiter")
	}
	if !h2.acquireStatusWaiter() {
		t.Fatal("second handler should acquire independently")
	}
	h2.releaseStatusWaiter()
}

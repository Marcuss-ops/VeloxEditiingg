package grpcserver

import (
	"context"
	"testing"
	"time"
)

func TestCloseOldSessionLockedDetachesAndCancelsWithoutWaitingForCleanup(t *testing.T) {
	oldCtx, cancel := context.WithCancel(context.Background())
	old := &workerSession{
		workerID:  "worker-reconnect",
		sessionID: "old-session",
		done:      make(chan struct{}),
		cancel:    cancel,
	}
	h := &Handler{
		sessions:       map[string]*workerSession{"old-session": old},
		workerSessions: map[string]string{"worker-reconnect": "old-session"},
	}

	started := time.Now()
	h.mu.Lock()
	h.closeOldSessionLocked("worker-reconnect")
	h.mu.Unlock()
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("detaching old session blocked for %s", elapsed)
	}

	select {
	case <-oldCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("old session context was not cancelled")
	}
	select {
	case <-old.done:
	default:
		t.Fatal("old session notifier was not stopped")
	}
	if _, ok := h.sessions["old-session"]; ok {
		t.Fatal("old session remains in session map")
	}
	if _, ok := h.workerSessions["worker-reconnect"]; ok {
		t.Fatal("old worker session mapping remains")
	}
}

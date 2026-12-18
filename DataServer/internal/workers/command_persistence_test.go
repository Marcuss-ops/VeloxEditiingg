package workers

import (
	"testing"

	"velox-server/internal/store"
)

func TestPushCommandReturnsEmptyIDWhenPersistenceFails(t *testing.T) {
	db, err := store.NewSQLiteStore(t.TempDir() + "/command-persistence.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	manager := NewCommandManager(db)
	if err := db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}
	if commandID := manager.PushCommand("command-persistence-worker", "restart_worker", nil); commandID != "" {
		t.Fatalf("PushCommand returned an ID after persistence failure: %q", commandID)
	}
}

func TestPushCommandWithIdempotencyKeyPersistsOnlyOneOutboxCommand(t *testing.T) {
	db, err := store.NewSQLiteStore(t.TempDir() + "/command-idempotency.db")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer db.Close()
	manager := NewCommandManager(db)
	manager.SetWakeHook(func(string) {})

	for i := 0; i < 5; i++ {
		if _, err := manager.PushCommandWithIdempotencyKey("worker-1", "cancel_job", "preparation-expiry:task-1:lease-1", map[string]interface{}{"job_id": "job-1"}); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	commands := manager.GetPendingCommands("worker-1")
	if len(commands) != 1 {
		t.Fatalf("pending commands = %d, want one idempotent cancel: %+v", len(commands), commands)
	}
}

package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"velox-server/internal/taskgraph"
)

// SQLiteTaskRepository implements taskgraph.Repository against *SQLiteStore.
type SQLiteTaskRepository struct {
	store                 *SQLiteStore
	maxConcurrentLongform int
}

// SetMaxConcurrentLongform configures the durable lane admission limit used
// by every task claim path. Bootstrap calls this before starting gRPC or the
// task lifecycle workers.
func (r *SQLiteTaskRepository) SetMaxConcurrentLongform(limit int) {
	if r == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	r.maxConcurrentLongform = limit
}

func maxAttemptOrdinal(a, b int) int {
	if b > a {
		return b
	}
	return a
}

// Compile-time assertion.
var _ taskgraph.Repository = (*SQLiteTaskRepository)(nil)

// NewSQLiteTaskRepository wraps a SQLiteStore as a taskgraph.Repository.
func NewSQLiteTaskRepository(store *SQLiteStore) *SQLiteTaskRepository {
	return &SQLiteTaskRepository{store: store}
}

// LastRuntimePrepareActivity returns the latest durable progress event for the
// parent job of a runtime-asset preparation task. The watchdog uses this to
// distinguish an abandoned PREPARE from one whose worker is still certifying
// or prefetching assets.
func (r *SQLiteTaskRepository) LastRuntimePrepareActivity(ctx context.Context, taskID string) (time.Time, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return time.Time{}, fmt.Errorf("task repository: store is not initialized")
	}
	var timestamp string
	err := r.store.db.QueryRowContext(ctx, `
		SELECT e.timestamp
		FROM tasks t
		JOIN job_events e ON e.job_id=t.job_id
		WHERE t.task_id=? AND (e.event LIKE 'prefetch.%' OR e.event LIKE 'lease.%')
		ORDER BY julianday(e.timestamp) DESC, e.rowid DESC LIMIT 1`, taskID).Scan(&timestamp)
	if err != nil {
		if err == sql.ErrNoRows {
			return time.Time{}, nil
		}
		return time.Time{}, fmt.Errorf("task repository: read runtime prepare activity %s: %w", taskID, err)
	}
	if timestamp == "" {
		return time.Time{}, nil
	}
	parsed, err := parsePersistedWorkerTimestamp(timestamp, "job_events.timestamp")
	if err != nil {
		return time.Time{}, fmt.Errorf("task repository: parse runtime prepare activity %s: %w", taskID, err)
	}
	return parsed, nil
}

// taskColumns is the SELECT projection used by every Task read. Order
// MUST stay in sync with scanTask below. PR-2 (canonical-attempt-identity)
// added attempt_id + attempt_number; any later additions must update both
// the slice and the scanner.
var taskColumns = []string{
	"task_id", "job_id", "project_id", "render_plan_id",
	"executor_id", "executor_version", "status", "priority",
	"revision", "attempt_count", "attempt_id", "attempt_number",
	"worker_id", "lease_id",
	"ready_at", "started_at", "completed_at", "created_at", "updated_at",
	"depends_on",
}

func scanTask(row interface{ Scan(...interface{}) error }) (*taskgraph.Task, error) {
	var t taskgraph.Task
	var attemptID sql.NullString
	var readyAt, startedAt, completedAt sql.NullString
	var createdAt, updatedAt string
	var dependsOnJSON string
	err := row.Scan(
		&t.ID, &t.JobID, &t.ProjectID, &t.RenderPlanID,
		&t.ExecutorID, &t.ExecutorVersion, &t.Status, &t.Priority,
		&t.Revision, &t.AttemptCount, &attemptID, &t.AttemptNumber,
		&t.WorkerID, &t.LeaseID,
		&readyAt, &startedAt, &completedAt, &createdAt, &updatedAt,
		&dependsOnJSON,
	)
	if attemptID.Valid {
		t.AttemptID = attemptID.String
	}
	if err != nil {
		return nil, err
	}
	// depends_on is a JSON array of task IDs (migration 176). Parse failure
	// is a data-integrity error, not a soft default: an unparsable edge list
	// must fail the read so corrupted rows surface in telemetry instead of
	// silently changing readiness semantics.
	if err := taskgraph.UnmarshalDependsOn(dependsOnJSON, &t.DependsOn); err != nil {
		return nil, fmt.Errorf("task repository: scan %s: depends_on: %w", t.ID, err)
	}
	if readyAt.Valid && readyAt.String != "" {
		pt, e := parsePersistedWorkerTimestamp(readyAt.String, "tasks.ready_at")
		if e != nil {
			return nil, e
		}
		t.ReadyAt = &pt
	}
	if startedAt.Valid && startedAt.String != "" {
		pt, e := parsePersistedWorkerTimestamp(startedAt.String, "tasks.started_at")
		if e != nil {
			return nil, e
		}
		t.StartedAt = &pt
	}
	if completedAt.Valid && completedAt.String != "" {
		pt, e := parsePersistedWorkerTimestamp(completedAt.String, "tasks.completed_at")
		if e != nil {
			return nil, e
		}
		t.CompletedAt = &pt
	}
	// createdAt and updatedAt are non-nullable TIMESTAMP columns stored as
	// RFC3339 strings — must be parsed explicitly (sql.Scan cannot convert
	// a TEXT column into time.Time).
	pt, e := parsePersistedWorkerTimestamp(createdAt, "tasks.created_at")
	if e != nil {
		return nil, e
	}
	t.CreatedAt = pt
	pt, e = parsePersistedWorkerTimestamp(updatedAt, "tasks.updated_at")
	if e != nil {
		return nil, e
	}
	t.UpdatedAt = pt
	return &t, nil
}

// =====================================================================
// §9.5 invariant: Atomic Task + TaskAttempt transitions.
//
// The two-write pattern in handleTaskAccepted (Start + Create) and
// handleTaskResult (SetStatus|Fail + CompleteFinal) leaves a window
// where a process crash can leave Task terminal while the matching
// TaskAttempt is still RUNNING, OR where a Task is RUNNING with no
// active attempt at all. Audit invariant §9.5 ("Task RUNNING ⇒ Attempt
// RUNNING") demands these pairs commit together or not at all.
//
// The methods below are the SINGLE legal terminal-transition path for
// the task native dispatch. They open ONE transaction, perform both
// CAS statements, and either commit both or roll back both. Callers
// (gRPC handlers) MUST go through these methods; the original
// two-statement helpers above remain available for non-terminal
// idempotency bookkeeping but the §9.5-critical transitions are
// exclusively routed here.
// =====================================================================

// placementCandidateBatch is the default limit for ListReadyCandidates.
const placementCandidateBatch = 64

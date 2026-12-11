package grpcserver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"velox-server/internal/placement"
)

// A deterministic contract failure must be reported as REJECTED, not WAITING:
// WAITING is the transient "assets are not ready" answer and left the job
// RUNNING for tens of minutes (ticket belen-stefano-postmortem/05).
func TestPreparationGateRejectsInvalidAssemblyContract(t *testing.T) {
	const (
		workerID = "worker-rejected"
		taskID   = "task-rejected"
		jobID    = "job-rejected"
	)
	frs := &mockFutureReservationStore{
		payload: []byte(`{"compiled_render_plan_json":"{"}`),
	}
	h := buildHandler(t, true, frs)
	h.taskRepo = &compositeRepo{frs: frs}

	candidate := taskCandidate(taskID, jobID, 1)
	candidate.Executor = placement.ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}

	gate := h.getPrepGate()
	if gate == nil {
		t.Fatal("preparation gate is not wired")
	}
	decision, err := gate.EnsurePreparedWithReservations(context.Background(), workerID, candidate, nil)
	if decision != PreparationRejected {
		t.Fatalf("decision = %s, want REJECTED", decision)
	}
	if err == nil || !strings.Contains(err.Error(), "invalid compiled render plan") {
		t.Fatalf("error = %v, want the invalid-plan contract error", err)
	}
	if decision.String() != "REJECTED" {
		t.Fatalf("decision label = %q, want REJECTED", decision.String())
	}
}

type recordingTaskFailer struct {
	taskID   string
	reason   string
	revision int
	err      error
}

func (r *recordingTaskFailer) Fail(_ context.Context, id, reason string, revision int) error {
	r.taskID, r.reason, r.revision = id, reason, revision
	return r.err
}

type recordingJobFailer struct {
	jobID  string
	reason string
	err    error
}

func (r *recordingJobFailer) Fail(_ context.Context, id, reason string) error {
	r.jobID, r.reason = id, reason
	return r.err
}

// The rejection path must close the task and the parent job in the same tick,
// with the exact contract message and the candidate revision.
func TestFailPreparationRejectedTaskClosesTaskAndJob(t *testing.T) {
	tasks := &recordingTaskFailer{}
	jobs := &recordingJobFailer{}
	reason := "preparation gate: task contract rejected: source_range_out_of_bounds"

	if err := failPreparationRejectedTask(context.Background(), tasks, jobs, "task-1", "job-1", reason, 7); err != nil {
		t.Fatalf("failPreparationRejectedTask: %v", err)
	}
	if tasks.taskID != "task-1" || tasks.revision != 7 || tasks.reason != reason {
		t.Fatalf("task fail = %+v, want task-1 revision 7 with the contract reason", tasks)
	}
	if jobs.jobID != "job-1" || jobs.reason != reason {
		t.Fatalf("job fail = %+v, want job-1 with the contract reason", jobs)
	}
}

// The task is the mandatory half: if it cannot be failed, the helper must
// report it instead of pretending the rejection was handled.
func TestFailPreparationRejectedTaskReturnsTaskFailure(t *testing.T) {
	tasks := &recordingTaskFailer{err: errors.New("task CAS lost")}
	jobs := &recordingJobFailer{}
	err := failPreparationRejectedTask(context.Background(), tasks, jobs, "task-1", "job-1", "rejected", 2)
	if err == nil || !strings.Contains(err.Error(), "task CAS lost") {
		t.Fatalf("error = %v, want the task failure", err)
	}
	if jobs.jobID != "" {
		t.Fatalf("job was failed after the task failure: %+v", jobs)
	}
}

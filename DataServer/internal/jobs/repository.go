package jobs

import (
	"context"
)

// Filter narrows list queries on the Reader surface.
// Zero-value means "no filter" — all jobs are returned.
type Filter struct {
	Statuses []JobStatus // empty = all statuses
	Limit    int         // 0 = all
}

// Counts is the aggregate count by status returned by Reader.Counts.
type Counts map[JobStatus]int64

// Reader is the read-only job query surface.
// Implemented by store.SQLiteJobRepository.
type Reader interface {
	// Get returns a single job by ID, or (nil, nil) on missing.
	Get(ctx context.Context, id string) (*Job, error)

	// List returns jobs matching the filter.
	List(ctx context.Context, filter Filter) ([]Job, error)

	// Counts returns the aggregate count of jobs grouped by status.
	Counts(ctx context.Context) (Counts, error)
}

// CancelSource names the authority that cancelled a job. It is persisted so
// the Producer can distinguish a temporary lane-busy deferral from a
// deterministic asset failure.
const (
	CancelSourceOwner            = "owner"
	CancelSourceLaneBusy         = "lane_busy"
	CancelSourceWorkerShutdown   = "worker_shutdown"
	CancelSourceAssetPreparation = "asset_preparation"
	CancelSourceRemoteCancelled  = "remote_cancelled"
	CancelSourceReconciler       = "reconciler"
)

// CancelCommand carries the structured provenance of one cancellation.
// Reason is required; Source defaults to owner for legacy callers.
type CancelCommand struct {
	Reason string
	Source string
	Actor  string
}

// Writer is the canonical write-only job mutation surface.
// Implemented by store.SQLiteJobRepository.
//
// fix/remove-job-lease-ops: Lease, Start, FailWithRetry, ReleaseLease,
// RenewLease, ClaimNext, ClaimNextForProfile, RequeueExpiredLeases, and
// RecordRenderFinished are REMOVED. Lease/claim/reap/retry operations
// now live exclusively in the Task domain (taskgraph.Repository,
// taskattempts.Repository). The Job Writer surface is reduced to pure
// status transitions (SetStatus, Fail, Cancel) and idempotent
// bookkeeping (Delete).
type Writer interface {
	// SetStatus performs a CAS status change from → to.
	// Returns ErrTransitionConflict if the precondition does not hold.
	SetStatus(ctx context.Context, id string, from, to JobStatus) error

	// Fail marks a job FAILED and records the reason. Single-tx:
	// UPDATE + history + event + outbox. Rejects terminal jobs.
	Fail(ctx context.Context, id string, reason string) error

	// Cancel transitions a job to CANCELLED. Idempotent on terminal
	// states. Single-tx: UPDATE + history + event.
	Cancel(ctx context.Context, id, reason string, revision int) error

	// CancelWithReason is Cancel with persisted provenance. The legacy
	// Cancel delegates here with Source=owner.
	CancelWithReason(ctx context.Context, id string, cmd CancelCommand, revision int) error

	// Delete hard-deletes a job and its supplementary rows from persistence.
	// Returns no error if the job is already gone (idempotent).
	Delete(ctx context.Context, id string) error
}

// Repository combines Reader and Writer into a single job persistence contract.
// There must be exactly ONE concrete implementation — store.SQLiteJobRepository.
//
// This is the canonical interface for job persistence (Ondata 3 complete,
// PR15.5 promoted PR3 write paths).
//
// Compile-time assertion:
//
//	var _ Repository = (*store.SQLiteJobRepository)(nil)
type Repository interface {
	Reader
	Writer
}

package store

import (
	"velox-server/internal/jobs"
)

// JobRecord is the DB-row representation of a job. It carries all SQL
// columns including raw JSON blobs (PayloadJSON). This is NOT the domain
// model — see internal/jobs.Job for the canonical business aggregate.
//
// PR15.5: the legacy `type Job = JobRecord` alias was removed. All callers
// now reference JobRecord directly.
//
// PR #6: All 5 requirements fields live in dedicated columns only.
// They are read directly by claim paths (ClaimNextPendingJob,
// ClaimNextPendingJobForWorker) via reconstructRankRequirements.
// No JSON fallback exists — the _requirements sub-object was stripped
// from request_json/result_json by migration 047.
// PR #9: assigned_to, claimed_by, lease_id, lease_expiry, retry_count
// dropped from jobs table (migration 048). Runtime state lives on
// job_attempts + tasks now; lease identity flows through result_json.
type JobRecord struct {
	JobID        string         `json:"job_id"`
	Status       jobs.JobStatus `json:"status"`
	VideoName    string         `json:"video_name,omitempty"`
	ProjectID    string         `json:"project_id,omitempty"`
	Revision     int            `json:"revision"`
	MaxRetries   int            `json:"max_retries"`
	CreatedAt    string         `json:"created_at,omitempty"`
	UpdatedAt    string         `json:"updated_at,omitempty"`
	StartedAt    string         `json:"started_at,omitempty"`
	CompletedAt  string         `json:"completed_at,omitempty"`
	CancelledAt  string         `json:"cancelled_at,omitempty"`
	RunID        string         `json:"run_id,omitempty"`
	PayloadJSON  string         `json:"-"`
	ErrorCode    string         `json:"error_code,omitempty"`
	ErrorMessage string         `json:"error_message,omitempty"`
	CancelReason string         `json:"cancel_reason,omitempty"`
	CancelSource string         `json:"cancel_source,omitempty"`

	// PR #6: per-job placement needs (canonical). All 5 fields live in
	// dedicated columns; no JSON fallback exists anymore.
	RequiredResourceClass    string  `json:"required_resource_class,omitempty"`
	RequiredTemporalMode     string  `json:"required_temporal_mode,omitempty"`
	RequiredDeterministic    bool    `json:"required_deterministic,omitempty"`
	RequiredCacheable        bool    `json:"required_cacheable,omitempty"`
	RequiredMinBandwidthMbps float64 `json:"required_min_bandwidth_mbps,omitempty"`
}

// PR #8: dead code after CreateJob was dropped from SQLiteJobRepository.
// The canonical creation path is now AtomicJobTaskCreator.CreateJobWithTask
// which reads job.Requirements from the *jobs.Job domain model directly.

// ClaimParams carries worker identity and the timestamp at claim time.
// AllowedJobTypes is the worker capability filter — empty means "no filter".
//
// fix/remove-job-lease-ops: ClaimParams, ClaimResult, ClaimResultJSON,
// RecordRenderFinishedCommand, ErrRecordRenderFinishedNotFound, and
// ErrNoClaimableJob are REMOVED (their implementations were deleted).

// TransitionParams encodes a CAS-style state change.
//
// ExpectedStatus is the status the caller last observed; NewStatus is the
// desired successor; Revision is the optimistic-locking counter. Both fields
// are evaluated atomically inside the repository — callers do not see
// BeginTx/Commit.
type TransitionParams struct {
	JobID          string
	ExpectedStatus jobs.JobStatus
	NewStatus      jobs.JobStatus
	Revision       int
}

// fix/remove-job-lease-ops: ErrNoClaimableJob is REMOVED.
// ErrTransitionConflict (the shared CAS sentinel) is re-exported from
// internal/storecore via db_errors.go.

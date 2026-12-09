// Package placement / reasons.go
//
// Typed rejection codes used by the Matcher, metrics, and diagnostics.
// Every placement decision that does NOT produce a candidate MUST emit
// rejection records so observability can distinguish "no work available"
// from "work exists but is incompatible with this worker".
package placement

// RejectionCode is a stable, low-cardinality string suitable for log
// fields and Prometheus label values.
type RejectionCode string

const (
	// RejectWorkerNotReady — the worker has not yet signalled full readiness.
	RejectWorkerNotReady RejectionCode = "worker_not_ready"

	// RejectSessionInactive — the session is not alive (disconnected / expired).
	RejectSessionInactive RejectionCode = "session_inactive"

	// RejectWorkerDraining — the worker is draining and should not receive new work.
	RejectWorkerDraining RejectionCode = "worker_draining"

	// RejectCapacityFull — the worker has no free task slots (max_parallel_jobs reached).
	RejectCapacityFull RejectionCode = "capacity_full"

	// RejectUnsupportedExecutor — the worker does not advertise the
	// (executor_id, executor_version) pair required by the task.
	RejectUnsupportedExecutor RejectionCode = "unsupported_executor"

	// RejectMissingCapability — the worker is missing a required capability
	// string (e.g. "artifact.commit.v1").
	RejectMissingCapability RejectionCode = "missing_capability"

	// RejectInvalidTaskRequirement — the task's executor key is invalid
	// (empty ID or zero version).
	RejectInvalidTaskRequirement RejectionCode = "invalid_task_requirement"

	// RejectPlacementPinExcluded — the master is currently pinned to a
	// different worker_id via VELOX_PLACEMENT_PIN_WORKER_ID, so this
	// worker is excluded from matchmaking even though all other gates
	// might have passed. Operator-driven deterministic-pick used by
	// tests/worker-cert/smoke_one.sh; emits a distinct reason so
	// dashboards can distinguish "intentionally pinned out" from a
	// genuine capability/capacity miss. Empty pin disables (the
	// matcher then behaves as the pre-pin stateless engine).
	RejectPlacementPinExcluded RejectionCode = "placement_pin_excluded"

	// RejectPlacementPinMismatch — the task carries a per-job
	// placement_pin_worker_id and the current worker does not match
	// it. Unlike the global master pin (RejectPlacementPinExcluded),
	// this is a per-task gate: the task can still be dispatched to
	// the pinned worker on a subsequent tick when that worker
	// connects. Benchmark harnesses (sequential_bench.sh) use this
	// to target specific workers without drain/resume.
	RejectPlacementPinMismatch RejectionCode = "placement_pin_mismatch"

	// RejectWarmAffinityDeferred — the task's input assets are already in
	// another eligible worker's CAS, so this worker defers the claim instead
	// of turning the warm run into a full download. This is a soft placement
	// signal: the task remains READY and the warmest worker claims it.
	RejectWarmAffinityDeferred RejectionCode = "warm_affinity_deferred"
)

// Rejection describes why a single candidate was skipped.
type Rejection struct {
	TaskID string
	Code   RejectionCode
	Detail string
}

// Package taskgraph defines the canonical Task domain model for distributed
// rendering. A Task is the unit of work assigned to a single worker execution.
//
// LifecycleService manages transactional task state transitions.
// Repository is the canonical persistence contract.
package taskgraph

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// LifecycleService manages transactional task state transitions.
type LifecycleService struct {
	repo Repository
	// onTaskReady is an optional post-commit observer. It is used by the
	// control plane to start deferred preparation when a task created in
	// PENDING becomes READY after the enqueue hook already ran.
	onTaskReady func(context.Context, string)
	// jobsRepo is the canonical jobs-side surface ExpireTaskLease uses
	// to read retry budgets (jobs.max_retries) and post-commit-update
	// the Job aggregate when retries are exhausted. Wires this
	// post-commit so the reap atomic stays single-domain.
	jobsRepo JobsRetryQuerier
	// now is overridable for tests; nil falls back to time.Now().UTC().
	now func() time.Time
}

// JobRetryView is the narrow projection of a parent Job that the lease
// reaper needs: the retry budget and whether the Job is already terminal.
// It is defined in taskgraph (not imported from jobs) so the taskgraph
// package has no hard dependency on the jobs package — jobs/enqueue
// imports taskgraph, so importing jobs back would recreate the
// jobs↔taskgraph directory cycle. The composition root adapts the
// concrete jobs repository onto this view.
type JobRetryView struct {
	// MaxRetries is the configured retry budget (0 means default 3).
	MaxRetries int
	// Terminal is true when the Job is already FAILED/SUCCEEDED/CANCELLED.
	Terminal bool
}

// JobsRetryQuerier is the narrow jobs-side surface ExpireTaskLease uses.
// Defined as an interface so LifecycleService has no hard dependency on
// the jobs.Repository surface and tests can substitute a stub.
type JobsRetryQuerier interface {
	// Get returns the retry-budget view of the Job by ID, or (nil, nil)
	// on missing.
	Get(ctx context.Context, id string) (*JobRetryView, error)
	// Fail marks the job FAILED with the given reason.
	Fail(ctx context.Context, id string, reason string) error
}

type staleRuntimePrepareFailer interface {
	FailStaleRuntimePrepare(ctx context.Context, taskID, reason string) (bool, error)
}

type runtimePrepareActivityReader interface {
	LastRuntimePrepareActivity(ctx context.Context, taskID string) (time.Time, error)
}

// DefaultRuntimeAssetsPrepareTTL is the inactivity window for a Master PREPARE
// that never receives FINALIZE. Worker prefetch and certification can exceed
// this duration in total; durable prefetch/lease activity moves the watchdog
// forward so it does not kill a progressing preparation.
const DefaultRuntimeAssetsPrepareTTL = 45 * time.Minute

// DefaultTaskStartTimeout bounds how long a claimed task may remain LEASED
// with its attempt still PENDING. It is separate from the long execution
// lease: a worker that never accepts an offer must not reserve capacity for
// the full task lease TTL.
const DefaultTaskStartTimeout = 2 * time.Minute

// NewLifecycleService constructs the transactional LifecycleService.
func NewLifecycleService(repo Repository) (*LifecycleService, error) {
	if repo == nil {
		return nil, fmt.Errorf("taskgraph.Repository is required")
	}
	return &LifecycleService{repo: repo, now: func() time.Time { return time.Now().UTC() }}, nil
}

// SetJobsRepo wires the jobs-side retry querier into the lifecycle
// service. Optional: when not set, ExpireTaskLease works without Job
// aggregate updates (the audit's "update Job aggregate when retries
// exhausted" step is skipped, all reaped tasks revert to READY).
func (l *LifecycleService) SetJobsRepo(jobsRepo JobsRetryQuerier) {
	l.jobsRepo = jobsRepo
}

// SetClock overrides the now() function used by ExpireTaskLease's
// post-commit jobsRepo path. Tests use this to drive deterministic
// timestamps. nil is a no-op (production keeps the default).
func (l *LifecycleService) SetClock(now func() time.Time) {
	if now != nil {
		l.now = now
	}
}

// WithTaskReadyHook installs the post-commit observer for PENDING→READY
// transitions. The hook is deliberately a narrow job-ID seam so taskgraph
// remains independent from the gRPC/prefetch implementation.
func (l *LifecycleService) WithTaskReadyHook(hook func(context.Context, string)) *LifecycleService {
	if l != nil {
		l.onTaskReady = hook
	}
	return l
}

// Repo exposes the canonical taskgraph.Repository.
func (l *LifecycleService) Repo() Repository { return l.repo }

// FailStaleRuntimeAssetPrepares fails jobs still waiting for runtime assets
// after the prepare TTL. The repository owns the atomic parent/task transition;
// this sweep only selects eligible candidates.
func (l *LifecycleService) FailStaleRuntimeAssetPrepares(ctx context.Context, now time.Time, limit int) (int, error) {
	if l == nil || l.repo == nil {
		return 0, fmt.Errorf("taskgraph: lifecycle repository is required")
	}
	specs, ok := l.repo.(TaskSpecStore)
	if !ok {
		return 0, fmt.Errorf("taskgraph: runtime prepare expiry requires task spec storage")
	}
	failer, ok := l.repo.(staleRuntimePrepareFailer)
	if !ok {
		return 0, fmt.Errorf("taskgraph: runtime prepare expiry requires atomic job failure")
	}
	if now.IsZero() {
		now = l.now().UTC()
	}
	if limit <= 0 {
		limit = 100
	}
	tasks, err := l.repo.List(ctx, Filter{Statuses: []Status{StatusPending, StatusReady}, Limit: limit})
	if err != nil {
		return 0, fmt.Errorf("taskgraph: list pending runtime prepares: %w", err)
	}
	cutoff := now.Add(-DefaultRuntimeAssetsPrepareTTL)
	activityReader, tracksActivity := l.repo.(runtimePrepareActivityReader)
	failed := 0
	for _, task := range tasks {
		if task.JobID == "" || task.CreatedAt.IsZero() {
			continue
		}
		payload, err := specs.GetTaskSpecPayload(ctx, task.ID)
		if err != nil {
			return failed, fmt.Errorf("taskgraph: read prepare payload %s: %w", task.ID, err)
		}
		pending, _ := payload["runtime_assets_pending"].(bool)
		if !pending {
			continue
		}
		// The PREPARE watchdog owns only jobs that have not accepted FINALIZE.
		// A queued/running finalization may still have runtime assets pending
		// while its durable work completes; its own coordinator and retry policy
		// now own the deadline.
		finalizeKey, _ := payload["runtime_finalize_idempotency_key"].(string)
		finalizeState, _ := payload["runtime_finalize_status"].(string)
		if strings.TrimSpace(finalizeKey) != "" || finalizeState != "" || payload["runtime_finalize_request"] != nil {
			continue
		}
		lastActivity := task.CreatedAt
		if task.UpdatedAt.After(lastActivity) {
			lastActivity = task.UpdatedAt
		}
		if tracksActivity {
			observed, activityErr := activityReader.LastRuntimePrepareActivity(ctx, task.ID)
			if activityErr != nil {
				return failed, fmt.Errorf("taskgraph: read runtime prepare activity %s: %w", task.ID, activityErr)
			}
			if observed.After(lastActivity) {
				lastActivity = observed
			}
		}
		deadline := lastActivity.Add(DefaultRuntimeAssetsPrepareTTL)
		if rawReceipt, ok := payload["runtime_prepare_receipt"].(map[string]interface{}); ok {
			if expiresAt, ok := rawReceipt["expires_at"].(string); ok {
				if receiptDeadline, parseErr := time.Parse(time.RFC3339Nano, expiresAt); parseErr == nil && receiptDeadline.After(deadline) {
					deadline = receiptDeadline
				}
			}
		}
		if !now.After(deadline) || lastActivity.After(cutoff) {
			continue
		}
		changed, err := failer.FailStaleRuntimePrepare(ctx, task.ID, "runtime assets were not finalized before the prepare TTL expired")
		if err != nil {
			continue // A concurrent FINALIZE, cancellation or terminal result won.
		}
		if !changed {
			continue
		}
		failed++
	}
	return failed, nil
}

// Transition validates and executes a status transition.
func (l *LifecycleService) Transition(ctx context.Context, id string, from, to Status, revision int) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("taskgraph: illegal transition %s → %s", from, to)
	}
	return l.repo.SetStatus(ctx, id, from, to, revision)
}

// Lease transitions READY → LEASED and assigns a worker.
func (l *LifecycleService) Lease(ctx context.Context, id, workerID, leaseID string) error {
	if id == "" || workerID == "" || leaseID == "" {
		return fmt.Errorf("taskgraph.Lease: missing identity")
	}
	return l.repo.Lease(ctx, id, workerID, leaseID)
}

// Start transitions LEASED → RUNNING.
func (l *LifecycleService) Start(ctx context.Context, id, workerID, leaseID string, attempt, revision int) error {
	if id == "" || workerID == "" || leaseID == "" {
		return fmt.Errorf("taskgraph.Start: missing identity")
	}
	return l.repo.Start(ctx, id, workerID, leaseID, attempt, revision)
}

// Fail marks a task FAILED.
func (l *LifecycleService) Fail(ctx context.Context, id, reason string, revision int) error {
	if id == "" {
		return fmt.Errorf("taskgraph.Fail: empty taskID")
	}
	return l.repo.Fail(ctx, id, reason, revision)
}

// RenewLease extends a currently-leased or running task's deadline
// (PR-03 / fix/task-lease-renewal-protocol). Validates non-empty
// identity and non-zero expiry, then delegates to the repository's
// CAS which accepts the task in either LEASED or RUNNING state and
// gates on the (task_id, worker_id, lease_id, revision) tuple — no
// attempt_id predicate (AcceptTaskAtomic is the SOLE writer of
// attempt_id; see Repository.RenewLease for the full CAS contract).
func (l *LifecycleService) RenewLease(ctx context.Context, id, workerID, leaseID string, expiry time.Time, revision int) error {
	if id == "" || workerID == "" || leaseID == "" {
		return fmt.Errorf("taskgraph.RenewLease: missing identity (task=%q worker=%q lease=%q)",
			id, workerID, leaseID)
	}
	if expiry.IsZero() {
		return fmt.Errorf("taskgraph.RenewLease: empty expiry")
	}
	return l.repo.RenewLease(ctx, id, workerID, leaseID, expiry.UTC(), revision)
}

// RequeueExpiredLeases scans tasks whose lease has expired as
// RequeueCandidate rows (SELECT-only; the per-row atomic write
// is ExpireTaskLeaseAtomic). The caller-supplied nowRFC3339 lets the
// supervisor pin the sweep time so the tick is deterministic across
// goroutines.
func (l *LifecycleService) RequeueExpiredLeases(ctx context.Context, nowRFC3339 string, limit int) ([]RequeueCandidate, error) {
	if nowRFC3339 == "" {
		return nil, fmt.Errorf("taskgraph.RequeueExpiredLeases: empty nowRFC3339")
	}
	if limit <= 0 {
		limit = 100
	}
	return l.repo.RequeueExpiredLeases(ctx, nowRFC3339, limit)
}

// ExpireTaskLease wraps the audit-mandated reap for one task:
//
//  1. derive retry budget from the parent Job (jobs.max_retries, 0 default 3)
//  2. call Repository.ExpireTaskLeaseAtomic with candidate.LeaseID
//     and candidate.LeaseExpiresAt as the OBSERVED values the reaper
//     pulled from the SELECT phase
//  3. if AttemptsExhausted, post-commit Job update via jobsRepo.Fail
//
// The Job update runs OUTSIDE the atomic so the audit-strict transactional
// boundary (Task + Attempt CAS in one tx) is preserved. A failure to
// update the Job is surfaced but does NOT roll back the Task reap \u2014 the
// Task is already terminal; the next supervisor tick deduplicates.
func (l *LifecycleService) ExpireTaskLease(ctx context.Context, candidate RequeueCandidate) (ExpireResult, error) {
	if candidate.ID == "" {
		return ExpireResult{}, fmt.Errorf("taskgraph.ExpireTaskLease: candidate.ID is empty")
	}
	if candidate.LeaseID == "" {
		return ExpireResult{}, fmt.Errorf("taskgraph.ExpireTaskLease: candidate.LeaseID is empty for %s", candidate.ID)
	}

	// Retry budget derivation. Default to 3 when the jobs-side dependency is
	// intentionally not wired or the parent job is absent. Once the dependency
	// is wired, lookup errors must surface: silently using an unverified budget
	// can turn a recoverable task into a terminal failure (or vice versa).
	maxRetries := 3
	if l.jobsRepo != nil && candidate.ID != "" {
		t, terr := l.repo.Get(ctx, candidate.ID)
		if terr != nil {
			return ExpireResult{}, fmt.Errorf("taskgraph.ExpireTaskLease: retry budget task lookup: %w", terr)
		}
		if t != nil && t.JobID != "" {
			job, jerr := l.jobsRepo.Get(ctx, t.JobID)
			if jerr != nil {
				return ExpireResult{}, fmt.Errorf("taskgraph.ExpireTaskLease: retry budget job lookup: %w", jerr)
			}
			if job != nil && job.MaxRetries > 0 {
				maxRetries = job.MaxRetries
			}
		}
	}

	res, err := l.repo.ExpireTaskLeaseAtomic(
		ctx,
		candidate.ID,
		candidate.LeaseID,
		candidate.LeaseExpiresAt,
		maxRetries,
	)
	if err != nil {
		return res, fmt.Errorf("taskgraph.ExpireTaskLease: atomic reap: %w", err)
	}

	// Post-commit Job aggregate update when retries are exhausted.
	// The Task reap has already committed, so an error here is returned with
	// the successful reap result. The reconciler can retry the parent aggregate
	// update without re-running the lease transition.
	if res.AttemptsExhausted && l.jobsRepo != nil && candidate.ID != "" {
		t, terr := l.repo.Get(ctx, candidate.ID)
		if terr != nil {
			return res, fmt.Errorf("taskgraph.ExpireTaskLease: post-reap task lookup: %w", terr)
		}
		if t == nil || t.JobID == "" {
			return res, fmt.Errorf("taskgraph.ExpireTaskLease: post-reap task %s has no parent job", candidate.ID)
		}
		job, jerr := l.jobsRepo.Get(ctx, t.JobID)
		if jerr != nil {
			return res, fmt.Errorf("taskgraph.ExpireTaskLease: post-reap job lookup: %w", jerr)
		}
		if job == nil {
			return res, fmt.Errorf("taskgraph.ExpireTaskLease: post-reap parent job %s not found", t.JobID)
		}
		if !job.Terminal {
			if failErr := l.jobsRepo.Fail(
				ctx, t.JobID,
				fmt.Sprintf("LEASE_EXPIRED_RETRIES_EXHAUSTED: task %s tripped retry budget via master-side reap", candidate.ID),
			); failErr != nil {
				return res, fmt.Errorf("taskgraph.ExpireTaskLease: post-reap job fail: %w", failErr)
			}
		}
	}

	res.TaskID = candidate.ID
	return res, nil
}

// TickReadiness evaluates PENDING tasks and transitions them to READY
// when their dependencies are resolved (PR #4: real dependency verification).
//
// For each PENDING task, the dispatcher checks whether ALL tasks in
// t.DependsOn are SUCCEEDED before flipping to READY. Tasks with no
// dependencies (DependsOn empty, the single-task model) transition
// unconditionally. CAS failures from concurrent goroutines are non-fatal.
//
// The same tick owns failure propagation (Track 4 §2): the full PENDING
// snapshot is evaluated against the terminal-failed set, and every task
// transitively downstream of a failed/cancelled/timed-out dependency is
// CANCELLED instead of being left PENDING forever (its readiness
// predicate can never become true). A dependency in a non-SUCCEEDED
// terminal state is only visible when its row appears in the same
// snapshot; terminal dependencies outside the PENDING window are read
// individually so propagation does not wait for the next snapshot that
// happens to include them.
//
// Returns the number of tasks transitioned to READY. Tasks cancelled by
// failure propagation are NOT counted. limit caps how many tasks are
// scanned per tick; 0 uses the safe default of 100.
func (l *LifecycleService) TickReadiness(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	tasks, err := l.repo.List(ctx, Filter{
		Statuses: []Status{StatusPending},
		Limit:    limit,
	})
	if err != nil {
		return 0, fmt.Errorf("taskgraph.TickReadiness: list PENDING: %w", err)
	}

	// Failure propagation pass. A PENDING task whose DependsOn references a
	// task in a non-SUCCEEDED terminal state is doomed: cancel it and
	// propagate transitively through the PENDING snapshot.
	l.propagateFailures(ctx, tasks)

	var transitioned int
	for _, t := range tasks {
		// A retry may remain PENDING until its durable backoff expires.
		if t.ReadyAt != nil && t.ReadyAt.After(time.Now()) {
			continue
		}
		// PR #4: verify real dependencies before transitioning.
		// Single-task model (empty DependsOn) always passes.
		satisfied, depErr := l.repo.AreDependenciesSatisfied(ctx, t.DependsOn)
		if depErr != nil {
			continue
		}
		if !satisfied {
			continue
		}
		if err := l.repo.SetStatus(ctx, t.ID, StatusPending, StatusReady, t.Revision); err != nil {
			// CAS failure (another goroutine raced) is non-fatal — skip.
			continue
		}
		transitioned++
		if l.onTaskReady != nil && t.JobID != "" {
			go l.onTaskReady(context.WithoutCancel(ctx), t.JobID)
		}
	}
	return transitioned, nil
}

// propagateFailures cancels every PENDING task transitively downstream of
// a terminal-failed dependency. tasks is the PENDING snapshot this tick
// already holds; terminal dependency states outside the snapshot are
// resolved with individual Get calls (PENDING graphs are the common case,
// so the extra reads only fire for tasks that actually declare edges).
// CAS conflicts (a concurrent transition moved the task meanwhile) are
// non-fatal: the next tick re-evaluates.
func (l *LifecycleService) propagateFailures(ctx context.Context, tasks []Task) {
	if len(tasks) == 0 {
		return
	}
	byID := make(map[string]Task, len(tasks))
	for _, t := range tasks {
		byID[t.ID] = t
	}

	// Resolve the effective status of every referenced dependency.
	depStatus := make(map[string]Status)
	getDepStatus := func(depID string) (Status, bool) {
		if s, ok := depStatus[depID]; ok {
			return s, true
		}
		if t, ok := byID[depID]; ok {
			depStatus[depID] = t.Status
			return t.Status, true
		}
		row, err := l.repo.Get(ctx, depID)
		if err != nil || row == nil {
			// Unknown dependencies are not a failure signal: the task stays
			// PENDING (AreDependenciesSatisfied already gates on it).
			depStatus[depID] = ""
			return "", false
		}
		depStatus[depID] = row.Status
		return row.Status, true
	}

	// Seed: PENDING tasks with at least one terminal-failed dependency.
	seeded := map[string]struct{}{}
	queue := make([]string, 0, len(tasks))
	for _, t := range tasks {
		for _, dep := range t.DependsOn {
			s, ok := getDepStatus(dep)
			if !ok || s == "" {
				continue
			}
			if s == StatusFailed || s == StatusCancelled || s == StatusTimedOut {
				if _, seen := seeded[t.ID]; !seen {
					seeded[t.ID] = struct{}{}
					queue = append(queue, t.ID)
				}
				break
			}
		}
	}
	if len(queue) == 0 {
		return
	}

	// BFS through the PENDING snapshot's reverse edges.
	downstream := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		for _, dep := range t.DependsOn {
			downstream[dep] = append(downstream[dep], t.ID)
		}
	}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		t, ok := byID[id]
		if !ok || t.Status != StatusPending {
			continue
		}
		if err := l.repo.SetStatus(ctx, t.ID, StatusPending, StatusCancelled, t.Revision); err != nil {
			// CAS conflict: the task moved concurrently. Skip; its dependents
			// will be re-evaluated on the next tick against the new state.
			continue
		}
		t.Status = StatusCancelled
		byID[t.ID] = t
		for _, child := range downstream[id] {
			if _, seen := seeded[child]; !seen {
				seeded[child] = struct{}{}
				queue = append(queue, child)
			}
		}
	}
}

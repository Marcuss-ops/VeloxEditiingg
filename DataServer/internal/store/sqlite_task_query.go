package store

// sqlite_task_query.go: read-side query methods for the task repository.
// Pure SELECTs / scans — no INSERT/UPDATE/DELETE statements in here.
// Extracted from sqlite_task_repository.go so each sister file owns a
// single concern (queries vs CRUD vs lease/atomic transitions).

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"velox-server/internal/placement"

	"velox-shared/assetref"
	"velox-shared/contract"
	"velox-shared/dispatchable"
	"velox-shared/taskcontract"
)

// IsAllAttemptCommitsCommittedForTasks is the Phase 2.8 roll-up gate
// consumed by TaskReportIngestionService.maybeTransitionJob. Returns
// true iff every taskID has an attempt_commits row with status='COMMITTED'.
// Tasks with no attempt_commits row (legacy pre-Phase-2 paths or
// pre-commit-protocol workers) are treated as NOT-committed and block
// the Job's AWAITING_ARTIFACT promotion.
//
// Distinct CAST ensures the COUNT only counts rows that are uniquely
// matched per task_id; duplicates from re-declaration (UNIQUE
// task_id+attempt_id is a different layer) are still distinct here.
//
// Empty taskIDs returns false (defensive: nothing to commit).
func (r *SQLiteTaskRepository) IsAllAttemptCommitsCommittedForTasks(ctx context.Context, taskIDs []string) (bool, error) {
	if r.store == nil || r.store.db == nil {
		return false, fmt.Errorf("task repository: store not initialized")
	}
	if len(taskIDs) == 0 {
		return false, nil
	}
	placeholders := strings.Repeat(",?", len(taskIDs))[1:]
	args := make([]interface{}, len(taskIDs))
	for i, id := range taskIDs {
		args[i] = id
	}
	var committed int
	err := r.store.db.QueryRowContext(ctx,
		`SELECT COUNT(DISTINCT task_id) FROM attempt_commits
		  WHERE task_id IN (`+placeholders+`) AND status = 'COMMITTED'`,
		args...,
	).Scan(&committed)
	if err != nil {
		return false, fmt.Errorf("task repository: IsAllAttemptCommitsCommittedForTasks: %w", err)
	}
	return committed == len(taskIDs), nil
}

// AreDependenciesSatisfied returns true when all tasks in dependsOn
// have status SUCCEEDED. Returns true when dependsOn is empty.
// PR #4: used by TickReadiness for real dependency verification.
func (r *SQLiteTaskRepository) AreDependenciesSatisfied(ctx context.Context, dependsOn []string) (bool, error) {
	if len(dependsOn) == 0 {
		return true, nil
	}
	placeholders := strings.Repeat(",?", len(dependsOn))[1:]
	args := make([]interface{}, len(dependsOn))
	for i, id := range dependsOn {
		args[i] = id
	}
	var count int
	query := fmt.Sprintf(
		`SELECT COUNT(*) FROM tasks
		 WHERE task_id IN (%s) AND status = 'SUCCEEDED'`,
		placeholders,
	)
	err := r.store.db.QueryRowContext(ctx, query, args...).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("task deps check: %w", err)
	}
	return count == len(dependsOn), nil
}

// ListReadyCandidates returns lightweight task metadata rows for the
// placement matcher. Only the columns needed for placement decisions
// are projected — the shared SELECT in shared/dispatchable fetches
// a superset (incl. payload_json via LEFT JOIN task_specs), but the
// scheduler ignores Payload here. Full payloads are still loaded
// lazily on ClaimTaskForWorkerAtomic.
//
// The SQL itself lives in shared/dispatchable to keep the WHERE /
// ORDER BY contract in ONE place. The asset-cache snapshot service
// (Pass 5) consumes the same SELECT via the same shared function so
// that snapshot ordering tracks scheduler ordering exactly.
//
// limit <= 0 falls back to placementCandidateBatch (the scheduler's
// own default), deferring the canonical DefaultLimit constant in
// shared to the snapshot service only.
func (r *SQLiteTaskRepository) ListReadyCandidates(ctx context.Context, limit int) ([]placement.TaskCandidate, error) {
	return r.listReadyCandidates(ctx, limit, 0, false)
}

// ListReadyCandidatesPage returns a page of READY task candidates in the
// canonical priority/FIFO order. Future-asset planning uses this to avoid
// permanently hiding jobs beyond its first candidate window.
func (r *SQLiteTaskRepository) ListReadyCandidatesPage(ctx context.Context, limit, offset int) ([]placement.TaskCandidate, error) {
	return r.listReadyCandidates(ctx, limit, offset, true)
}

// FutureTaskCandidateByJobID returns one unassigned PENDING or READY task by
// job identity. Future-asset planning uses this to prewarm source assets while
// creator jobs are waiting for generated runtime media to be finalized.
func (r *SQLiteTaskRepository) FutureTaskCandidateByJobID(ctx context.Context, jobID string) (placement.TaskCandidate, bool, error) {
	if r == nil || r.store == nil || r.store.db == nil {
		return placement.TaskCandidate{}, false, fmt.Errorf("task repository: store not initialized")
	}
	const query = `SELECT t.task_id,t.job_id,t.revision,t.priority,t.attempt_count,t.created_at,t.executor_id,t.executor_version,
COALESCE(GROUP_CONCAT(tr.capability),''),COALESCE(ts.payload_json,'')
FROM tasks t
LEFT JOIN task_requirements tr ON tr.task_id=t.task_id
LEFT JOIN task_specs ts ON ts.task_id=t.task_id
WHERE t.job_id=? AND t.status IN ('PENDING','READY') AND (t.worker_id='' OR t.worker_id IS NULL)
GROUP BY t.task_id ORDER BY t.created_at ASC,t.task_id ASC LIMIT 1`
	var job dispatchable.Job
	var createdAt, capabilities, payload string
	err := r.store.db.QueryRowContext(ctx, query, jobID).Scan(&job.TaskID, &job.JobID, &job.Revision, &job.Priority, &job.AttemptCount, &createdAt, &job.ExecutorID, &job.ExecutorVersion, &capabilities, &payload)
	if err == sql.ErrNoRows {
		return placement.TaskCandidate{}, false, nil
	}
	if err != nil {
		return placement.TaskCandidate{}, false, err
	}
	job.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdAt)
	if strings.TrimSpace(capabilities) != "" {
		job.RequiredCapabilities = strings.Split(capabilities, ",")
	}
	job.Payload = []byte(payload)
	var payloadMap map[string]interface{}
	if json.Unmarshal(job.Payload, &payloadMap) == nil {
		job.PlacementPinWorkerID, _ = payloadMap[contract.PlacementPinWorkerIDPayloadKey].(string)
		job.PlacementPinWorkerID = strings.TrimSpace(job.PlacementPinWorkerID)
		job.PlacementPinOrigin, _ = payloadMap[contract.PlacementPinOriginPayloadKey].(string)
		job.PlacementPinOrigin = strings.TrimSpace(job.PlacementPinOrigin)
	}
	return taskCandidatesFromDispatchableJobs([]dispatchable.Job{job})[0], true, nil
}

func (r *SQLiteTaskRepository) listReadyCandidates(ctx context.Context, limit, offset int, paged bool) ([]placement.TaskCandidate, error) {
	if r.store == nil || r.store.db == nil {
		return nil, fmt.Errorf("task repository: store not initialized")
	}
	if limit <= 0 {
		limit = placementCandidateBatch
	}

	var jobs []dispatchable.Job
	var err error
	if paged {
		jobs, err = dispatchable.ListNextDispatchableJobsPage(ctx, r.store.db, limit, offset)
	} else {
		jobs, err = dispatchable.ListNextDispatchableJobs(ctx, r.store.db, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("task list ready candidates: %w", err)
	}

	// Preserve the zero-row → nil-slice contract that handler_workers
	// (and the empty-candidates branch path in placement workers.go)
	// races against. A non-nil empty slice would still pass len==0 at
	// most call sites but breaks the eager nil check. Use var + append
	// rather than make([]T, 0, n) so the zero-row case stays nil.
	return taskCandidatesFromDispatchableJobs(jobs), nil
}

func taskCandidatesFromDispatchableJobs(jobs []dispatchable.Job) []placement.TaskCandidate {
	var candidates []placement.TaskCandidate
	for _, j := range jobs {
		assetKeys, assetHashes := taskAssetAffinity(j.ExecutorID, j.ExecutorVersion, j.Payload)
		candidates = append(candidates, placement.TaskCandidate{
			TaskID:               j.TaskID,
			JobID:                j.JobID,
			Revision:             j.Revision,
			Priority:             j.Priority,
			AttemptCount:         j.AttemptCount,
			CreatedAt:            j.CreatedAt,
			Executor:             placement.NormalizeExecutorKey(j.ExecutorID, j.ExecutorVersion),
			RequiredCapabilities: j.RequiredCapabilities,
			RequiredAssetKeys:    assetKeys,
			RequiredAssetHashes:  assetHashes,
			PlacementPinWorkerID: j.PlacementPinWorkerID,
			PlacementPinAuto:     contract.IsAutomaticPlacementPinOrigin(j.PlacementPinOrigin),
		})
	}
	return candidates
}

// taskAssetAffinity resolves the candidate's asset affinity from the executor
// contract. A registered executor declares its own inputs, so a window
// preparation task carries exactly its source instead of every asset
// referenced elsewhere in the job. Both the logical key and the verified
// SHA-256 are returned: the worker advertises its CAS by canonical key and by
// content hash, and a plan asset addressed by Drive id only matches on its
// digest. Unregistered executors keep the legacy payload scan so the
// migration can proceed one executor at a time.
func taskAssetAffinity(executorID string, executorVersion int, payload []byte) ([]string, []string) {
	spec, err := taskcontract.TaskInputFromJSON(executorID, executorVersion, payload)
	if err != nil {
		return nil, nil
	}
	assets, authoritative, err := taskcontract.Default().RequiredAssets(spec)
	if !authoritative {
		return sortedAssetKeys(payload), nil
	}
	if err != nil {
		// A registered executor with an invalid declaration has no
		// trustworthy asset set. Returning nil is safer than falling back to
		// a job-wide scan that could reintroduce unrelated dependencies.
		return nil, nil
	}
	keys := make([]string, 0, len(assets))
	hashes := make([]string, 0, len(assets))
	for _, asset := range assets {
		// One canonical identity per declared input, never two: the verified
		// digest wins over the logical key because the worker cache stores
		// content-addressed entries as sha256:<digest>. The logical key is
		// the fallback while the digest is still unknown.
		identity := strings.TrimSpace(asset.SHA256)
		if identity == "" {
			identity = strings.TrimSpace(asset.Key)
		}
		if identity != "" {
			keys = append(keys, identity)
		}
		if asset.SHA256 != "" {
			hashes = append(hashes, asset.SHA256)
		}
	}
	sort.Strings(keys)
	sort.Strings(hashes)
	return keys, hashes
}

func sortedAssetKeys(payload []byte) []string {
	var root map[string]interface{}
	if json.Unmarshal(payload, &root) == nil {
		if raw, ok := root[contract.VideoPrepareWindowPayloadKey]; ok {
			encoded, err := json.Marshal(raw)
			var request contract.VideoPrepareWindowV1
			if err == nil && json.Unmarshal(encoded, &request) == nil && request.Validate() == nil {
				key := request.Source.AssetKey
				if key == "" {
					key = request.Source.AssetID
				}
				if key != "" {
					return []string{key}
				}
				return nil
			}
		}
	}
	keys := assetref.ExtractAssetKeys(payload)
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key.String())
	}
	sort.Strings(out)
	return out
}

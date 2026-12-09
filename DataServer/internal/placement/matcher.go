// Package placement / matcher.go
//
// Matcher is the pure, deterministic placement engine. It takes a
// WorkerSnapshot and an ordered slice of TaskCandidates and emits a
// MatchResult containing either the first compatible candidate (sorted
// by priority DESC, then created_at ASC) or a list of rejections.
//
// The Matcher has zero dependencies on SQL, gRPC, Gin, or protobuf.
// The future central scheduler will reuse this exact logic.
package placement

import (
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
)

// MatchResult bundles the selected candidate (if any) with rejection
// reasons for diagnostics.
type MatchResult struct {
	Candidate  *TaskCandidate
	Rejections []Rejection
}

// Matcher is the placement engine. It is stateless with respect to
// placement decisions and safe for concurrent use. The optional
// placement-pin (SetPin) is a master-wide operator override used by
// deterministic-pick smoke harnesses (e.g.
// tests/worker-cert/smoke_one.sh) that need a single worker to be the
// only eligible target regardless of pool composition.
//
// Placement pin semantics:
//   - Pin is a worker_id string. Empty string disables the pin (the
//     matcher then behaves as the pre-pin stateless engine, matching
//     every existing call site that does not opt in).
//   - Pin mutates only via SetPin (called once at handler construction).
//   - Concurrent Select reads are lock-free via atomic.Value: zero
//     allocations on the hot dispatch path, no contention with
//     notifyTasksAvailable goroutines.
//
// The pin emits a single RejectPlacementPinExcluded rejection with
// TaskID="" (terminal worker-level gate, before candidate iteration),
// which flows naturally through the existing recordPlacementRejections
// log/sink loop so velox_placement_rejections_total{reason="placement_pin_excluded"}
// is populated without collector changes.
type Matcher struct {
	pinWorkerID atomic.Value // string; "" means "no pin"
}

// NewMatcher returns a ready-to-use Matcher with no pin installed.
func NewMatcher() *Matcher {
	m := &Matcher{}
	m.pinWorkerID.Store("")
	return m
}

// SetPin installs the worker_id that Select will allow; empty string
// disables the pin (stateless behaviour restored). Idempotent and safe
// to call concurrently with Select.
func (m *Matcher) SetPin(workerID string) {
	m.pinWorkerID.Store(strings.TrimSpace(workerID))
}

// PinnedWorker returns the current master-wide pin, or "" when no pin is
// installed. Warm-affinity deferral must never hand a task to a peer that
// Select would reject at its first terminal gate.
func (m *Matcher) PinnedWorker() string {
	pin, _ := m.pinWorkerID.Load().(string)
	return pin
}

// Select evaluates candidates against the worker snapshot and returns
// the first compatible match following priority+FIFO ordering.
//
// Ordering rules:
//  1. Non-terminal worker gates (alive, ready, not draining, free slots).
//  2. Candidates sorted by priority DESC, then created_at ASC.
//  3. First candidate that matches all executor and capability gates wins.
//  4. All skipped candidates are recorded as Rejections.
//
// When no candidate matches, result.Candidate is nil and result.Rejections
// contains one entry per skipped candidate (plus any terminal worker-level
// rejection).
func (m *Matcher) Select(
	worker WorkerSnapshot,
	candidates []TaskCandidate,
) MatchResult {
	result := MatchResult{
		Rejections: make([]Rejection, 0),
	}

	// Operator-driven placement pin (VELOX_PLACEMENT_PIN_WORKER_ID):
	// the FIRST terminal gate. When the pin is set to a worker_id and
	// this worker's id is something else, the matcher emits a single
	// RejectPlacementPinExcluded and short-circuits BEFORE any
	// capability/capacity check — the pin operator intent is "only
	// this one worker, full stop". An empty pin is a no-op so the
	// pre-existing stateless call path is unchanged.
	if pin, _ := m.pinWorkerID.Load().(string); pin != "" && worker.WorkerID != pin {
		result.Rejections = append(result.Rejections, Rejection{
			Code:   RejectPlacementPinExcluded,
			Detail: fmt.Sprintf("master pinned to worker %q; worker %q excluded", pin, worker.WorkerID),
		})
		return result
	}

	// Terminal worker-level gates.
	if !worker.SessionAlive {
		result.Rejections = append(result.Rejections, Rejection{
			Code:   RejectSessionInactive,
			Detail: "worker session is not active",
		})
		return result
	}

	if !worker.Ready {
		result.Rejections = append(result.Rejections, Rejection{
			Code:   RejectWorkerNotReady,
			Detail: "worker is not ready",
		})
		return result
	}

	if worker.Draining {
		result.Rejections = append(result.Rejections, Rejection{
			Code:   RejectWorkerDraining,
			Detail: "worker is draining",
		})
		return result
	}

	// Stable-sort candidates: priority DESC, then warm-cache fraction DESC,
	// then cached asset count DESC, then created_at ASC (FIFO).
	ordered := append([]TaskCandidate(nil), candidates...)
	cachedIdentities := normalizedAssetKeySet(worker.CachedAssetKeys)
	warmScores := make([]int, len(ordered))
	warmHits := make([]int, len(ordered))
	for i := range ordered {
		warmScores[i], warmHits[i] = warmCacheScore(ordered[i], cachedIdentities)
	}

	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Priority != ordered[j].Priority {
			return ordered[i].Priority > ordered[j].Priority
		}
		// Within the same priority, prefer the task whose inputs are
		// already present on this worker. The fraction of the plan that is
		// local (not the raw count) is the placement signal; a cold worker
		// remains fully eligible.
		if warmScores[i] != warmScores[j] {
			return warmScores[i] > warmScores[j]
		}
		if warmHits[i] != warmHits[j] {
			return warmHits[i] > warmHits[j]
		}
		return ordered[i].CreatedAt.Before(ordered[j].CreatedAt)
	})

	// Built lazily on the first candidate that declares required
	// capabilities; avoids an allocation when every task is capability-free.
	var capSet map[string]struct{}

	for i := range ordered {
		candidate := ordered[i]

		if !candidate.Executor.Valid() {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectInvalidTaskRequirement,
				Detail: "task executor requirement is invalid",
			})
			continue
		}

		if !worker.HasExecutor(candidate.Executor) {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectUnsupportedExecutor,
				Detail: fmt.Sprintf(
					"worker does not advertise %s@%d",
					candidate.Executor.ID,
					candidate.Executor.Version,
				),
			})
			continue
		}

		// Per-job placement pin: when a task carries a
		// _placement_pin_worker_id, only the named worker may claim
		// it. All other workers receive a pin-mismatch rejection.
		// This gate runs AFTER executor/capability compatibility
		// checks so the rejection reason is "wrong worker" not
		// "unsupported executor" — the pin is an operator intent
		// overlay, not a capability constraint.
		if candidate.PlacementPinWorkerID != "" && candidate.PlacementPinWorkerID != worker.WorkerID {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectPlacementPinMismatch,
				Detail: fmt.Sprintf(
					"task pinned to worker %q; worker %q excluded",
					candidate.PlacementPinWorkerID, worker.WorkerID,
				),
			})
			continue
		}

		missing := ""
		for _, capability := range candidate.RequiredCapabilities {
			if capSet == nil {
				capSet = worker.Capabilities.Set()
			}
			if _, ok := capSet[capability]; !ok {
				missing = capability
				break
			}
		}

		if missing != "" {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectMissingCapability,
				Detail: "missing capability: " + missing,
			})
			continue
		}

		// A phase-aware worker is governed by the candidate's phase pool. The
		// legacy worker-wide gate must not run first: publishing work can be
		// active while a render slot is already free, and vice versa. Unknown
		// phases retain the flat fallback for compatibility.
		if candidate.Phase == TaskPhaseUnknown && worker.FreeSlots() <= 0 {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectCapacityFull,
				Detail: "worker has no free task slots",
			})
			continue
		}

		// Per-phase capacity check: when per-phase slots are configured,
		// reject candidates whose specific phase is at capacity.
		if pc := phaseCapacityCheck(worker, candidate); pc != "" {
			result.Rejections = append(result.Rejections, Rejection{
				TaskID: candidate.TaskID,
				Code:   RejectCapacityFull,
				Detail: pc,
			})
			continue
		}

		result.Candidate = &candidate
		return result
	}

	return result
}

// phaseCapacityCheck returns a non-empty rejection detail string when the
// candidate's specific phase has no free slots on this worker. Returns empty
// when per-phase limits are not configured (flat mode: the terminal FreeSlots
// gate above is sufficient).
func phaseCapacityCheck(worker WorkerSnapshot, candidate TaskCandidate) string {
	switch candidate.Phase {
	case TaskPhaseRender:
		if worker.RenderSlots > 0 && worker.FreeSlotsForPhase(TaskPhaseRender) <= 0 {
			return fmt.Sprintf("render phase at capacity (%d/%d)", worker.ActiveRender, worker.RenderSlots)
		}
	case TaskPhasePrefetch:
		if worker.PrefetchSlots > 0 && worker.FreeSlotsForPhase(TaskPhasePrefetch) <= 0 {
			return fmt.Sprintf("prefetch phase at capacity (%d/%d)", worker.ActivePrefetch, worker.PrefetchSlots)
		}
	case TaskPhasePublisher:
		if worker.PublisherSlots > 0 && worker.FreeSlotsForPhase(TaskPhasePublisher) <= 0 {
			return fmt.Sprintf("publisher phase at capacity (%d/%d)", worker.ActivePublisher, worker.PublisherSlots)
		}
	}
	return ""
}

const warmScoreScale = 1_000_000

// NormalizeAssetIdentity maps the identity forms used by the Master plan and
// the worker CAS to one comparison key: lowercase, transport scheme removed,
// surrounding whitespace trimmed. Plan assets are usually bare SHA-256
// digests, while the worker cache stores content-addressed entries as
// sha256:<digest>; comparing the raw strings silently defeated warm scoring.
func NormalizeAssetIdentity(raw string) string {
	key := strings.ToLower(strings.TrimSpace(raw))
	key = strings.TrimPrefix(key, "sha256:")
	key = strings.TrimPrefix(key, "content:")
	key = strings.TrimPrefix(key, "velox-asset://")
	key = strings.TrimPrefix(key, "velox-drive://")
	return strings.TrimSpace(key)
}

func normalizedAssetKeySet(keys map[string]struct{}) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(keys))
	for key := range keys {
		if normalized := NormalizeAssetIdentity(key); normalized != "" {
			out[normalized] = struct{}{}
		}
	}
	return out
}

func normalizedRequiredIdentities(candidate TaskCandidate) map[string]struct{} {
	required := make(map[string]struct{}, len(candidate.RequiredAssetKeys)+len(candidate.RequiredAssetHashes))
	add := func(raw string) {
		if normalized := NormalizeAssetIdentity(raw); normalized != "" {
			required[normalized] = struct{}{}
		}
	}
	for _, key := range candidate.RequiredAssetKeys {
		add(key)
	}
	for _, hash := range candidate.RequiredAssetHashes {
		add(hash)
	}
	return required
}

// warmCacheScore returns the fraction of the candidate's declared inputs that
// are already materialized on the worker (scaled to parts-per-million) and the
// absolute number of matched identities.
func warmCacheScore(candidate TaskCandidate, cached map[string]struct{}) (int, int) {
	if len(cached) == 0 {
		return 0, 0
	}
	required := normalizedRequiredIdentities(candidate)
	if len(required) == 0 {
		return 0, 0
	}
	hits := 0
	for identity := range required {
		if _, ok := cached[identity]; ok {
			hits++
		}
	}
	return (hits * warmScoreScale) / len(required), hits
}

// WarmAffinityScore is the per-worker affinity of one candidate: the fraction
// of its declared inputs already present in the worker's advertised CAS.
func WarmAffinityScore(worker WorkerSnapshot, candidate TaskCandidate) int {
	score, _ := warmCacheScore(candidate, normalizedAssetKeySet(worker.CachedAssetKeys))
	return score
}

// SelectWarmestWorker returns the worker with the strongest cache affinity for
// the task. A zero score is never a placement decision; callers must only
// defer when the returned score is strictly positive and higher than the
// caller's own score. Ties are broken deterministically by worker_id.
func SelectWarmestWorker(workers []WorkerSnapshot, candidate TaskCandidate) (WorkerSnapshot, int) {
	best := WorkerSnapshot{}
	bestScore := 0
	for _, worker := range workers {
		if worker.WorkerID == "" {
			continue
		}
		score := WarmAffinityScore(worker, candidate)
		if score > bestScore || (score == bestScore && score > 0 && (best.WorkerID == "" || worker.WorkerID < best.WorkerID)) {
			best = worker
			bestScore = score
		}
	}
	return best, bestScore
}

package placement

import (
	"strings"
	"testing"
	"time"

	"velox-shared/controltransport"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newWorkerSnapshot(executors map[ExecutorKey]struct{}, caps controltransport.CapabilitySet, ready bool, draining bool, freeSlots int, maxParallel int) WorkerSnapshot {
	return WorkerSnapshot{
		WorkerID:         "w-1",
		SessionID:        "s-1",
		Ready:            ready,
		Draining:         draining,
		SessionAlive:     true,
		MaxParallelJobs:  maxParallel,
		ActiveJobs:       maxParallel - freeSlots,
		ExecutorRegistry: registryFromExecutorKeys(executors),
		Capabilities:     caps,
	}
}

func registryFromExecutorKeys(keys map[ExecutorKey]struct{}) controltransport.ExecutorRegistry {
	capabilities := make([]controltransport.ExecutorCapability, 0, len(keys))
	for key := range keys {
		capabilities = append(capabilities, controltransport.ExecutorCapability{ID: key.ID, Version: key.Version})
	}
	registry, err := controltransport.NewExecutorRegistry(capabilities...)
	if err != nil {
		panic(err)
	}
	return registry
}

func executorKeys(keys ...ExecutorKey) map[ExecutorKey]struct{} {
	m := make(map[ExecutorKey]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

func capMap(caps ...string) controltransport.CapabilitySet {
	return controltransport.CapabilitySet(caps)
}

// ---------------------------------------------------------------------------
// Test cases
// ---------------------------------------------------------------------------

func TestMatcherRejectsMissingExecutor(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		nil, true, false, 1, 1,
	)

	candidates := []TaskCandidate{
		{
			TaskID:   "t-ffmpeg",
			Priority: 10,
			Executor: ExecutorKey{ID: "ffmpeg.v1", Version: 1},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejections))
	}
	if result.Rejections[0].Code != RejectUnsupportedExecutor {
		t.Fatalf("expected RejectUnsupportedExecutor, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherRejectsWrongExecutorVersion(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 2}),
		nil, true, false, 1, 1,
	)

	candidates := []TaskCandidate{
		{
			TaskID:   "t-scene",
			Priority: 10,
			Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate with version mismatch, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejections))
	}
	if result.Rejections[0].Code != RejectUnsupportedExecutor {
		t.Fatalf("expected RejectUnsupportedExecutor, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherRejectsWorkerWithoutFreeSlots(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		nil, true, false, 0, 1,
	)

	candidates := []TaskCandidate{
		{
			TaskID:   "t-1",
			Priority: 10,
			Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate with full capacity, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejections))
	}
	if result.Rejections[0].Code != RejectCapacityFull {
		t.Fatalf("expected RejectCapacityFull, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherRejectsPhaseFull_ButAllowsOtherPhases(t *testing.T) {
	m := NewMatcher()

	// Worker has render_slots=1, publisher_slots=2. Render is full.
	worker := WorkerSnapshot{
		WorkerID:         "w-1",
		SessionID:        "s-1",
		Ready:            true,
		SessionAlive:     true,
		MaxParallelJobs:  10,
		ActiveJobs:       0,
		RenderSlots:      1,
		ActiveRender:     1, // full
		PublisherSlots:   2,
		ActivePublisher:  0,
		ExecutorRegistry: registryFromExecutorKeys(executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1})),
	}

	renderCandidate := TaskCandidate{
		TaskID:   "t-render",
		Priority: 10,
		Phase:    TaskPhaseRender,
		Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
	}
	// Render candidate should be rejected — render phase is full.
	result := m.Select(worker, []TaskCandidate{renderCandidate})
	if result.Candidate != nil {
		t.Fatalf("expected nil candidate for full render phase, got %s", result.Candidate.TaskID)
	}
	found := false
	for _, r := range result.Rejections {
		if r.Code == RejectCapacityFull {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected RejectCapacityFull for render phase, rejections=%v", result.Rejections)
	}

	// Publisher candidate should still be accepted — publisher has free slots.
	pubCandidate := TaskCandidate{
		TaskID:   "t-pub",
		Priority: 10,
		Phase:    TaskPhasePublisher,
		Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
	}
	result = m.Select(worker, []TaskCandidate{pubCandidate})
	if result.Candidate == nil {
		t.Fatalf("expected publisher candidate to be accepted")
	}
	if result.Candidate.TaskID != "t-pub" {
		t.Fatalf("expected t-pub, got %s", result.Candidate.TaskID)
	}
}

func TestMatcherPhaseAwareIgnoresGlobalCapacity(t *testing.T) {
	m := NewMatcher()
	worker := WorkerSnapshot{
		WorkerID:         "w-1",
		SessionID:        "s-1",
		Ready:            true,
		SessionAlive:     true,
		MaxParallelJobs:  1,
		ActiveJobs:       1, // publisher work occupies the legacy global view
		RenderSlots:      2,
		ActiveRender:     0,
		PublisherSlots:   2,
		ActivePublisher:  1,
		ExecutorRegistry: registryFromExecutorKeys(executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1})),
	}
	result := m.Select(worker, []TaskCandidate{{
		TaskID:   "t-render",
		Phase:    TaskPhaseRender,
		Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
	}})
	if result.Candidate == nil || result.Candidate.TaskID != "t-render" {
		t.Fatalf("phase-aware render should bypass global capacity gate: %#v", result)
	}
}

func TestMatcherPhaseUnknown_FallsBackToFlat(t *testing.T) {
	m := NewMatcher()

	// Worker has per-phase render_slots=1 full, but flat MaxParallelJobs has room.
	worker := WorkerSnapshot{
		WorkerID:         "w-1",
		SessionID:        "s-1",
		Ready:            true,
		SessionAlive:     true,
		MaxParallelJobs:  10,
		ActiveJobs:       0,
		RenderSlots:      1,
		ActiveRender:     1,
		ExecutorRegistry: registryFromExecutorKeys(executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1})),
	}

	candidate := TaskCandidate{
		TaskID:   "t-1",
		Priority: 10,
		Phase:    TaskPhaseUnknown, // unknown phase → flat fallback
		Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
	}
	result := m.Select(worker, []TaskCandidate{candidate})
	if result.Candidate == nil {
		t.Fatalf("expected unknown-phase candidate to be accepted via flat fallback")
	}
}

func TestMatcherRejectsDrainingWorker(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		nil, true, true, 5, 10,
	)

	candidates := []TaskCandidate{
		{
			TaskID:   "t-1",
			Priority: 10,
			Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate for draining worker, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejections))
	}
	if result.Rejections[0].Code != RejectWorkerDraining {
		t.Fatalf("expected RejectWorkerDraining, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherRejectsMissingRequiredCapability(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("some.other.cap.v1"),
		true, false, 1, 1,
	)

	candidates := []TaskCandidate{
		{
			TaskID:               "t-1",
			Priority:             10,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate with missing capability, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejections))
	}
	if result.Rejections[0].Code != RejectMissingCapability {
		t.Fatalf("expected RejectMissingCapability, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherSelectsHighestPriorityCompatibleTask(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	candidates := []TaskCandidate{
		{
			TaskID:               "t-low",
			Priority:             1,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
		{
			TaskID:               "t-high",
			Priority:             100,
			CreatedAt:            now.Add(1 * time.Hour),
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("expected a candidate, got nil")
	}
	if result.Candidate.TaskID != "t-high" {
		t.Fatalf("expected highest priority task t-high, got %s", result.Candidate.TaskID)
	}
}

func TestMatcherPrefersWarmCacheWithinPriority(t *testing.T) {
	m := NewMatcher()
	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		nil, true, false, 1, 1,
	)
	worker.CachedAssetKeys = map[string]struct{}{"clip-shared": {}}
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	result := m.Select(worker, []TaskCandidate{
		{TaskID: "cold", Priority: 10, CreatedAt: now, Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{"clip-cold"}},
		{TaskID: "warm", Priority: 10, CreatedAt: now.Add(time.Minute), Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{"clip-shared"}},
	})
	if result.Candidate == nil || result.Candidate.TaskID != "warm" {
		t.Fatalf("candidate=%v; want warm-cache task", result.Candidate)
	}
}

func TestMatcherWarmCacheDoesNotOverrideHigherPriority(t *testing.T) {
	m := NewMatcher()
	worker := newWorkerSnapshot(executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}), nil, true, false, 1, 1)
	worker.CachedAssetKeys = map[string]struct{}{"clip-shared": {}}
	result := m.Select(worker, []TaskCandidate{
		{TaskID: "high-cold", Priority: 20, Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{"clip-cold"}},
		{TaskID: "low-warm", Priority: 10, Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{"clip-shared"}},
	})
	if result.Candidate == nil || result.Candidate.TaskID != "high-cold" {
		t.Fatalf("candidate=%v; warm cache must not override priority", result.Candidate)
	}
}

func TestMatcherWarmCacheMatchesWorkerSHA256Keys(t *testing.T) {
	m := NewMatcher()
	worker := newWorkerSnapshot(executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}), nil, true, false, 1, 1)
	sha := strings.Repeat("a", 64)
	// The worker workercache advertises content-addressed entries as
	// sha256:<digest>; the plan declares the bare digest as its asset key.
	worker.CachedAssetKeys = map[string]struct{}{"sha256:" + sha: {}}
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	result := m.Select(worker, []TaskCandidate{
		{TaskID: "cold", Priority: 10, CreatedAt: now, Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{strings.Repeat("b", 64)}},
		{TaskID: "warm", Priority: 10, CreatedAt: now.Add(time.Minute), Executor: ExecutorKey{ID: "scene.composite.v1", Version: 1}, RequiredAssetKeys: []string{sha}},
	})
	if result.Candidate == nil || result.Candidate.TaskID != "warm" {
		t.Fatalf("candidate=%v; want warm-cache task matched across sha256: prefix", result.Candidate)
	}
}

func TestMatcherWarmCacheUsesPlanSHA256ForDriveKeyedAssets(t *testing.T) {
	m := NewMatcher()
	worker := newWorkerSnapshot(executorKeys(ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}), nil, true, false, 1, 1)
	sha := strings.Repeat("c", 64)
	worker.CachedAssetKeys = map[string]struct{}{"sha256:" + sha: {}}
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	result := m.Select(worker, []TaskCandidate{
		{TaskID: "cold", Priority: 10, CreatedAt: now, Executor: ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}, RequiredAssetKeys: []string{"drive-cold"}},
		{TaskID: "warm", Priority: 10, CreatedAt: now.Add(time.Minute), Executor: ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}, RequiredAssetKeys: []string{"drive-warm"}, RequiredAssetHashes: []string{sha}},
	})
	if result.Candidate == nil || result.Candidate.TaskID != "warm" {
		t.Fatalf("candidate=%v; want warm-cache task matched by plan sha256", result.Candidate)
	}
}

func TestSelectWarmestWorkerUsesCachedFraction(t *testing.T) {
	shaA, shaB := strings.Repeat("d", 64), strings.Repeat("e", 64)
	cold := WorkerSnapshot{WorkerID: "w-cold"}
	half := WorkerSnapshot{WorkerID: "w-half", CachedAssetKeys: map[string]struct{}{"sha256:" + shaA: {}}}
	full := WorkerSnapshot{WorkerID: "w-full", CachedAssetKeys: map[string]struct{}{"sha256:" + shaA: {}, "sha256:" + shaB: {}}}
	task := TaskCandidate{RequiredAssetHashes: []string{shaA, shaB}}
	if got := WarmAffinityScore(cold, task); got != 0 {
		t.Fatalf("cold score=%d, want 0", got)
	}
	if got := WarmAffinityScore(half, task); got != 500_000 {
		t.Fatalf("half score=%d, want 500000", got)
	}
	best, score := SelectWarmestWorker([]WorkerSnapshot{cold, half, full}, task)
	if best.WorkerID != "w-full" || score != 1_000_000 {
		t.Fatalf("best=%+v score=%d, want w-full/1000000", best, score)
	}
}

func TestMatcherKeepsFIFOWithinSamePriority(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	candidates := []TaskCandidate{
		{
			TaskID:               "t-later",
			Priority:             10,
			CreatedAt:            now.Add(1 * time.Hour),
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
		{
			TaskID:               "t-earlier",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("expected a candidate, got nil")
	}
	if result.Candidate.TaskID != "t-earlier" {
		t.Fatalf("expected FIFO t-earlier within same priority, got %s", result.Candidate.TaskID)
	}
}

func TestMatcherSkipsIncompatibleAndSelectsNextCompatible(t *testing.T) {
	m := NewMatcher()

	// Worker supports only scene.composite.v1@1
	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	candidates := []TaskCandidate{
		{
			// Task A: requires unsupported executor, higher priority
			TaskID:    "t-unsupported",
			Priority:  100,
			CreatedAt: now,
			Executor:  ExecutorKey{ID: "ffmpeg.v1", Version: 1},
		},
		{
			// Task B: supported executor, lower priority
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now.Add(1 * time.Hour),
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("expected a candidate, got nil")
	}
	if result.Candidate.TaskID != "t-scene" {
		t.Fatalf("expected matcher to skip t-unsupported and select t-scene, got %s", result.Candidate.TaskID)
	}
	// Verify Task A was rejected.
	found := false
	for _, r := range result.Rejections {
		if r.TaskID == "t-unsupported" && r.Code == RejectUnsupportedExecutor {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected t-unsupported to be rejected as unsupported_executor, rejections: %+v", result.Rejections)
	}
}

// TestMatcherRejectsWorkerExcludedByPlacementPin — when VELOX_PLACEMENT_PIN_
// WORKER_ID is set to a target worker, every other worker_id receives a
// single RejectPlacementPinExcluded and is short-circuited BEFORE any
// executor/capability gate. Powers tests/worker-cert/smoke_one.sh.
func TestMatcherRejectsWorkerExcludedByPlacementPin(t *testing.T) {
	m := NewMatcher()
	m.SetPin("w-target")

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "w-other"

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	candidates := []TaskCandidate{
		{
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("expected nil candidate, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 rejection from pin gate, got %d: %+v", len(result.Rejections), result.Rejections)
	}
	r := result.Rejections[0]
	if r.Code != RejectPlacementPinExcluded {
		t.Fatalf("expected RejectPlacementPinExcluded, got %s", r.Code)
	}
	if r.TaskID != "" {
		t.Fatalf("expected empty TaskID on pin terminal gate, got %s", r.TaskID)
	}
}

// TestMatcherAllowsPinnedWorker — the pin gate is transparent for the
// pinned worker_id itself; subsequent capability/capacity gates still
// apply normally.
func TestMatcherAllowsPinnedWorker(t *testing.T) {
	m := NewMatcher()
	m.SetPin("w-target")

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "w-target"

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	candidates := []TaskCandidate{
		{
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("pinned worker should still match a compatible candidate")
	}
	if result.Candidate.TaskID != "t-scene" {
		t.Fatalf("expected t-scene selected, got %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 0 {
		t.Fatalf("pinned-compatible worker should have no rejections, got %+v", result.Rejections)
	}
}

// TestMatcherPlacementPinPersistsAcrossRetry ensures a hard placement pin
// remains effective after the first attempt and still permits the pinned
// worker to claim a later retry.
func TestMatcherPlacementPinPersistsAcrossRetry(t *testing.T) {
	m := NewMatcher()

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "w-backup"

	candidate := TaskCandidate{
		TaskID:               "t-retry",
		Priority:             10,
		CreatedAt:            time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC),
		Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
		RequiredCapabilities: []string{"artifact.commit.v1"},
		PlacementPinWorkerID: "w-target",
		AttemptCount:         1,
	}

	result := m.Select(worker, []TaskCandidate{candidate})
	if result.Candidate != nil {
		t.Fatal("retry escaped hard placement pin")
	}
	if len(result.Rejections) == 0 || result.Rejections[0].Code != RejectPlacementPinMismatch {
		t.Fatalf("expected placement pin mismatch rejection, got %+v", result.Rejections)
	}

	worker.WorkerID = "w-target"
	candidate.AttemptCount = 2
	result = m.Select(worker, []TaskCandidate{candidate})
	if result.Candidate == nil {
		t.Fatalf("pinned worker should remain eligible on retry; rejections: %+v", result.Rejections)
	}
	if result.Candidate.TaskID != "t-retry" {
		t.Fatalf("expected t-retry selected, got %s", result.Candidate.TaskID)
	}
}

// TestMatcherPinDisabledByDefault — a freshly-constructed Matcher with
// no SetPin call behaves exactly as the pre-pin stateless engine: a
// non-target worker with matching capabilities still gets a candidate.
func TestMatcherPinDisabledByDefault(t *testing.T) {
	m := NewMatcher() // no SetPin → pin empty

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "w-other"

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	candidates := []TaskCandidate{
		{
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("without a pin installed, a compatible worker should still be selectable")
	}
	if result.Candidate.TaskID != "t-scene" {
		t.Fatalf("expected t-scene selected, got %s", result.Candidate.TaskID)
	}
	for _, r := range result.Rejections {
		if r.Code == RejectPlacementPinExcluded {
			t.Fatalf("pin-disable regression: pin exclusion fired with no SetPin call; rejections: %+v", result.Rejections)
		}
	}
}

// TestMatcherPinWhitespaceOnlyIsTreatedAsNoPin — SetPin applies TrimSpace
// before storing the value via atomic.Value, so a whitespace-only arg
// collapses to the empty (no-pin) state. This prevents an operator
// typo like `VELOX_PLACEMENT_PIN_WORKER_ID="   "` from accidentally
// pinning the master to a worker_id that no real worker can match.
func TestMatcherPinWhitespaceOnlyIsTreatedAsNoPin(t *testing.T) {
	m := NewMatcher()
	m.SetPin("   \t  \n")

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "w-other"

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	candidates := []TaskCandidate{
		{
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate == nil {
		t.Fatal("whitespace-only pin should be treated as no pin; expected a candidate")
	}
	if result.Candidate.TaskID != "t-scene" {
		t.Fatalf("expected t-scene, got %s", result.Candidate.TaskID)
	}
	for _, r := range result.Rejections {
		if r.Code == RejectPlacementPinExcluded {
			t.Fatalf("whitespace-only pin must NOT trigger pin exclusion; rejections: %+v", result.Rejections)
		}
	}
}

// TestMatcherRejectsEmptyWorkerIdWhenPinIsSet — worker_id="" can never
// match a non-empty pin, so the pin-exclusion fires on this defensive
// abnormal state. Documents the boundary explicitly: the operator
// reads this as "an empty worker_id is never the intended pin
// recipient" rather than an exception.
func TestMatcherRejectsEmptyWorkerIdWhenPinIsSet(t *testing.T) {
	m := NewMatcher()
	m.SetPin("w-target")

	worker := newWorkerSnapshot(
		executorKeys(ExecutorKey{ID: "scene.composite.v1", Version: 1}),
		capMap("artifact.commit.v1"),
		true, false, 2, 2,
	)
	worker.WorkerID = "" // defensive abnormal state

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	candidates := []TaskCandidate{
		{
			TaskID:               "t-scene",
			Priority:             10,
			CreatedAt:            now,
			Executor:             ExecutorKey{ID: "scene.composite.v1", Version: 1},
			RequiredCapabilities: []string{"artifact.commit.v1"},
		},
	}

	result := m.Select(worker, candidates)

	if result.Candidate != nil {
		t.Fatalf("worker_id=\"\" + pin=\"w-target\" should be excluded; got candidate %s", result.Candidate.TaskID)
	}
	if len(result.Rejections) != 1 {
		t.Fatalf("expected 1 pin-exclusion rejection, got %d: %+v", len(result.Rejections), result.Rejections)
	}
	if result.Rejections[0].Code != RejectPlacementPinExcluded {
		t.Fatalf("expected RejectPlacementPinExcluded, got %s", result.Rejections[0].Code)
	}
}

func TestMatcherPinnedWorker(t *testing.T) {
	m := NewMatcher()
	if got := m.PinnedWorker(); got != "" {
		t.Fatalf("new matcher pin=%q, want empty", got)
	}
	m.SetPin("  w-target  ")
	if got := m.PinnedWorker(); got != "w-target" {
		t.Fatalf("pin=%q, want trimmed w-target", got)
	}
}

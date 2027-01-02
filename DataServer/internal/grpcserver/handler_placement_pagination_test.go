package grpcserver

import (
	"context"
	"testing"

	"velox-server/internal/placement"
	"velox-server/internal/taskgraph"
	"velox-shared/controltransport"
)

type placementPageRepo struct {
	taskgraph.Repository
	candidates []placement.TaskCandidate
	offsets    []int
}

func (r *placementPageRepo) ListReadyCandidates(context.Context, int) ([]placement.TaskCandidate, error) {
	return nil, nil
}

func (r *placementPageRepo) ListReadyCandidatesPage(_ context.Context, limit, offset int) ([]placement.TaskCandidate, error) {
	r.offsets = append(r.offsets, offset)
	if offset >= len(r.candidates) {
		return nil, nil
	}
	end := offset + limit
	if end > len(r.candidates) {
		end = len(r.candidates)
	}
	return append([]placement.TaskCandidate(nil), r.candidates[offset:end]...), nil
}

func TestPlacementScanFindsCompatibleCandidatePastFirst64(t *testing.T) {
	executor := placement.ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}
	registry, err := controltransport.NewExecutorRegistry(controltransport.ExecutorCapability{ID: executor.ID, Version: executor.Version})
	if err != nil {
		t.Fatal(err)
	}
	repo := &placementPageRepo{}
	for i := 0; i < placementScanPageSize; i++ {
		repo.candidates = append(repo.candidates, placement.TaskCandidate{
			TaskID: "incompatible-" + string(rune('a'+i)), Executor: executor, RequiredCapabilities: []string{"gpu"},
		})
	}
	repo.candidates = append(repo.candidates, placement.TaskCandidate{TaskID: "compatible-65", Executor: executor})
	h := &Handler{taskRepo: repo, config: &HandlerConfig{}, placementMatcher: placement.NewMatcher(), sessions: map[string]*workerSession{}, placementCursors: map[string]int{}}
	snapshot := placement.WorkerSnapshot{
		WorkerID: "worker-1", SessionAlive: true, Ready: true, MaxParallelJobs: 1,
		ExecutorRegistry: registry,
	}
	reservations := []taskgraph.FutureReservationWithPayload{}
	candidate := h.selectPlacementCandidateFromQueue(context.Background(), "worker-1", snapshot, &reservations)
	if candidate == nil || candidate.TaskID != "compatible-65" {
		t.Fatalf("selected candidate = %#v; want compatible-65", candidate)
	}
	if len(repo.offsets) != 2 || repo.offsets[0] != 0 || repo.offsets[1] != placementScanPageSize {
		t.Fatalf("page offsets = %v; want [0 %d]", repo.offsets, placementScanPageSize)
	}
}

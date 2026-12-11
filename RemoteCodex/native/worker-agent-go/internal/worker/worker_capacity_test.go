package worker

import (
	"testing"

	"velox-shared/contract"
	"velox-worker-agent/pkg/video/pipeline"
)

func TestClassifyExecutorUsesPrefetchPoolForPreparation(t *testing.T) {
	for _, executorID := range []string{
		contract.VideoSourceCertificationExecutorID,
		contract.VideoSourceCertificationExecutorID + "@1",
		contract.VideoPrepareWindowExecutorID,
		contract.VideoPrepareWindowExecutorID + "@1",
	} {
		if got := classifyExecutor(executorID); got != PhasePrefetch {
			t.Errorf("classifyExecutor(%q) = %q, want %q", executorID, got, PhasePrefetch)
		}
	}
}

func TestClassifyExecutorSimpleAndVersionedIDs(t *testing.T) {
	tests := []struct {
		id   string
		want TaskPhase
	}{
		{"asset_prefetch", PhasePrefetch},
		{"asset_prefetch@1", PhasePrefetch},
		{"asset_prefetch@v2", PhasePrefetch},
		{"artifact_publish", PhasePublisher},
		{"artifact_publish@1", PhasePublisher},
		{"artifact_publish@v2", PhasePublisher},
		{"asset_prefetchx@1", PhaseRender},
		{"artifact_publishx@1", PhaseRender},
	}
	for _, tt := range tests {
		t.Run(tt.id, func(t *testing.T) {
			if got := classifyExecutor(tt.id); got != tt.want {
				t.Fatalf("classifyExecutor(%q) = %q, want %q", tt.id, got, tt.want)
			}
		})
	}
}

func TestCountRenderOccupyingTasksReleasesPublishingPhase(t *testing.T) {
	tasks := map[string]*ActiveTaskExecution{
		"render":    {OperationalPhase: pipeline.PhaseRendering},
		"publish":   {OperationalPhase: pipeline.PhasePublishing},
		"commit":    {OperationalPhase: pipeline.PhaseCommitWait},
		"unstarted": {},
	}
	if got := countRenderOccupyingTasks(tasks); got != 2 {
		t.Fatalf("render-occupying tasks = %d, want 2", got)
	}
}

func TestTransitionPhaseReleasesRenderAndAccountsPublisher(t *testing.T) {
	w := &Worker{}
	w.incrementPhase(PhaseRender)
	w.transitionPhase(PhaseRender, PhasePublisher)
	if got := w.activeRender.Load(); got != 0 {
		t.Fatalf("active render = %d, want 0 after publishing begins", got)
	}
	if got := w.activePublisher.Load(); got != 1 {
		t.Fatalf("active publisher = %d, want 1 during publication", got)
	}
}

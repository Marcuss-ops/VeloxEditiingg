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

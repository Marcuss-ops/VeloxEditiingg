package worker

import (
	"testing"

	"velox-shared/contract"
)

func TestClassifyExecutorUsesPhasePools(t *testing.T) {
	cases := []struct {
		id   string
		want TaskPhase
	}{
		{contract.VideoSourceCertificationExecutorID, PhasePrefetch},
		{contract.VideoSourceCertificationExecutorID + "@2", PhasePrefetch},
		{contract.VideoAssemblyCopyExecutorID, PhaseRender},
		{"asset_prefetch", PhasePrefetch},
		{"asset_prefetch@3", PhasePrefetch},
		{"artifact_publish", PhasePublisher},
		{"artifact_publish@2", PhasePublisher},
		{"scene.composite.v1", PhaseRender},
		{"unknown.executor", PhaseRender},
	}
	for _, tc := range cases {
		if got := classifyExecutor(tc.id); got != tc.want {
			t.Errorf("classifyExecutor(%q) = %q, want %q", tc.id, got, tc.want)
		}
	}
}

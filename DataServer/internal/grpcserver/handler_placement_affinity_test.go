package grpcserver

import (
	"testing"

	"velox-server/internal/placement"
	"velox-shared/controltransport"
)

func TestWarmPeerEligible(t *testing.T) {
	executor := placement.ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}
	registry, err := controltransport.NewExecutorRegistry(controltransport.ExecutorCapability{ID: executor.ID, Version: executor.Version})
	if err != nil {
		t.Fatal(err)
	}
	base := placement.WorkerSnapshot{
		WorkerID:         "w-peer",
		SessionAlive:     true,
		Ready:            true,
		MaxParallelJobs:  2,
		Capabilities:     controltransport.CapabilitySet{"gpu"},
		ExecutorRegistry: registry,
	}
	if !warmPeerEligible(base, executor, placement.TaskPhaseRender, []string{"gpu"}) {
		t.Fatal("eligible warm peer rejected")
	}
	cases := []struct {
		name   string
		mutate func(*placement.WorkerSnapshot)
		caps   []string
	}{
		{"session inactive", func(s *placement.WorkerSnapshot) { s.SessionAlive = false }, nil},
		{"not ready", func(s *placement.WorkerSnapshot) { s.Ready = false }, nil},
		{"draining", func(s *placement.WorkerSnapshot) { s.Draining = true }, nil},
		{"missing executor", func(s *placement.WorkerSnapshot) { s.ExecutorRegistry = controltransport.ExecutorRegistry{} }, nil},
		{"missing capability", func(*placement.WorkerSnapshot) {}, []string{"nvenc"}},
		{"no free slots", func(s *placement.WorkerSnapshot) { s.ActiveJobs = s.MaxParallelJobs }, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := base
			tc.mutate(&snapshot)
			if warmPeerEligible(snapshot, executor, placement.TaskPhaseRender, tc.caps) {
				t.Fatal("ineligible warm peer accepted")
			}
		})
	}
}

func TestAutoPlacementPinUnavailableReason(t *testing.T) {
	executor := placement.ExecutorKey{ID: "video.assemble.copy.v1", Version: 1}
	registry, err := controltransport.NewExecutorRegistry(controltransport.ExecutorCapability{ID: executor.ID, Version: executor.Version})
	if err != nil {
		t.Fatal(err)
	}
	base := placement.WorkerSnapshot{
		WorkerID:         "w-prep",
		SessionAlive:     true,
		Ready:            true,
		MaxParallelJobs:  2,
		ExecutorRegistry: registry,
	}
	if reason := autoPlacementPinUnavailableReason(base, executor); reason != "" {
		t.Fatalf("eligible prepare worker rejected: %q", reason)
	}
	cases := []struct {
		name   string
		mutate func(*placement.WorkerSnapshot)
		want   string
	}{
		{"session inactive", func(s *placement.WorkerSnapshot) { s.SessionAlive = false }, "worker session is not active"},
		{"not ready", func(s *placement.WorkerSnapshot) { s.Ready = false }, "worker is not ready"},
		{"draining", func(s *placement.WorkerSnapshot) { s.Draining = true }, "worker is draining"},
		{"missing executor", func(s *placement.WorkerSnapshot) { s.ExecutorRegistry = controltransport.ExecutorRegistry{} }, "worker does not advertise the final executor"},
		{"no slots", func(s *placement.WorkerSnapshot) { s.MaxParallelJobs = 0 }, "worker has no declared slots"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := base
			tc.mutate(&snapshot)
			if reason := autoPlacementPinUnavailableReason(snapshot, executor); reason != tc.want {
				t.Fatalf("reason=%q, want %q", reason, tc.want)
			}
		})
	}
}

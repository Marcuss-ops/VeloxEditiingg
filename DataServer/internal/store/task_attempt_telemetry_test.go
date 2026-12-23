package store

import (
	"strconv"
	"testing"
)

func TestParseTaskAttemptTelemetryProjectsDetailedPhaseFailures(t *testing.T) {
	raw := `{"phaseTimings":[{"phaseOrder":7,"component":"worker.output","action":"validate","startedAt":"2026-12-23T12:00:00Z","completedAt":"2026-12-23T12:05:00Z","durationMs":"300000","status":"failed","errorCode":"OUTPUT_VALIDATION_FAILED","errorMessage":"ffprobe deadline exceeded"}]}`
	got := parseTaskAttemptTelemetry(raw)
	if got == nil || len(got.Phases) != 1 {
		t.Fatalf("phase projection = %#v, want one phase", got)
	}
	phase := got.Phases[0]
	if phase.PhaseOrder != 7 || phase.Component != "worker.output" || phase.Action != "validate" || phase.DurationMS != 300000 || phase.Status != "failed" {
		t.Fatalf("phase projection = %+v", phase)
	}
	if phase.ErrorCode != "OUTPUT_VALIDATION_FAILED" || phase.ErrorMessage != "ffprobe deadline exceeded" {
		t.Fatalf("failure details = %q/%q", phase.ErrorCode, phase.ErrorMessage)
	}
}

func TestParseTaskAttemptTelemetryBoundsPhaseProjectionToLatest100(t *testing.T) {
	const count = 140
	raw := `{"phaseTimings":[`
	for i := 1; i <= count; i++ {
		if i > 1 {
			raw += ","
		}
		raw += `{"phaseOrder":` + strconv.Itoa(i) + `,"component":"worker.output","action":"validate","durationMs":"1","status":"ok"}`
	}
	raw += `]}`
	got := parseTaskAttemptTelemetry(raw)
	if got == nil || len(got.Phases) != 100 {
		t.Fatalf("phase count = %d, want latest 100", len(got.Phases))
	}
	if got.Phases[0].PhaseOrder != 41 || got.Phases[99].PhaseOrder != count {
		t.Fatalf("projected range = %d..%d, want 41..140", got.Phases[0].PhaseOrder, got.Phases[99].PhaseOrder)
	}
}

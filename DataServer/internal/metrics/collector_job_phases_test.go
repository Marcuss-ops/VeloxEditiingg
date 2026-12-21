package metrics

import (
	"strings"
	"testing"
	"time"
)

// TestJobPhaseDurationFamilyIsExposed pins the canonical job-phase
// histogram on the wire with its two bounded labels.
func TestJobPhaseDurationFamilyIsExposed(t *testing.T) {
	reg := NewRegistry()
	c := NewCollector(reg)

	c.RecordJobPhase("asset_admission", "ok", 250*time.Millisecond)
	c.RecordJobPhase("asset_admission", "ok", 750*time.Millisecond)
	c.RecordJobPhase("plan_validation", "failed", 2*time.Second)

	out := dumpFamily(t, reg, "velox_job_phase_duration_seconds")
	for _, want := range []string{
		`velox_job_phase_duration_seconds_bucket{phase="asset_admission",outcome="ok",le="0.25"} 1`,
		`velox_job_phase_duration_seconds_bucket{phase="asset_admission",outcome="ok",le="1"} 2`,
		`velox_job_phase_duration_seconds_count{phase="asset_admission",outcome="ok"} 2`,
		`velox_job_phase_duration_seconds_count{phase="plan_validation",outcome="failed"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	// Job/task identity must never leak into the labels.
	for _, banned := range []string{"job_id=", "task_id=", "plan_sha256="} {
		if strings.Contains(out, banned) {
			t.Errorf("phase histogram leaked %q:\n%s", banned, out)
		}
	}
}

// TestJobPhaseDurationLabelsAreBounded: an unknown phase or outcome
// collapses to "other" instead of minting a new time series.
func TestJobPhaseDurationLabelsAreBounded(t *testing.T) {
	reg := NewRegistry()
	c := NewCollector(reg)

	c.RecordJobPhase("some-typo-from-a-worker-build", "exploded", time.Second)

	out := dumpFamily(t, reg, "velox_job_phase_duration_seconds")
	if !strings.Contains(out, `velox_job_phase_duration_seconds_count{phase="other",outcome="other"} 1`) {
		t.Fatalf("unknown labels did not collapse to other:\n%s", out)
	}
	if strings.Contains(out, "some-typo-from-a-worker-build") || strings.Contains(out, "exploded") {
		t.Fatalf("unbounded label value leaked:\n%s", out)
	}
}

// TestRecordJobPhaseNilAndNegativeAreSafe: nil collector noop (lite
// deployments), negative durations clamp to zero buckets rather than a
// negative observation.
func TestRecordJobPhaseNilAndNegativeAreSafe(t *testing.T) {
	var nilCollector *Collector
	nilCollector.RecordJobPhase("decode", "ok", time.Second)

	reg := NewRegistry()
	c := NewCollector(reg)
	c.RecordJobPhase("decode", "ok", -50*time.Millisecond)
	out := dumpFamily(t, reg, "velox_job_phase_duration_seconds")
	if !strings.Contains(out, `velox_job_phase_duration_seconds_count{phase="decode",outcome="ok"} 1`) {
		t.Fatalf("negative duration was not observed:\n%s", out)
	}
	if strings.Contains(out, "NaN") {
		t.Fatalf("negative duration produced NaN:\n%s", out)
	}
}

package pipeline

import (
	"context"
	"time"

	"velox-server/internal/store"
)

// JobPhaseTimingRecorder is the bounded-label metrics sink for measured
// job phases (velox_job_phase_duration_seconds{phase,outcome}). Production
// passes *metrics.Collector; nil is a noop.
type JobPhaseTimingRecorder interface {
	RecordJobPhase(phase, outcome string, duration time.Duration)
}

type intakePhaseTiming struct {
	phase      string
	durationMS int64
	outcome    string
}
type intakePhaseCollector struct{ stages []intakePhaseTiming }
type intakePhaseCollectorKey struct{}

func addIntakePhaseTiming(ctx context.Context, phase string, started time.Time, ok bool) {
	collector, _ := ctx.Value(intakePhaseCollectorKey{}).(*intakePhaseCollector)
	if collector == nil {
		return
	}
	outcome := "ok"
	if !ok {
		outcome = "failed"
	}
	collector.stages = append(collector.stages, intakePhaseTiming{phase: phase, durationMS: time.Since(started).Milliseconds(), outcome: outcome})
}

func persistIntakePhaseTimings(ctx context.Context, db *store.SQLiteStore, recorder JobPhaseTimingRecorder, jobID, taskID, planSHA string, stages []intakePhaseTiming) {
	if db == nil || jobID == "" {
		return
	}
	for _, stage := range stages {
		_ = db.RecordJobPhaseTiming(ctx, store.JobPhaseTiming{JobID: jobID, TaskID: taskID, RunID: jobID, Phase: stage.phase, DurationMS: stage.durationMS, Outcome: stage.outcome, PlanSHA256: planSHA})
		if recorder != nil {
			recorder.RecordJobPhase(stage.phase, stage.outcome, time.Duration(stage.durationMS)*time.Millisecond)
		}
	}
}

package pipeline

import (
	"context"
	"time"

	"velox-server/internal/store"
)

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

func persistIntakePhaseTimings(ctx context.Context, db *store.SQLiteStore, jobID, taskID, planSHA string, stages []intakePhaseTiming) {
	if db == nil || jobID == "" {
		return
	}
	for _, stage := range stages {
		_ = db.RecordJobPhaseTiming(ctx, store.JobPhaseTiming{JobID: jobID, TaskID: taskID, RunID: jobID, Phase: stage.phase, DurationMS: stage.durationMS, Outcome: stage.outcome, PlanSHA256: planSHA})
	}
}

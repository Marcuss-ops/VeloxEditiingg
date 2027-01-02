package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"velox-server/internal/store"
)

// JobPhaseTimingRecorder is the bounded-label metrics sink for measured
// job phases (velox_job_phase_duration_seconds{phase,outcome}). Production
// passes *metrics.Collector; nil is a noop.
type JobPhaseTimingRecorder interface {
	RecordJobPhase(phase, outcome string, duration time.Duration)
}

type jobPhaseBoundaryTaskSpecStore interface {
	MergeTaskSpecPayloadWithPhaseBoundaries(context.Context, string, map[string]interface{}, []store.JobPhaseBoundary) (map[string]interface{}, error)
}

type jobPhaseBoundaryFinalizer interface {
	FinalizeTaskSpecWithPhaseBoundaries(context.Context, string, string, map[string]interface{}, []store.JobPhaseBoundary) (map[string]interface{}, error)
}

func mergeTaskSpecWithPhaseBoundaries(ctx context.Context, specs interface {
	MergeTaskSpecPayload(context.Context, string, map[string]interface{}) (map[string]interface{}, error)
}, taskID string, patch map[string]interface{}, boundaries ...store.JobPhaseBoundary) (map[string]interface{}, error) {
	if writer, ok := specs.(jobPhaseBoundaryTaskSpecStore); ok {
		return writer.MergeTaskSpecPayloadWithPhaseBoundaries(ctx, taskID, patch, boundaries)
	}
	return specs.MergeTaskSpecPayload(ctx, taskID, patch)
}

func phaseBoundaryKey(kind, jobID, identity string) string {
	digest := sha256.Sum256([]byte(jobID + "\x00" + identity))
	return kind + ":" + hex.EncodeToString(digest[:])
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

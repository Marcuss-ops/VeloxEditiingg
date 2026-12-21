// Package metrics / collector_job_phases.go
//
// Canonical job-phase duration histogram. `job_phase_timings` (migration
// 202) is the durable per-job record (job_id / plan_sha256 / recorded_at
// stay in SQL); Prometheus receives only the closed vocabularies:
//
//	velox_job_phase_duration_seconds{phase,outcome}   histogram — seconds
//
// phase is the union of the master intake phases (plan_validation,
// stock_pool_resolution, publishing_target_resolution, asset_admission,
// resolver_commit, decode, master_intake) and the worker lifecycle phases
// carried on prefetch_prepared (prejob_finalize, output_ready, cache_warm,
// evidence_persist, plus the prefetch/assembly/upload/delivery phases).
// Anything outside the allowlist collapses to "other" so a typo in a
// worker build can never explode the TSDB cardinality; outcome collapses
// the same way to ok | failed | skipped | cancelled | timeout.
package metrics

import "time"

// JobPhaseTimingSink is the bounded-label surface consumed by the master
// intake path and the gRPC lifecycle handler. The Collector implements it;
// nil is a noop for deployments without a registry.
type JobPhaseTimingSink interface {
	RecordJobPhase(phase, outcome string, duration time.Duration)
}

var _ JobPhaseTimingSink = (*Collector)(nil)

var jobPhaseSecondsBuckets = []float64{0.005, 0.025, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 900, 1800}

var jobPhaseLabelAllowed = map[string]struct{}{
	// Master intake phases (job_submit_core.go / job_prepare_finalize.go).
	"decode":                       {},
	"plan_validation":              {},
	"stock_pool_resolution":        {},
	"publishing_target_resolution": {},
	"asset_admission":              {},
	"resolver_commit":              {},
	"master_intake":                {},
	"prefetch_dispatch":            {},
	"finalize_wait":                {},
	"dispatch":                     {},
	// Worker prefetch lifecycle phases (prefetch_lifecycle.go).
	"prejob_finalize":   {},
	"output_ready":      {},
	"cache_warm":        {},
	"evidence_persist":  {},
	"prefetch":          {},
	"media_probe":       {},
	"download":          {},
	"assembly":          {},
	"output_validation": {},
	"artifact_upload":   {},
	"drive_delivery":    {},
	"finalize":          {},
}

var jobPhaseOutcomeAllowed = map[string]struct{}{
	"ok":        {},
	"failed":    {},
	"skipped":   {},
	"cancelled": {},
	"timeout":   {},
}

func boundedJobPhaseLabel(value string) string {
	if _, ok := jobPhaseLabelAllowed[value]; ok {
		return value
	}
	return "other"
}

func boundedJobPhaseOutcome(value string) string {
	if _, ok := jobPhaseOutcomeAllowed[value]; ok {
		return value
	}
	return "other"
}

func (c *Collector) initJobPhaseFamilies() {
	c.jobPhaseDuration = NewHistogramFamily(
		"velox_job_phase_duration_seconds",
		"Measured duration of one canonical job phase (master intake and worker lifecycle), labelled by closed phase and outcome vocabularies",
		[]string{"phase", "outcome"},
		jobPhaseSecondsBuckets,
	)
}

func (c *Collector) jobPhaseFamilies() []*Family {
	return []*Family{c.jobPhaseDuration}
}

// RecordJobPhase observes one measured phase duration. Negative values are
// clamped to zero (clock skew across hosts must not corrupt the buckets) and
// label values outside the closed vocabularies collapse to "other".
func (c *Collector) RecordJobPhase(phase, outcome string, duration time.Duration) {
	if c == nil || c.jobPhaseDuration == nil {
		return
	}
	if duration < 0 {
		duration = 0
	}
	c.jobPhaseDuration.Observe([]string{boundedJobPhaseLabel(phase), boundedJobPhaseOutcome(outcome)}, duration.Seconds())
}

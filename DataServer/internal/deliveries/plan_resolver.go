// sql-allowlist: deliveries SQLiteDeliveryPlanResolver — per-job delivery_plan lookup (job_delivery_plans only). Consumed by artifact finalization at the point of job_deliveries INSERT.

// Package deliveries / plan_resolver.go — PR delivery plan resolver.
//
// SQLiteDeliveryPlanResolver implements artifacts.DeliveryPlanResolver by
// querying the explicit per-job job_delivery_plans table. A job without an
// explicit plan is never routed to an unrelated global destination.
//
// Phase 5.1-5.5: per-plan retry_budget. Each row in job_delivery_plans
// carries an integer retry_budget; the resolver exposes it via
// PlanContext so the DeliveryRunner can override the runner-wide
// MaxAttempts on a per-delivery basis. The plan is acquired at the
// Job level (FinalizeVerified → DeliveryPlanResolver) and stamped
// onto job_deliveries rows at INSERT time, making retry decisions
// durable across restarts.
package deliveries

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/storecore"
	"velox-server/internal/telemetry"
)

// ErrNoExplicitPlan is returned when no per-job delivery plan exists.
var ErrNoExplicitPlan = deliverycontract.ErrNoExplicitPlan

// PlanContext is the per-destination slice of the resolver's result.
// One row per (destination_id, retry_budget, priority). The runner
// reads MaxAttempts = retry_budget at INSERT time and stamps it on
// job_deliveries so the durable attempt counter does NOT regress on
// restart.
//
// Priority orders parallel workers (lower = first). The runner
// preserves the order in the SQL response.
//
// AcquiredAt is set to time.Now().UTC() at Resolve time. The
// DeliveryRunner uses it to mark the "since when this plan has been
// in effect" boundary for any audit log / re-resolve decision.
type PlanContext struct {
	DestinationID string
	PublicationID string
	Priority      int
	RetryBudget   int             // max attempts before FAILED
	Backoff       []time.Duration // optional per-plan override; nil → runner default
	AcquiredAt    time.Time
}

// Plan is the full resolver response: per-destination contexts and
// the job_id the plan was bound to. Used by FinalizeVerified to pass
// the plan to DeliveryRunner at job_deliveries INSERT time.
type Plan struct {
	JobID        string
	Destinations []PlanContext
	ResolvedAt   time.Time
}

// SQLiteDeliveryPlanResolver implements deliverycontract.DeliveryPlanResolver
// against a *sql.DB. It queries only explicit job_delivery_plans rows.
type SQLiteDeliveryPlanResolver struct {
	db *sql.DB
}

// NewSQLiteDeliveryPlanResolver creates a resolver backed by *sql.DB.
// Every delivery must be present in the explicit per-job plan.
func NewSQLiteDeliveryPlanResolver(db *sql.DB) *SQLiteDeliveryPlanResolver {
	return &SQLiteDeliveryPlanResolver{db: db}
}

// ResolveDestinations implements deliverycontract.DeliveryPlanResolver.
//
// Returns one artifacts.DeliveryDestination per resolved target so the
// finalize writer can stamp durable max_attempts onto job_deliveries
// at INSERT time (Step 5/8 canonical-purity).
//
// Resolution: look for enabled per-job plans and return ErrNoExplicitPlan
// when none exist. No global destination query is permitted.
func (r *SQLiteDeliveryPlanResolver) ResolveDestinations(ctx context.Context, jobID, artifactID string) ([]deliverycontract.DeliveryDestination, error) {
	plan, err := r.ResolvePlan(ctx, jobID, artifactID)
	return destinationsFromPlan(plan, err)
}

// ResolveDestinationsTx reads the same plan on the finalizer's transaction.
// It avoids waiting for another pool connection and observes one snapshot.
func (r *SQLiteDeliveryPlanResolver) ResolveDestinationsTx(ctx context.Context, tx storecore.DBTX, jobID, artifactID string) ([]deliverycontract.DeliveryDestination, error) {
	if r == nil || tx == nil {
		return nil, deliverycontract.ErrResolverNotConfigured
	}
	plan, err := resolvePlan(ctx, tx, jobID, artifactID)
	return destinationsFromPlan(plan, err)
}

func destinationsFromPlan(plan *Plan, err error) ([]deliverycontract.DeliveryDestination, error) {
	if err != nil {
		return nil, err
	}
	if plan == nil {
		return nil, nil
	}
	out := make([]deliverycontract.DeliveryDestination, 0, len(plan.Destinations))
	for _, pc := range plan.Destinations {
		budget := pc.RetryBudget
		if budget < 0 {
			return nil, fmt.Errorf("deliveries: negative retry budget for destination %s", pc.DestinationID)
		}
		out = append(out, deliverycontract.DeliveryDestination{
			DestinationID: pc.DestinationID,
			PublicationID: pc.PublicationID,
			MaxAttempts:   budget,
		})
	}
	return out, nil
}

// ResolvePlan returns the full plan (per-destination retry_budget + priority)
// for a job. Use this instead of ResolveDestinations when the caller
// (FinalizeVerified, DeliveryRunner) needs the retry_budget.
//
// Phase 5.1-5.5: the plan is acquired at the JOB level (not per-
// artifact) and INSERTed into job_deliveries in step 9 of the
// finalization tx (coordinator.CommitAttempt). Each job_deliveries
// row carries the retry_budget it was stamped with, so the runner
// reads it back at claim time and overrides cfg.MaxAttempts
// per-delivery.
//
// Idempotency: the per-plan rows are not stateful (a re-resolve
// returns the same priority/retry_budget). The plan itself is a
// configuration, not an attempt tracker; the attempt counter lives
// on job_deliveries.attempt_count.
func (r *SQLiteDeliveryPlanResolver) ResolvePlan(ctx context.Context, jobID, artifactID string) (*Plan, error) {
	if r == nil || r.db == nil {
		return nil, deliverycontract.ErrResolverNotConfigured
	}
	return resolvePlan(ctx, r.db, jobID, artifactID)
}

type planQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func resolvePlan(ctx context.Context, queryer planQueryer, jobID, artifactID string) (*Plan, error) {

	// Step 1: check for per-job plans.
	telemetry.RecordEnqueueResolverQuery(ctx, "plans")
	query := `SELECT p.destination_id, COALESCE(p.publication_id,''), p.priority, p.retry_budget
		FROM job_delivery_plans p
		WHERE p.job_id = ? AND p.enabled = 1`
	args := []any{jobID}
	if artifactID != "" {
		query = `SELECT p.destination_id, COALESCE(p.publication_id,''), p.priority, p.retry_budget
		FROM job_delivery_plans p
		JOIN artifacts a ON a.id = ?
		WHERE p.job_id = ? AND p.enabled = 1
		  AND (
			(COALESCE(json_extract(p.metadata_json, '$.output_variant_id'),'') <> ''
			 AND a.output_kind = json_extract(p.metadata_json, '$.output_variant_id'))
			OR
			(COALESCE(json_extract(p.metadata_json, '$.output_artifact_role'),'') <> ''
			 AND a.output_kind = json_extract(p.metadata_json, '$.output_artifact_role'))
			OR
			(COALESCE(json_extract(p.metadata_json, '$.output_variant_id'),'') = ''
			 AND COALESCE(json_extract(p.metadata_json, '$.output_artifact_role'),'') = ''
			 AND (a.output_kind IN ('final_video','video') OR (a.output_kind='' AND a.type IN ('video','final_video'))))
		  )`
		args = []any{artifactID, jobID}
	}
	query += ` ORDER BY p.priority ASC, p.publication_id ASC, p.destination_id ASC`
	rows, err := queryer.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("deliveries: ResolvePlan plans query: %w", err)
	}
	defer rows.Close()

	plan := &Plan{JobID: jobID, ResolvedAt: time.Now().UTC()}
	for rows.Next() {
		var (
			destID, publicationID string
			priority              int
			retryBud              int
		)
		if err := rows.Scan(&destID, &publicationID, &priority, &retryBud); err != nil {
			return nil, fmt.Errorf("deliveries: ResolvePlan plans scan: %w", err)
		}
		plan.Destinations = append(plan.Destinations, PlanContext{
			DestinationID: destID,
			PublicationID: publicationID,
			Priority:      priority,
			RetryBudget:   retryBud,
			AcquiredAt:    plan.ResolvedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("deliveries: ResolvePlan plans rows: %w", err)
	}
	if len(plan.Destinations) > 0 {
		return plan, nil
	}

	return nil, fmt.Errorf("%w: job_id=%s (create a job_delivery_plans row for this job)",
		deliverycontract.ErrNoExplicitPlan, jobID)
}

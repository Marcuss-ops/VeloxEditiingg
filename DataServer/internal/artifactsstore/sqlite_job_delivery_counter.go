// Package artifactsstore is the SQLite persistence for the artifacts /
// verified-finalization pipeline. It was split out of the internal/store
// god-package: the consumer-owned ports (JobDeliveryCounter, FinalizationWriter,
// …) live in internal/artifacts, the orchestration lives in internal/artifacts,
// and this package owns only the SQLite SQL/CAS. It depends on leaves
// (deliverycontract, storecore) and never on internal/store.
package artifactsstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"velox-server/internal/deliverycontract"
	"velox-shared/contract/deliveryplan"
)

// SQLiteJobDeliveryCounter is the production implementation of the
// consumer-owned JobDeliveryCounter port on top of *sql.DB. All methods
// tolerate sql.ErrNoRows by returning 0 (the caller treats 0 as "no rows",
// which differs semantically from a real error).
//
// The interface itself lives in the consumer package (internal/artifacts)
// so the consumer owns the contract. This package does not import that
// consumer package to avoid an import cycle; instead, a local anonymous
// interface provides a compile-time assertion that the concrete type
// satisfies the contract's method shape (structural interface matching).
type SQLiteJobDeliveryCounter struct {
	db       *sql.DB
	resolver deliverycontract.DeliveryPlanResolver
}

// NewSQLiteJobDeliveryCounter constructs the typed reader. db and resolver
// must remain available for the lifetime of the reader.
func NewSQLiteJobDeliveryCounter(db *sql.DB, resolver deliverycontract.DeliveryPlanResolver) *SQLiteJobDeliveryCounter {
	if db == nil {
		panic("store: NewSQLiteJobDeliveryCounter requires a non-nil *sql.DB")
	}
	if resolver == nil {
		panic("store: NewSQLiteJobDeliveryCounter requires a delivery plan resolver")
	}
	return &SQLiteJobDeliveryCounter{db: db, resolver: resolver}
}

// Compile-time assertion using an anonymous interface. The consumer-owned
// port in internal/artifacts has the identical method signature, so
// SQLiteJobDeliveryCounter satisfies it structurally without forcing an
// import cycle.
var _ interface {
	CountExpectedDeliveries(ctx context.Context, jobID, artifactID string) (int, error)
} = (*SQLiteJobDeliveryCounter)(nil)

// CountExpectedDeliveries returns the expected final audio stream count
// for the given job. Delivery fan-out does not multiply media
// streams: every published MP4 must carry exactly one final audio stream.
func (c *SQLiteJobDeliveryCounter) CountExpectedDeliveries(ctx context.Context, jobID, artifactID string) (int, error) {
	if jobID == "" || artifactID == "" {
		return 0, fmt.Errorf("store: JobDeliveryCounter.CountExpectedDeliveries: job and artifact IDs are required")
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: JobDeliveryCounter.CountExpectedDeliveries begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	destinations, planErr := c.resolver.ResolveDestinationsTx(ctx, tx, jobID, artifactID)
	if planErr != nil && !errors.Is(planErr, deliverycontract.ErrNoExplicitPlan) {
		return 0, fmt.Errorf("store: JobDeliveryCounter.CountExpectedDeliveries plan: %w", planErr)
	}
	if planErr == nil && len(destinations) > 0 {
		return 1, nil
	}
	// A render-only job is the one intentional no-delivery contract. The
	// finalizer accepts it explicitly and therefore the pre-commit probe must
	// compare against zero expected delivery streams rather than turning the
	// valid render-only path into a missing-plan error.
	var requestJSON string
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(request_json, '{}') FROM jobs WHERE job_id = ?`, jobID).
		Scan(&requestJSON); err != nil {
		return 0, fmt.Errorf("store: JobDeliveryCounter.CountExpectedDeliveries job contract: %w", err)
	}
	renderOnly, err := deliveryplan.IsRenderOnlyJSON([]byte(requestJSON))
	if err != nil {
		return 0, fmt.Errorf("store: JobDeliveryCounter.CountExpectedDeliveries invalid request_json: %w", err)
	}
	if renderOnly {
		return 0, nil
	}
	// No explicit plan exists for a normal job. Never count unrelated global
	// delivery_destinations: finalization must fail closed.
	return 0, fmt.Errorf("%w: job_id=%s", deliverycontract.ErrNoExplicitPlan, jobID)
}

package deliveries

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/store"
	"velox-server/internal/telemetry"
)

func TestResolvePlanFailsClosedWithoutDatabase(t *testing.T) {
	resolver := NewSQLiteDeliveryPlanResolver(nil)

	if _, err := resolver.ResolvePlan(context.Background(), "job-without-store", ""); !errors.Is(err, deliverycontract.ErrResolverNotConfigured) {
		t.Fatalf("ResolvePlan error = %v, want ErrResolverNotConfigured", err)
	}
	if _, err := resolver.ResolveDestinations(context.Background(), "job-without-store", ""); !errors.Is(err, deliverycontract.ErrResolverNotConfigured) {
		t.Fatalf("ResolveDestinations error = %v, want ErrResolverNotConfigured", err)
	}
}

func TestDestinationsFromPlanRejectsNegativeRetryBudget(t *testing.T) {
	_, err := destinationsFromPlan(&Plan{Destinations: []PlanContext{{
		DestinationID: "destination-1",
		RetryBudget:   -1,
	}}}, nil)
	if err == nil {
		t.Fatal("negative persisted retry budget must fail closed")
	}
}

func TestResolvePlanTreatsEmptyArtifactSelectorsAsAbsent(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
		CREATE TABLE artifacts (id TEXT PRIMARY KEY, type TEXT, output_kind TEXT);
		CREATE TABLE job_delivery_plans (
			job_id TEXT, destination_id TEXT, publication_id TEXT, priority INTEGER,
			retry_budget INTEGER, metadata_json TEXT, enabled INTEGER
		);
		INSERT INTO artifacts VALUES ('artifact-1', 'final_video', 'final_video');
		INSERT INTO job_delivery_plans VALUES
			('job-1', 'destination-1', 'publication-1', 0, 0,
			 '{"output_variant_id":"","output_artifact_role":""}', 1);
	`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewSQLiteDeliveryPlanResolver(db).ResolvePlan(
		context.Background(), "job-1", "artifact-1")
	if err != nil {
		t.Fatalf("ResolvePlan with empty selectors: %v", err)
	}
	if plan == nil || len(plan.Destinations) != 1 ||
		plan.Destinations[0].DestinationID != "destination-1" ||
		plan.Destinations[0].RetryBudget != 0 {
		t.Fatalf("resolved plan = %#v, want explicit destination with retry budget 0", plan)
	}
}

func TestResolvePlanPreservesMigratedRetryBudgetDefault(t *testing.T) {
	db, err := store.NewSQLiteStore(t.TempDir() + "/resolver-legacy-retry.sqlite")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.DB().Exec(`
		INSERT INTO jobs (job_id, status, revision, max_retries, created_at, updated_at, migrated_at)
		VALUES ('legacy-retry-job', 'PENDING', 0, 5, ?, ?, ?)`, now, now, now); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO delivery_destinations
			(destination_id, provider, name, enabled, created_at, updated_at)
		VALUES ('legacy-retry-destination', 'drive', 'Legacy', 1, ?, ?)`, now, now); err != nil {
		t.Fatalf("seed destination: %v", err)
	}
	// This row shape models plans created before retry_budget was explicit;
	// migrations 069 and 156 preserve their historical value as durable data.
	if _, err := db.DB().Exec(`
		INSERT INTO job_delivery_plans
			(job_id, destination_id, enabled, priority, created_at, updated_at)
		VALUES ('legacy-retry-job', 'legacy-retry-destination', 1, 0, ?, ?)`, now, now); err != nil {
		t.Fatalf("seed migrated plan: %v", err)
	}

	plan, err := NewSQLiteDeliveryPlanResolver(db.DB()).ResolvePlan(
		context.Background(), "legacy-retry-job", "")
	if err != nil {
		t.Fatalf("resolve migrated plan: %v", err)
	}
	if plan == nil || len(plan.Destinations) != 1 || plan.Destinations[0].RetryBudget != 5 {
		t.Fatalf("resolved plan = %#v, want the persisted historical budget 5", plan)
	}
}

func TestResolvePlanRecordsExplicitPlanQueriesAndRejectsMissingPlan(t *testing.T) {
	db, err := store.NewSQLiteStore(t.TempDir() + "/resolver-metrics.sqlite")
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.DB().Exec(`
		INSERT INTO jobs (job_id, status, revision, max_retries, created_at, updated_at, migrated_at)
		VALUES (?, 'PENDING', 0, 3, ?, ?, ?)`, "planned-job", now, now, now); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO delivery_destinations
			(destination_id, provider, name, enabled, created_at, updated_at)
		VALUES (?, ?, ?, 1, ?, ?)`, "fallback-destination", "drive", "Fallback", now, now); err != nil {
		t.Fatalf("seed delivery destination: %v", err)
	}
	if _, err := db.DB().Exec(`
		INSERT INTO job_delivery_plans
			(job_id, destination_id, enabled, priority, retry_budget, created_at, updated_at)
		VALUES (?, ?, 1, 0, 3, ?, ?)`, "planned-job", "fallback-destination", now, now); err != nil {
		t.Fatalf("seed job delivery plan: %v", err)
	}

	resolver := NewSQLiteDeliveryPlanResolver(db.DB())
	ctx, metrics := telemetry.WithEnqueueMetrics(context.Background(), false)

	planned, err := resolver.ResolvePlan(ctx, "planned-job", "")
	if err != nil {
		t.Fatalf("ResolvePlan explicit: %v", err)
	}
	if planned == nil || len(planned.Destinations) != 1 {
		t.Fatalf("explicit plan = %#v, want one destination", planned)
	}

	if _, err := resolver.ResolvePlan(ctx, "missing-plan-job", ""); err == nil {
		t.Fatal("missing explicit plan must fail closed")
	}

	snapshot := metrics.Snapshot()
	if snapshot.ResolverQueries != 2 {
		t.Fatalf("resolver query count = %d, want 2", snapshot.ResolverQueries)
	}
	if snapshot.ResolverPlanQueries != 2 {
		t.Fatalf("plan query count = %d, want 2", snapshot.ResolverPlanQueries)
	}
}

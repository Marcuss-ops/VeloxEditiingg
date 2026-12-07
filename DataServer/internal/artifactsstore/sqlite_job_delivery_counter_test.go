package artifactsstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/storecore"

	_ "github.com/mattn/go-sqlite3"
)

type counterPlanResolver struct {
	destinations []deliverycontract.DeliveryDestination
	err          error
	jobID        string
	artifactID   string
}

func (r *counterPlanResolver) ResolveDestinations(context.Context, string, string) ([]deliverycontract.DeliveryDestination, error) {
	panic("not used")
}

func (r *counterPlanResolver) ResolveDestinationsTx(_ context.Context, _ storecore.DBTX, jobID, artifactID string) ([]deliverycontract.DeliveryDestination, error) {
	r.jobID, r.artifactID = jobID, artifactID
	return r.destinations, r.err
}

func TestJobDeliveryCounterUsesArtifactPlanAndRenderOnlyContract(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE jobs (job_id TEXT PRIMARY KEY, request_json TEXT);
		INSERT INTO jobs (job_id, request_json) VALUES ('job-1', '{"render_only":true}');`); err != nil {
		t.Fatal(err)
	}

	resolver := &counterPlanResolver{destinations: []deliverycontract.DeliveryDestination{
		{DestinationID: "one"}, {DestinationID: "two"}, {DestinationID: "three"},
	}}
	counter := NewSQLiteJobDeliveryCounter(db, resolver)
	got, err := counter.CountExpectedDeliveries(context.Background(), "job-1", "artifact-video")
	if err != nil || got != 1 {
		t.Fatalf("published artifact streams = %d, err=%v; want 1, nil", got, err)
	}
	if resolver.jobID != "job-1" || resolver.artifactID != "artifact-video" {
		t.Fatalf("resolver received job/artifact = %q/%q", resolver.jobID, resolver.artifactID)
	}

	resolver.destinations = nil
	resolver.err = deliverycontract.ErrNoExplicitPlan
	got, err = counter.CountExpectedDeliveries(context.Background(), "job-1", "artifact-render-only")
	if err != nil || got != 0 {
		t.Fatalf("render-only artifact streams = %d, err=%v; want 0, nil", got, err)
	}

	if _, err := db.Exec(`UPDATE jobs SET request_json='{}' WHERE job_id='job-1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := counter.CountExpectedDeliveries(context.Background(), "job-1", "artifact-without-plan"); !errors.Is(err, deliverycontract.ErrNoExplicitPlan) {
		t.Fatalf("missing-plan error = %v, want ErrNoExplicitPlan", err)
	}
}

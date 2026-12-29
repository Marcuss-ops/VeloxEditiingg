package pipeline

import (
	"context"
	"testing"
	"time"

	"velox-server/internal/config"
	"velox-server/internal/taskgraph"
)

type prepareReceiptStore struct {
	payload map[string]interface{}
	writes  int
}

func (s *prepareReceiptStore) Get(context.Context, string) (*taskgraph.Task, error) { return nil, nil }
func (s *prepareReceiptStore) List(context.Context, taskgraph.Filter) ([]taskgraph.Task, error) {
	return nil, nil
}
func (s *prepareReceiptStore) GetByJobID(context.Context, string) (*taskgraph.Task, error) {
	return &taskgraph.Task{ID: "task-1", JobID: "job-1", Status: taskgraph.StatusReady}, nil
}
func (s *prepareReceiptStore) GetTaskSpecPayload(context.Context, string) (map[string]interface{}, error) {
	return s.payload, nil
}
func (s *prepareReceiptStore) MergeTaskSpecPayload(_ context.Context, _ string, patch map[string]interface{}) (map[string]interface{}, error) {
	s.writes++
	for key, value := range patch {
		s.payload[key] = value
	}
	return s.payload, nil
}

func TestRuntimePrepareReceiptIsStableDurableAndRejectsEnvelopeDrift(t *testing.T) {
	store := &prepareReceiptStore{payload: map[string]interface{}{}}
	h := &Handlers{cfg: &config.Config{}, jobs: JobsDeps{TaskReader: store}}
	preparedAt := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	req := SubmitJobRequest{IdempotencyKey: "prepare-r41", RuntimePayload: map[string]interface{}{"runtime_assets": []interface{}{map[string]interface{}{"asset_id": "overlay-01"}}}}
	proposed, err := newRuntimePrepareReceipt(req, preparedAt)
	if err != nil {
		t.Fatal(err)
	}
	first, err := h.persistRuntimePrepareReceipt(context.Background(), "job-1", proposed)
	if err != nil {
		t.Fatal(err)
	}
	if first.PrepareID == "" || first.EnvelopeSHA256 == "" || !first.ExpiresAt.Equal(preparedAt.Add(taskgraph.DefaultRuntimeAssetsPrepareTTL)) {
		t.Fatalf("incomplete receipt: %+v", first)
	}

	retry, err := newRuntimePrepareReceipt(req, preparedAt.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := h.persistRuntimePrepareReceipt(context.Background(), "job-1", retry)
	if err != nil {
		t.Fatal(err)
	}
	if stored.PrepareID != first.PrepareID || stored.EnvelopeSHA256 != first.EnvelopeSHA256 || !stored.ExpiresAt.Equal(first.ExpiresAt) {
		t.Fatalf("retry changed durable receipt: first=%+v retry=%+v", first, stored)
	}
	if store.writes != 1 {
		t.Fatalf("writes=%d, want one durable receipt write", store.writes)
	}

	changed := req
	changed.RuntimePayload = map[string]interface{}{"runtime_assets": []interface{}{map[string]interface{}{"asset_id": "overlay-02"}}}
	drifted, err := newRuntimePrepareReceipt(changed, preparedAt.Add(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.persistRuntimePrepareReceipt(context.Background(), "job-1", drifted); err != errPrepareReceiptConflict {
		t.Fatalf("different envelope error=%v, want %v", err, errPrepareReceiptConflict)
	}
}

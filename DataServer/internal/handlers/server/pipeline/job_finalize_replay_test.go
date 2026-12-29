package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"velox-server/internal/config"
	"velox-server/internal/taskgraph"

	"github.com/gin-gonic/gin"
)

type finalizeReplayStore struct {
	payload    map[string]interface{}
	writes     int
	taskStatus taskgraph.Status
}

func (s *finalizeReplayStore) Get(context.Context, string) (*taskgraph.Task, error) { return nil, nil }
func (s *finalizeReplayStore) List(context.Context, taskgraph.Filter) ([]taskgraph.Task, error) {
	return nil, nil
}
func (s *finalizeReplayStore) GetByJobID(context.Context, string) (*taskgraph.Task, error) {
	status := s.taskStatus
	if status == "" {
		status = taskgraph.StatusReady
	}
	return &taskgraph.Task{ID: "task-1", JobID: "job-1", Status: status}, nil
}
func (s *finalizeReplayStore) GetTaskSpecPayload(context.Context, string) (map[string]interface{}, error) {
	return s.payload, nil
}
func (s *finalizeReplayStore) MergeTaskSpecPayload(context.Context, string, map[string]interface{}) (map[string]interface{}, error) {
	s.writes++
	return s.payload, nil
}

func TestFinalizeReplayPreservesWaitingAndFailedStates(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		state  string
		status int
		code   string
	}{
		{runtimeFinalizeQueued, http.StatusAccepted, ""},
		{runtimeFinalizeRunning, http.StatusAccepted, ""},
		{runtimeFinalizeRetryWait, http.StatusAccepted, ""},
		{runtimeFinalizeWaitingPreparation, http.StatusAccepted, ""},
		{runtimeFinalizeWaitingAssets, http.StatusAccepted, ""},
		{runtimeFinalizeFailed, http.StatusConflict, "runtime_finalize_failed"},
	} {
		t.Run(tc.state, func(t *testing.T) {
			s := &finalizeReplayStore{payload: map[string]interface{}{
				"runtime_finalize_idempotency_key": "finalize-1",
				"runtime_assets_pending":           true,
				runtimeFinalizeStatusKey:           tc.state,
				runtimeFinalizeErrorKey:            "preparation failed",
			}}
			h := &Handlers{cfg: &config.Config{}, jobs: JobsDeps{TaskReader: s}}
			r := gin.New()
			r.POST("/jobs/:id/finalize", h.FinalizeJob())
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/jobs/job-1/finalize", strings.NewReader(`{"idempotency_key":"finalize-1"}`))
			r.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			var body map[string]interface{}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body["finalization_status"] != tc.state || (tc.code != "" && body["error"] != tc.code) {
				t.Fatalf("unexpected response: %v", body)
			}
			if s.writes != 0 {
				t.Fatalf("replay changed task spec %d times", s.writes)
			}
		})
	}
}

func TestFinalizeReplayReportsTerminalPreparationFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &finalizeReplayStore{taskStatus: taskgraph.StatusFailed, payload: map[string]interface{}{
		"runtime_finalize_idempotency_key": "finalize-1",
		"runtime_assets_pending":           true,
		runtimeFinalizeStatusKey:           runtimeFinalizeFailed,
		runtimeFinalizeErrorKey:            "preparation task failed",
		"runtime_finalize_error_code":      "PREPARATION_TASK_FAILED",
	}}
	h := &Handlers{cfg: &config.Config{}, jobs: JobsDeps{TaskReader: s}}
	r := gin.New()
	r.POST("/jobs/:id/finalize", h.FinalizeJob())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/jobs/job-1/finalize", strings.NewReader(`{"idempotency_key":"finalize-1"}`)))
	var body map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusConflict || body["failure_code"] != "PREPARATION_TASK_FAILED" || body["message"] != "preparation task failed" || s.writes != 0 {
		t.Fatalf("status=%d body=%v writes=%d", w.Code, body, s.writes)
	}
}

func TestFinalizeRetryAfterLostAcceptedResponseIsDurableAndDiagnosable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &finalizeReplayStore{payload: map[string]interface{}{
		"runtime_prepare_receipt": map[string]interface{}{
			"prepare_id": "prep-r41", "envelope_sha256": strings.Repeat("a", 64), "expires_at": "2026-12-29T12:45:00Z",
		},
		"runtime_finalize_idempotency_key": "finalize-r41",
		"runtime_assets_pending":           true,
		"runtime_finalize_status":          runtimeFinalizeQueued,
		"runtime_finalize_missing_assets":  []interface{}{map[string]interface{}{"asset_id": "stock-17"}},
	}}
	h := &Handlers{cfg: &config.Config{}, jobs: JobsDeps{TaskReader: s}}
	r := gin.New()
	r.POST("/jobs/:id/finalize", h.FinalizeJob())
	previousOutput := log.Writer()
	var logOutput bytes.Buffer
	log.SetOutput(&logOutput)
	defer log.SetOutput(previousOutput)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/jobs/job-1/finalize", strings.NewReader(`{"idempotency_key":"finalize-r41","prepare_id":"prep-r41"}`)))
	if w.Code != http.StatusAccepted || s.writes != 0 || !strings.Contains(w.Body.String(), `"idempotent":true`) {
		t.Fatalf("status=%d body=%s writes=%d", w.Code, w.Body.String(), s.writes)
	}
	logged := logOutput.String()
	for _, want := range []string{"outcome=accepted_replay", "response_loss_possible=true", "prepare_id=prep-r41", "missing_asset_ids=stock-17"} {
		if !strings.Contains(logged, want) {
			t.Errorf("log missing %q: %s", want, logged)
		}
	}
}

func TestFinalizeRejectsAlreadyClaimedTask(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &finalizeReplayStore{taskStatus: taskgraph.StatusLeased, payload: map[string]interface{}{}}
	h := &Handlers{cfg: &config.Config{}, jobs: JobsDeps{TaskReader: s}}
	r := gin.New()
	r.POST("/jobs/:id/finalize", h.FinalizeJob())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/jobs/job-1/finalize", strings.NewReader(`{"idempotency_key":"finalize-r41"}`)))
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), `"error":"job_already_leased"`) || s.writes != 0 {
		t.Fatalf("status=%d body=%s writes=%d", w.Code, w.Body.String(), s.writes)
	}
}

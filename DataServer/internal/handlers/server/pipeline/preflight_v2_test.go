package pipeline

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/config"
)

func TestPreflightRejectsDigestMismatchBeforePublicationLookup(t *testing.T) {
	gin.SetMode(gin.TestMode)
	req := validBatchItem(t, "preflight-bad-digest")
	req.CompiledRenderPlanSHA256 = strings.Repeat("0", 64)
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	r.POST("/validate", (&Handlers{}).ValidateJob())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/validate", bytes.NewReader(body)))
	if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), "INVALID_COMPILED_PLAN") {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestValidateJobAndSubmitDryRunShareRuntimeAssetURLPolicy(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h, db := newSubmitJobE2EStack(t)
	h.cfg = &config.Config{}
	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)

	req := validSubmitJobBody(t, "dry-run-runtime-ssrf")
	req.RuntimeAssets = []map[string]interface{}{{
		"asset_id":   "video-source",
		"sha256":     strings.Repeat("b", 64),
		"size_bytes": 100,
		"source_uri": "https://127.0.0.1/clip.mp4",
	}}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/v1/jobs/validate", "/api/v1/jobs?dry_run=true"} {
		httpReq := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Authorization", "Bearer m2mJobsAuthFake-token")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httpReq)
		var response struct {
			Error   string `json:"error"`
			Details []struct {
				Path   string `json:"path"`
				Reason string `json:"reason"`
			} `json:"details"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
			t.Fatalf("%s response JSON: %v body=%s", path, err, w.Body.String())
		}
		if w.Code != http.StatusUnprocessableEntity || response.Error != "ssrf_rejected" {
			t.Fatalf("%s status=%d error=%q body=%s, want 422 ssrf_rejected", path, w.Code, response.Error, w.Body.String())
		}
		if len(response.Details) != 1 || response.Details[0].Path != "runtime_assets.0.source_uri" || response.Details[0].Reason != "ip_loopback" {
			t.Fatalf("%s details=%+v, want runtime asset loopback rejection", path, response.Details)
		}
	}
	for _, table := range []string{"jobs", "tasks", "creator_forwardings"} {
		var count int
		if err := db.DB().QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("dry-run rejection created %d rows in %s", count, table)
		}
	}
}

func TestValidateJobSuccessUsesCanonicalDryRunWithoutEnqueue(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h, db := newSubmitJobE2EStack(t)
	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)

	body, err := json.Marshal(validSubmitJobBody(t, "validate-dry-run-valid"))
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/jobs/validate", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer m2mJobsAuthFake-token")
	response := httptest.NewRecorder()
	r.ServeHTTP(response, request)
	var decoded map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("response JSON: %v body=%s", err, response.Body.String())
	}
	if response.Code != http.StatusOK || decoded["ok"] != true || decoded["valid"] != true || decoded["dry_run"] != true {
		t.Fatalf("status=%d response=%v, want successful canonical dry run", response.Code, decoded)
	}
	for _, table := range []string{"jobs", "tasks", "creator_forwardings"} {
		var count int
		if err := db.DB().QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("successful validate dry run created %d rows in %s", count, table)
		}
	}
}

func TestEstimateUsesCompiledPlanRatherThanRetiredScenes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	req := validBatchItem(t, "estimate-v2")
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	r.POST("/estimate", (&Handlers{}).EstimateJob())
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/estimate", bytes.NewReader(body)))
	var response map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || response["estimated_output_duration_seconds"].(float64) <= 0 {
		t.Fatalf("status=%d estimate=%v", w.Code, response)
	}
}

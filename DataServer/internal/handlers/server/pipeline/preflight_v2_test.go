package pipeline

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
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

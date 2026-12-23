package pipeline

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestRegisterRoutesRetiresLegacyPipelineSurfaces(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	noopAuth := func(c *gin.Context) { c.Next() }

	(&Handlers{}).RegisterRoutes(r, noopAuth, noopAuth)

	registered := make(map[string]bool)
	for _, route := range r.Routes() {
		registered[route.Method+" "+route.Path] = true
	}

	for _, legacy := range []string{
		http.MethodPost + " /api/script-simple",
		http.MethodPost + " /api/script-multiple",
		http.MethodPost + " /api/remote/pipeline/generate",
		http.MethodGet + " /api/remote/pipeline/status/:trace_id",
		http.MethodDelete + " /api/remote/pipeline/cancel/:trace_id",
	} {
		if registered[legacy] {
			t.Errorf("retired route remains registered: %s", legacy)
		}
	}

	for _, canonical := range []string{
		http.MethodPost + " /api/v1/jobs",
		http.MethodPost + " /api/v1/jobs/pre",
		http.MethodOptions + " /api/v1/jobs/pre",
		http.MethodPost + " /api/v1/jobs/route-probe/finalize",
		http.MethodOptions + " /api/v1/jobs/route-probe/finalize",
		http.MethodPost + " /api/v1/jobs/batch",
		http.MethodGet + " /api/v1/jobs/:id/artifact",
		http.MethodHead + " /api/v1/jobs/:id/artifact",
	} {
		if !registered[canonical] {
			t.Errorf("canonical route is not registered: %s", canonical)
		}
	}

	for _, path := range []string{"/api/v1/jobs/pre", "/api/v1/jobs/route-probe/finalize"} {
		response := httptest.NewRecorder()
		r.ServeHTTP(response, httptest.NewRequest(http.MethodOptions, path, nil))
		if response.Code != http.StatusNoContent || response.Header().Get("Allow") != "POST, OPTIONS" {
			t.Errorf("OPTIONS %s status=%d Allow=%q body=%s", path, response.Code, response.Header().Get("Allow"), response.Body.String())
		}
	}
	probe := httptest.NewRecorder()
	r.ServeHTTP(probe, httptest.NewRequest(http.MethodPost, "/api/v1/jobs/route-probe/finalize", nil))
	if probe.Code != http.StatusBadRequest || !strings.Contains(probe.Body.String(), `"error":"route_probe_only"`) {
		t.Errorf("FINALIZE route probe status=%d body=%s", probe.Code, probe.Body.String())
	}

	for _, retired := range []string{
		http.MethodPost + " /api/v1/pipeline-runs",
		http.MethodGet + " /api/v1/pipeline-runs/:id",
		http.MethodPost + " /api/v1/pipeline-runs/:id/cancel",
		http.MethodPost + " /api/v1/pipeline-runs/:id/retry",
		http.MethodGet + " /api/v1/pipeline-runs/:id/timeline",
		http.MethodGet + " /api/v1/pipeline-runs/:id/artifacts",
		http.MethodGet + " /api/v1/pipeline-runs/:id/deliveries",
	} {
		if registered[retired] {
			t.Errorf("retired pipeline-run route remains registered: %s", retired)
		}
	}
}

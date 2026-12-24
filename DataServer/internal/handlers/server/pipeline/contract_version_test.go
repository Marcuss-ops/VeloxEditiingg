package pipeline

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestContractVersionMiddlewareRejectsUnknownVersionClearly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := &Handlers{}
	r.POST("/api/v1/jobs/pre", h.ContractVersionMiddleware(), func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// Supported version passes and echoes the master version.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs/pre", nil)
	req.Header.Set(ContractVersionHeader, "v1")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK || w.Header().Get(ContractVersionHeader) != MasterContractVersion {
		t.Fatalf("supported version status=%d header=%q", w.Code, w.Header().Get(ContractVersionHeader))
	}

	// Missing header stays backward compatible.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/jobs/pre", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("missing header must be backward compatible, got %d", w.Code)
	}

	// Unknown version: typed error, never a generic 404.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/jobs/pre", nil)
	req.Header.Set(ContractVersionHeader, "v99")
	w = httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusPreconditionFailed {
		t.Fatalf("unsupported version status=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"error":"unsupported_contract_version"`) {
		t.Fatalf("unsupported version body=%s", w.Body.String())
	}
}

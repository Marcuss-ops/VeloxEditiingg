package pipeline

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"velox-server/internal/config"
	"velox-server/internal/store"

	"github.com/gin-gonic/gin"
)

func TestAuditM2MRejectDoesNotWaitForSQLiteWriter(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	ctx := context.Background()
	lock, err := db.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin writer transaction: %v", err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx,
		`INSERT INTO m2m_api_keys (client_id, secret_hash) VALUES ('writer-lock', 'hash')`); err != nil {
		t.Fatalf("acquire sqlite writer lock: %v", err)
	}

	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/api/v1/jobs/x", nil)
	started := time.Now()
	auditM2MReject(c, db, make(chan struct{}, 1), "writer-lock", "scope_missing:jobs.submit")
	if elapsed := time.Since(started); elapsed >= 500*time.Millisecond {
		t.Fatalf("rejection audit blocked response for %s while SQLite writer was held", elapsed)
	}
}

func TestM2MAuthAuditRecordsRequiredScope(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	defer db.Close()

	secret := store.GenerateM2MSecret()
	if err := db.InsertM2MAPIKey(context.Background(), store.M2MAPIKey{
		ClientID: "media-reader", SecretHash: store.HashM2MSecret(secret),
		Scopes: []string{"media.read"}, IsActive: true, RateLimitRPS: 100, RateLimitBurst: 100,
	}); err != nil {
		t.Fatalf("insert M2M key: %v", err)
	}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/v1/media/facets", NewM2MJwScopeAuthMiddleware(&config.Config{}, db, newM2MRateLimiter(), "media.read"),
		func(c *gin.Context) { c.Status(http.StatusNoContent) })
	req := httptest.NewRequest(http.MethodGet, "/api/v1/media/facets", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("request status=%d body=%q, want 204", w.Code, w.Body.String())
	}
	var got string
	if err := db.DB().QueryRowContext(context.Background(),
		`SELECT scope FROM m2m_audit_log WHERE client_id = ? ORDER BY id DESC LIMIT 1`, "media-reader").Scan(&got); err != nil {
		t.Fatalf("read audit scope: %v", err)
	}
	if got != "media.read" {
		t.Fatalf("audited scope=%q, want media.read", got)
	}
}

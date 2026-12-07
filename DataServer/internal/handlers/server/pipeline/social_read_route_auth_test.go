package pipeline

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"velox-server/internal/config"
	"velox-server/internal/store"

	"github.com/gin-gonic/gin"
)

func TestSocialReadRoutesAcceptReadOnlyWorkspaceKey(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	defer db.Close()

	secret := store.GenerateM2MSecret()
	if err := db.InsertM2MAPIKey(context.Background(), store.M2MAPIKey{
		ClientID: "social-status-reader", WorkspaceID: 42,
		SecretHash: store.HashM2MSecret(secret), Scopes: []string{"social.channels.read"},
		IsActive: true, RateLimitRPS: 100, RateLimitBurst: 100,
	}); err != nil {
		t.Fatalf("insert read-only M2M key: %v", err)
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := (&Handlers{}).WithStore(db)
	h.cfg = &config.Config{}
	h.RegisterRoutes(r, nil, NewM2MJwAuthMiddleware(h.cfg, db, nil))

	cases := []struct {
		path       string
		wantStatus int
	}{
		{path: "/api/v1/social/channels?workspace_id=42&platform=youtube", wantStatus: http.StatusServiceUnavailable},
		{path: "/api/v1/social/channels/instaedit_extdst_1/videos?workspace_id=42", wantStatus: http.StatusServiceUnavailable},
		{path: "/api/v1/social/publications/missing", wantStatus: http.StatusNotFound},
		{path: "/api/v1/social/publications/missing/deliveries", wantStatus: http.StatusNotFound},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		response := httptest.NewRecorder()
		r.ServeHTTP(response, req)
		if response.Code != tc.wantStatus {
			t.Errorf("GET %s status=%d body=%s, want %d (read-only key must pass auth)", tc.path, response.Code, response.Body.String(), tc.wantStatus)
		}
	}
}

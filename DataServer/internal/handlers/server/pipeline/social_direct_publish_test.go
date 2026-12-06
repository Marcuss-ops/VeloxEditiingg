package pipeline

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/config"
)

func TestStableDirectDeliveryID(t *testing.T) {
	first := stableDirectDeliveryID("black-mp4-001|instaedit_destination-a")
	if first == "" || first != stableDirectDeliveryID("black-mp4-001|instaedit_destination-a") {
		t.Fatalf("stableDirectDeliveryID is not deterministic: %q", first)
	}
	if first == stableDirectDeliveryID("black-mp4-001|instaedit_destination-b") {
		t.Fatalf("different destinations shared direct delivery ID %q", first)
	}
}

func TestDirectSocialPublishRequiresReadAndSubmitScopes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	bundle := newM2MBundle(t, m2mBundleOpts{clientID: "direct-publish-scope-test", rps: 10, burst: 10})
	defer bundle.db.Close()
	r := gin.New()
	bundle.h.RegisterRoutes(r, nil, NewM2MJwAuthMiddleware(&config.Config{}, bundle.st, bundle.limiter))

	req := httptest.NewRequest(http.MethodPost, "/api/v1/social/publish", nil)
	req.Header.Set("Authorization", "Bearer "+bundle.plaintext)
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s, want 403 for missing social.channels.read", resp.Code, resp.Body.String())
	}
}

func TestSocialServiceAssetRouteRejectsNonServiceBearer(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/asset", NewSocialServiceTokenAuthMiddleware(&config.Config{Runtime: config.RuntimeConfig{Social: config.SocialConfig{APIKey: "service-secret"}}}), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	for _, bearer := range []string{"", "wrong-token"} {
		req := httptest.NewRequest(http.MethodGet, "/asset", nil)
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp := httptest.NewRecorder()
		r.ServeHTTP(resp, req)
		if resp.Code != http.StatusUnauthorized {
			t.Fatalf("bearer=%q status=%d, want 401", bearer, resp.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/asset", nil)
	req.Header.Set("Authorization", "Bearer service-secret")
	req.Header.Set("Origin", "https://attacker.example")
	resp := httptest.NewRecorder()
	r.ServeHTTP(resp, req)
	if resp.Code != http.StatusForbidden {
		t.Fatalf("browser-origin status=%d, want 403", resp.Code)
	}
}

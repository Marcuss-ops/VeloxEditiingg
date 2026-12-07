package pipeline

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-server/internal/publishing"
	"velox-server/internal/socialclient"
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

func TestDirectDeliveryCanRetryRequiresLiveFailedStateAndRemoteMediaID(t *testing.T) {
	cases := []struct {
		name string
		item *directPublishDelivery
		want bool
	}{
		{"failed with saved video", &directPublishDelivery{SocialDeliveryID: "sdel-1", Status: "failed", RemoteMediaID: "yt-1"}, true},
		{"retry wait with saved video", &directPublishDelivery{SocialDeliveryID: "sdel-1", Status: "retry_wait", RemoteMediaID: "yt-1"}, true},
		{"unknown upload without video ID", &directPublishDelivery{SocialDeliveryID: "sdel-1", Status: "retry_wait"}, false},
		{"already processing", &directPublishDelivery{SocialDeliveryID: "sdel-1", Status: "processing", RemoteMediaID: "yt-1"}, false},
		{"missing delivery ID", &directPublishDelivery{Status: "failed", RemoteMediaID: "yt-1"}, false},
		{"nil delivery", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := directDeliveryCanRetry(tc.item); got != tc.want {
				t.Fatalf("directDeliveryCanRetry() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDirectPublicationPersistenceIsWorkspaceScopedAndIdempotent(t *testing.T) {
	bundle := newM2MBundle(t, m2mBundleOpts{clientID: "direct-publication-store-test", rps: 10, burst: 10})
	defer bundle.db.Close()
	publicationID := stableDirectPublicationID(5, "request-1")
	response := directPublishResponse{OK: true, PublicationID: publicationID, AssetID: "asset-a", Deliveries: []directPublishDelivery{{DestinationID: "dest-a", Status: "pending"}}}
	if err := bundle.h.persistDirectPublication(context.Background(), 5, "request-1", "hash-a", response); err != nil {
		t.Fatalf("persist direct publication: %v", err)
	}
	// An exact idempotency replay is accepted and retains the same operation.
	if err := bundle.h.persistDirectPublication(context.Background(), 5, "request-1", "hash-a", response); err != nil {
		t.Fatalf("persist idempotent replay: %v", err)
	}
	if err := bundle.h.persistDirectPublication(context.Background(), 5, "request-1", "hash-b", response); !errors.Is(err, errDirectPublicationConflict) {
		t.Fatalf("conflicting idempotency replay error = %v", err)
	}
	got, err := bundle.h.getDirectPublication(context.Background(), 5, publicationID)
	if err != nil || got == nil {
		t.Fatalf("get publication = %#v, %v", got, err)
	}
	if got.PublicationID != publicationID || got.AssetID != "asset-a" || len(got.Deliveries) != 1 {
		t.Fatalf("stored publication = %#v", got)
	}
	if otherWorkspace, err := bundle.h.getDirectPublication(context.Background(), 6, publicationID); err != nil || otherWorkspace != nil {
		t.Fatalf("cross-workspace lookup = %#v, %v; want not found", otherWorkspace, err)
	}
}

func TestIsDirectMP4MetadataAcceptsCanonicalISOBMFFName(t *testing.T) {
	if !isDirectMP4Metadata(&voiceoverassets.MediaMetadata{Container: "mov", DurationMs: 5000, VideoCodec: "h264"}) {
		t.Fatal("canonical ffprobe container name for MP4 was rejected")
	}
	if !isDirectMP4Metadata(&voiceoverassets.MediaMetadata{Container: "mp4", DurationMs: 5000, VideoCodec: "h264"}) {
		t.Fatal("MP4 container was rejected")
	}
	for _, meta := range []*voiceoverassets.MediaMetadata{
		{Container: "quicktime", DurationMs: 5000, VideoCodec: "h264"},
		{Container: "mov", DurationMs: 0, VideoCodec: "h264"},
		{Container: "mov", DurationMs: 5000},
		nil,
	} {
		if isDirectMP4Metadata(meta) {
			t.Fatalf("invalid MP4 metadata was accepted: %#v", meta)
		}
	}
}

func TestResolveDirectSocialTargetsUsesFreshUpstreamCatalog(t *testing.T) {
	catalog := &socialclient.PublishingTargetCatalogResponse{
		Valid: true,
		ResolvedTargets: []socialclient.PublishingTarget{{
			WorkspaceID: 5, PlatformAccountID: 123, Platform: "youtube",
			ChannelID: "UC123", ChannelName: "Test channel",
			ExternalDestinationID: "extdst_test123", Status: "active",
			Enabled: true, CanPost: true,
			Capabilities: socialclient.PublishingCapabilities{UploadVideo: true},
		}},
	}
	h := &Handlers{targetResolver: publishing.NewTargetResolver(publishingTargetCatalogClient{response: catalog}, nil)}
	got, err := h.resolveDirectSocialTargets(context.Background(), 5, []SubmitPublishingTarget{{
		WorkspaceID: 5, Type: "channel", Platform: "youtube",
		DestinationID: publishing.DestinationIDForExternal("extdst_test123"),
	}})
	if err != nil {
		t.Fatalf("resolveDirectSocialTargets: %v", err)
	}
	if len(got) != 1 || got[0].ExternalDestinationID != "extdst_test123" {
		t.Fatalf("resolved targets = %#v", got)
	}
}

func TestResolveDirectSocialTargetsRejectsAmbiguousNames(t *testing.T) {
	channel := socialclient.PublishingTarget{
		WorkspaceID: 5, PlatformAccountID: 123, Platform: "youtube",
		ChannelID: "UC123", ChannelName: "Duplicate", ExternalDestinationID: "extdst_a",
		Status: "active", Enabled: true, CanPost: true,
		Capabilities: socialclient.PublishingCapabilities{UploadVideo: true},
	}
	second := channel
	second.PlatformAccountID = 124
	second.ChannelID = "UC124"
	second.ExternalDestinationID = "extdst_b"
	h := &Handlers{targetResolver: publishing.NewTargetResolver(publishingTargetCatalogClient{response: &socialclient.PublishingTargetCatalogResponse{
		Valid: true, ResolvedTargets: []socialclient.PublishingTarget{channel, second},
	}}, nil)}
	_, err := h.resolveDirectSocialTargets(context.Background(), 5, []SubmitPublishingTarget{{
		WorkspaceID: 5, Type: "channel", Platform: "youtube", ChannelName: "Duplicate",
	}})
	if !errors.Is(err, publishing.ErrChannelNameAmbiguous) {
		t.Fatalf("error = %v, want ambiguous-channel error", err)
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

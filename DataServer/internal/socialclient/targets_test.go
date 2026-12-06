package socialclient

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListDestinationVideosUsesWorkspaceBoundServiceRoute(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/velox/destinations/extdst_1/videos" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if r.URL.Query().Get("workspace_id") != "12" || r.URL.Query().Get("page_token") != "next token" {
			t.Fatalf("query = %s", r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Fatalf("authorization = %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[{"id":"video1","privacy":"private","copyright":{"status":"clear"}}]}`))
	}))
	defer server.Close()
	response, err := New(Config{BaseURL: server.URL, APIKey: "test-token"}).ListDestinationVideos(t.Context(), 12, "extdst_1", "next token")
	if err != nil {
		t.Fatalf("ListDestinationVideos: %v", err)
	}
	if !json.Valid(response) || !bytes.Contains(response, []byte(`"status":"clear"`)) {
		t.Fatalf("unexpected response: %s", response)
	}
}

func TestListPublishingCatalog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/velox/destinations/resolve-target" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Fatalf("authorization = %q", got)
		}
		var body PublishingCatalogRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if body.WorkspaceID != 12 || body.Platform != "youtube" || body.Target.Type != "catalog" {
			t.Fatalf("request body = %#v", body)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(PublishingTargetCatalogResponse{
			Valid: true,
			ResolvedTargets: []PublishingTarget{{
				PlatformAccountID:     381,
				Platform:              "youtube",
				ChannelID:             "UCready",
				ChannelName:           "Ready",
				ExternalDestinationID: "extdst_ready",
				Status:                "active",
				Enabled:               true,
				CanPost:               true,
				Capabilities: PublishingCapabilities{
					UploadVideo:  true,
					SetThumbnail: true,
					Publish:      true,
					Schedule:     true,
				},
			}},
		})
	}))
	defer server.Close()

	client := New(Config{BaseURL: server.URL, APIKey: "test-token"})
	catalog, err := client.ListPublishingCatalog(t.Context(), 12, "youtube")
	if err != nil {
		t.Fatalf("ListPublishingCatalog returned error: %v", err)
	}
	if len(catalog.ResolvedTargets) != 1 || catalog.ResolvedTargets[0].ExternalDestinationID != "extdst_ready" {
		t.Fatalf("catalog = %#v", catalog)
	}
}

func TestListPublishingCatalogRequiresConfiguration(t *testing.T) {
	client := New(Config{})
	if _, err := client.ListPublishingCatalog(t.Context(), 12, "youtube"); err == nil {
		t.Fatal("expected not-configured error")
	}
}

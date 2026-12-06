package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/store"
)

func TestValidateIssueM2MWorkspaceScopedSocialChannelKey(t *testing.T) {
	cases := []struct {
		name    string
		request issueM2MKeyRequest
		wantErr bool
	}{
		{
			name: "workspace bound discovery key",
			request: issueM2MKeyRequest{
				ClientID: "social-workspace-42", WorkspaceID: 42,
				Scopes: []string{"jobs.submit", "social.channels.read"},
			},
		},
		{
			name: "discovery scope requires workspace",
			request: issueM2MKeyRequest{
				ClientID: "social-global", Scopes: []string{"social.channels.read"},
			},
			wantErr: true,
		},
		{
			name: "unknown scope rejected",
			request: issueM2MKeyRequest{
				ClientID: "social-unknown", WorkspaceID: 42, Scopes: []string{"social.channels.admin"},
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateIssueM2MKeyRequest(&tc.request)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateIssueM2MKeyRequest error=%v, wantErr=%t", err, tc.wantErr)
			}
		})
	}
}

func TestIssueM2MKeyWorkspaceBindingDoesNotRequireMasterWorkspaceCatalog(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "master.db"))
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var workspaceTableExists bool
	if err := db.DB().QueryRowContext(context.Background(), `
		SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces')
	`).Scan(&workspaceTableExists); err != nil {
		t.Fatalf("check workspace catalog fixture: %v", err)
	}
	if workspaceTableExists {
		t.Fatal("fixture unexpectedly owns a workspace catalog; this test pins the upstream-owned workspace model")
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/api/v1/admin/m2m/keys", IssueM2MKey(db))
	request := httptest.NewRequest(http.MethodPost, "/api/v1/admin/m2m/keys", strings.NewReader(`{
		"client_id":"creator-77-master-02",
		"workspace_id":5,
		"description":"PipelineGen direct channel publishing",
		"scopes":["jobs.submit","social.channels.read"]
	}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	r.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("issue key status=%d, want %d", response.Code, http.StatusCreated)
	}
	var issued issueM2MKeyResponse
	if err := json.Unmarshal(response.Body.Bytes(), &issued); err != nil {
		t.Fatalf("decode issued key response: %v", err)
	}
	if issued.ClientID != "creator-77-master-02" || issued.WorkspaceID != 5 || !issued.IsActive {
		t.Fatalf("issued key binding mismatch: client_id=%q workspace_id=%d active=%t", issued.ClientID, issued.WorkspaceID, issued.IsActive)
	}
	if len(issued.Scopes) != 2 || issued.Scopes[0] != "jobs.submit" || issued.Scopes[1] != "social.channels.read" {
		t.Fatalf("issued key scopes=%v", issued.Scopes)
	}
}

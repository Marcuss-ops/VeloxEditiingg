package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/config"
	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"
)

func TestJobArtifact_UsesSubmitScopeOwnershipAndResumableRanges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	defer db.Close()

	const (
		jobID       = "job-artifact-owner"
		ownerClient = "client-artifact-owner"
		otherClient = "client-artifact-other"
		body        = "0123456789abcdefghijklmnopqrstuvwxyz"
	)
	blobStore, err := store.NewFilesystemBlobStore(filepath.Join(t.TempDir(), "staging"), filepath.Join(t.TempDir(), "final"))
	if err != nil {
		t.Fatalf("filesystem blob store: %v", err)
	}
	digest := sha256.Sum256([]byte(body))
	sha := hex.EncodeToString(digest[:])
	storageKey := filepath.ToSlash(filepath.Join("artifacts", "sha256", sha[:2], sha+".mp4"))
	path := filepath.Join(blobStore.FinalDir(), filepath.FromSlash(storageKey))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create artifact directory: %v", err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}
	if _, err := db.Forwarding().InsertCreatorForwarding(context.Background(), &forwardingcontract.CreatorForwarding{
		ForwardingID:     "cf-job-artifact-owner",
		ExternalClientID: ownerClient,
		SourceProvider:   ExternalAPISourceProvider,
		SourceJobID:      "idem-job-artifact-owner",
		TargetExecutorID: JobSubmitTargetExecutorID,
		TargetJobID:      jobID,
		Status:           string(forwardingcontract.CFStatusForwarded),
	}); err != nil {
		t.Fatalf("insert owner forwarding: %v", err)
	}
	if err := db.InsertArtifact(&store.Artifact{
		ID: "artifact-job-artifact-owner", JobID: jobID, Type: "final_video",
		StorageProvider: "local", StorageKey: storageKey,
		LocalPath: filepath.Join(t.TempDir(), "stale-local-path.mp4"),
		SHA256:    sha, SizeBytes: int64(len(body)), MimeType: "video/mp4", Status: "READY",
	}); err != nil {
		t.Fatalf("insert artifact: %v", err)
	}
	// These newer sidecars exceed the old polling candidate cap. The public
	// output must still be the same artifact that the download endpoint serves.
	for i := 0; i < 60; i++ {
		if err := db.InsertArtifact(&store.Artifact{
			ID: fmt.Sprintf("sidecar-%02d", i), JobID: jobID, Type: "engine_progress_sidecar",
			Status: "READY", CreatedAt: fmt.Sprintf("2099-12-01T00:%02d:00Z", i),
		}); err != nil {
			t.Fatalf("insert sidecar %d: %v", i, err)
		}
	}

	ownerSecret := store.GenerateM2MSecret()
	otherSecret := store.GenerateM2MSecret()
	for _, key := range []store.M2MAPIKey{
		{ClientID: ownerClient, SecretHash: store.HashM2MSecret(ownerSecret), Scopes: []string{"jobs.submit"}, IsActive: true, RateLimitRPS: 100, RateLimitBurst: 100},
		{ClientID: otherClient, SecretHash: store.HashM2MSecret(otherSecret), Scopes: []string{"jobs.submit"}, IsActive: true, RateLimitRPS: 100, RateLimitBurst: 100},
	} {
		if err := db.InsertM2MAPIKey(context.Background(), key); err != nil {
			t.Fatalf("insert M2M key %s: %v", key.ClientID, err)
		}
	}

	cfg := &config.Config{}
	cfg.ControlPlane.RESTPublic = "https://master.example"
	h := &Handlers{cfg: cfg, store: db, artifactBlobStore: blobStore}
	r := gin.New()
	const adminSecret = "operator-artifact-read-secret"
	adminArtifactAuth := NewM2MOrAdminAuthMiddleware(&config.Config{}, db, newM2MRateLimiter(), adminSecret, func(c *gin.Context) { c.Next() })
	h.RegisterRoutes(r, func(c *gin.Context) { c.Next() }, NewM2MJwAuthMiddleware(&config.Config{}, db, newM2MRateLimiter()), adminArtifactAuth)
	request := func(method, clientSecret, rangeHeader string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/api/v1/jobs/"+jobID+"/artifact", nil)
		req.Header.Set("Authorization", "Bearer "+clientSecret)
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w
	}
	pollReq := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID, nil)
	pollReq.Header.Set("Authorization", "Bearer "+ownerSecret)
	pollResponse := httptest.NewRecorder()
	r.ServeHTTP(pollResponse, pollReq)
	if pollResponse.Code != http.StatusOK {
		t.Fatalf("poll status=%d body=%q, want 200", pollResponse.Code, pollResponse.Body.String())
	}
	var pollBody map[string]any
	if err := json.Unmarshal(pollResponse.Body.Bytes(), &pollBody); err != nil {
		t.Fatalf("decode poll response: %v", err)
	}
	if got := pollBody["sha256"]; got != sha {
		t.Fatalf("poll sha256=%v, want selected artifact digest %q", got, sha)
	}
	if got, want := pollBody["artifact_url"], "https://master.example/api/v1/jobs/"+jobID+"/artifact"; got != want {
		t.Fatalf("poll artifact_url=%v, want %q", got, want)
	}

	partial := request(http.MethodGet, ownerSecret, "bytes=5-11")
	if partial.Code != http.StatusPartialContent {
		t.Fatalf("owner range status=%d body=%q, want 206", partial.Code, partial.Body.String())
	}
	if partial.Body.String() != body[5:12] {
		t.Fatalf("range body=%q, want %q", partial.Body.String(), body[5:12])
	}
	if got, want := partial.Header().Get("Content-Range"), "bytes 5-11/36"; got != want {
		t.Fatalf("Content-Range=%q, want %q", got, want)
	}
	if got := partial.Header().Get("X-Content-SHA256"); got != sha {
		t.Fatalf("X-Content-SHA256=%q, want %q", got, sha)
	}
	if got, want := partial.Header().Get("ETag"), `"sha256-`+sha+`"`; got != want {
		t.Fatalf("ETag=%q, want %q", got, want)
	}
	if got := partial.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("Accept-Ranges=%q, want bytes", got)
	}
	full := request(http.MethodGet, ownerSecret, "")
	if full.Code != http.StatusOK {
		t.Fatalf("full artifact status=%d body=%q, want 200", full.Code, full.Body.String())
	}
	fullDigest := sha256.Sum256(full.Body.Bytes())
	if got := hex.EncodeToString(fullDigest[:]); got != full.Header().Get("X-Content-SHA256") {
		t.Fatalf("full artifact SHA-256=%q, response header=%q", got, full.Header().Get("X-Content-SHA256"))
	}

	matchingIfRange := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID+"/artifact", nil)
	matchingIfRange.Header.Set("Authorization", "Bearer "+ownerSecret)
	matchingIfRange.Header.Set("Range", "bytes=5-11")
	matchingIfRange.Header.Set("If-Range", `"sha256-`+sha+`"`)
	matchingResponse := httptest.NewRecorder()
	r.ServeHTTP(matchingResponse, matchingIfRange)
	if matchingResponse.Code != http.StatusPartialContent || matchingResponse.Body.String() != body[5:12] {
		t.Fatalf("matching If-Range response=%d/%q, want 206/%q", matchingResponse.Code, matchingResponse.Body.String(), body[5:12])
	}

	staleIfRange := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID+"/artifact", nil)
	staleIfRange.Header.Set("Authorization", "Bearer "+ownerSecret)
	staleIfRange.Header.Set("Range", "bytes=5-11")
	staleIfRange.Header.Set("If-Range", `"sha256-`+strings.Repeat("0", 64)+`"`)
	staleResponse := httptest.NewRecorder()
	r.ServeHTTP(staleResponse, staleIfRange)
	if staleResponse.Code != http.StatusOK || staleResponse.Body.String() != body {
		t.Fatalf("stale If-Range response=%d/%q, want full 200 response", staleResponse.Code, staleResponse.Body.String())
	}

	head := request(http.MethodHead, ownerSecret, "")
	if head.Code != http.StatusOK || head.Body.Len() != 0 {
		t.Fatalf("HEAD status/body=%d/%d, want 200/0", head.Code, head.Body.Len())
	}
	if got := head.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("HEAD Accept-Ranges=%q, want bytes", got)
	}
	if got, want := head.Header().Get("Content-Length"), "36"; got != want {
		t.Fatalf("HEAD Content-Length=%q, want %q", got, want)
	}
	adminHead := request(http.MethodHead, adminSecret, "")
	if adminHead.Code != http.StatusOK || adminHead.Body.Len() != 0 || adminHead.Header().Get("Accept-Ranges") != "bytes" {
		t.Fatalf("operator HEAD status/body/ranges=%d/%d/%q, want 200/0/bytes", adminHead.Code, adminHead.Body.Len(), adminHead.Header().Get("Accept-Ranges"))
	}
	adminRange := request(http.MethodGet, adminSecret, "bytes=0-0")
	if adminRange.Code != http.StatusPartialContent || adminRange.Body.String() != body[:1] || adminRange.Header().Get("Content-Range") != "bytes 0-0/36" {
		t.Fatalf("operator range status/body/content-range=%d/%q/%q, want 206/%q/bytes 0-0/36", adminRange.Code, adminRange.Body.String(), adminRange.Header().Get("Content-Range"), body[:1])
	}

	other := request(http.MethodGet, otherSecret, "")
	missing := httptest.NewRecorder()
	missingReq := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/unknown-job/artifact", nil)
	missingReq.Header.Set("Authorization", "Bearer "+ownerSecret)
	r.ServeHTTP(missing, missingReq)
	if other.Code != http.StatusNotFound || missing.Code != http.StatusNotFound || other.Body.String() != missing.Body.String() {
		t.Fatalf("cross-client/missing = %d/%d bodies %q/%q; want indistinguishable 404", other.Code, missing.Code, other.Body.String(), missing.Body.String())
	}
	if _, err := db.DB().ExecContext(context.Background(), `UPDATE artifacts SET sha256='' WHERE id=?`, "artifact-job-artifact-owner"); err != nil {
		t.Fatalf("clear artifact digest: %v", err)
	}
	unverified := request(http.MethodGet, ownerSecret, "")
	if unverified.Code != http.StatusConflict || !strings.Contains(unverified.Body.String(), "artifact_digest_unavailable") || strings.Contains(unverified.Body.String(), body) {
		t.Fatalf("missing digest response=%d/%q, want 409 without artifact bytes", unverified.Code, unverified.Body.String())
	}
}

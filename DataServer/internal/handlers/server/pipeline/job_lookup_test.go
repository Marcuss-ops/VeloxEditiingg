package pipeline

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"velox-server/internal/config"
	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"

	"github.com/gin-gonic/gin"
)

// TestLookupSubmittedJob_ByIdempotencyKeyAndCorrelation pins SG-46: a
// producer reconciles a lost PREPARE response by its stable idempotency
// key (or payload correlation_id) BEFORE any retry submits again. Unknown
// keys and cross-client keys are indistinguishable JSON 404s — never a
// bare route-missing page.
func TestLookupSubmittedJob_ByIdempotencyKeyAndCorrelation(t *testing.T) {
	db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
	if err != nil {
		t.Fatalf("sqlite store: %v", err)
	}
	ctx := context.Background()
	const (
		jobID     = "job-lookup-1"
		client    = "client-lookup"
		idemKey   = "villa-milano-v23-final-video-20261220"
		corrID    = "corr-lookup-1"
		pendingID = "idem-pending-1"
	)
	seed := func(fwdID, sourceJobID, targetJobID, payload string) {
		t.Helper()
		if _, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
			ForwardingID:     fwdID,
			ExternalClientID: client,
			SourceProvider:   ExternalAPISourceProvider,
			SourceJobID:      sourceJobID,
			TargetExecutorID: JobSubmitTargetExecutorID,
			TargetJobID:      targetJobID,
			PayloadJSON:      payload,
			Status:           string(forwardingcontract.CFStatusForwarded),
		}); err != nil {
			t.Fatalf("seed forwarding %s: %v", fwdID, err)
		}
	}
	seed("cf-lookup-1", idemKey, jobID, `{"correlation_id":"`+corrID+`"}`)
	seed("cf-lookup-pending", pendingID, "", "")

	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx,
		`INSERT INTO jobs (job_id, status, revision, max_retries, created_at, started_at, completed_at, updated_at, migrated_at)
		 VALUES (?, 'RUNNING', 0, 3, ?, ?, ?, ?, ?)`, jobID, now, now, now, now, now); err != nil {
		t.Fatalf("seed job: %v", err)
	}

	h := &Handlers{store: db, cfg: &config.Config{}}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	authed := func(c *gin.Context) { c.Set(m2mCtxKeyClientID, c.GetHeader("X-Test-M2M-Client")) }
	r.GET("/api/v1/jobs", authed, h.LookupSubmittedJob())
	r.GET("/api/v1/jobs/by-idempotency-key/:key", authed, h.LookupSubmittedJob())
	r.GET("/api/v1/jobs/by-correlation/:correlation_id", authed, h.LookupSubmittedJob())

	get := func(clientID, path string) (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Test-M2M-Client", clientID)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode %s (client %s): status=%d body=%q: %v", path, clientID, w.Code, w.Body.String(), err)
		}
		return w.Code, body
	}

	// By idempotency key (the M2M source_job_id): owner resolves the job.
	code, body := get(client, "/api/v1/jobs/by-idempotency-key/"+idemKey)
	if code != http.StatusOK || body["ok"] != true || body["job_id"] != jobID {
		t.Fatalf("by-idempotency-key owner = %d %+v, want 200 job_id=%s", code, body, jobID)
	}
	// By payload correlation_id, both route shapes.
	for _, path := range []string{"/api/v1/jobs/by-correlation/" + corrID, "/api/v1/jobs?correlation_id=" + corrID, "/api/v1/jobs?idempotency_key=" + idemKey} {
		code, body = get(client, path)
		if code != http.StatusOK || body["job_id"] != jobID {
			t.Fatalf("lookup %s = %d %+v, want 200 job_id=%s", path, code, body, jobID)
		}
	}
	// Unknown key and cross-client key: same indistinguishable JSON 404.
	for _, tc := range []struct{ client, path string }{
		{client, "/api/v1/jobs/by-idempotency-key/does-not-exist"},
		{"other-client", "/api/v1/jobs/by-idempotency-key/" + idemKey},
		{"", "/api/v1/jobs/by-idempotency-key/" + idemKey},
	} {
		code, body = get(tc.client, tc.path)
		if code != http.StatusNotFound || body["error"] != "job_not_found" {
			t.Fatalf("lookup %s client=%q = %d %+v, want 404 job_not_found", tc.path, tc.client, code, body)
		}
	}
	// Forwarding recorded but job not materialized: found-pending, so the
	// caller polls instead of submitting a second PREPARE.
	code, body = get(client, "/api/v1/jobs/by-idempotency-key/"+pendingID)
	if code != http.StatusOK || body["found"] != true || body["job_id"] != "" {
		t.Fatalf("pending forwarding lookup = %d %+v, want 200 found with empty job_id", code, body)
	}
	// Bare collection without a key: JSON 400, not a route-missing page.
	code, body = get(client, "/api/v1/jobs")
	if code != http.StatusBadRequest || body["error"] != "lookup_key_required" {
		t.Fatalf("bare lookup = %d %+v, want 400 lookup_key_required", code, body)
	}
}

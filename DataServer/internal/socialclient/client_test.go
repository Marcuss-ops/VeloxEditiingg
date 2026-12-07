// Package socialclient / client_test.go
//
// Unit tests for the typed Velox-side boundary against the social_repo.
// These tests pin the wire contract: status → sentinel mapping, the
// shape of accepted/rejected DeliverArtifactResponse, and the
// idempotency-key guarantee that backs the runner's retry policy.
//
// The provider-level scenarios (NOT the client unit tests) live in
// internal/deliveries/providers/social_gateway_test.go and cover the
// six delivery-runner contract scenarios.
package socialclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ─────────────────────────────────────────────────────────────────────
// Construction
// ─────────────────────────────────────────────────────────────────────

func TestNew_DefaultsTimeout(t *testing.T) {
	c := New(Config{})
	if c == nil {
		t.Fatal("New returned nil")
	}
	if c.client.Timeout == 0 {
		t.Fatal("New with empty Config should set a default 30s timeout")
	}
}

// ─────────────────────────────────────────────────────────────────────
// Happy path
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_HappyPath(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("want Content-Type=application/json, got %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"social_delivery_id":"returned-id","status":"accepted"}`))
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL, APIKey: "tok"})
	got, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{
		ContractVersion:       ContractVersionDelivery,
		ExternalDeliveryID:    "ext-1",
		IdempotencyKey:        "idem-1",
		ExternalDestinationID: "external_dest_happy_test",
		Artifact:              ArtifactPayload{ArtifactID: "art-1", SHA256: "sh", SizeBytes: 10, MimeType: "video/mp4"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.SocialDeliveryID != "returned-id" {
		t.Fatalf("want SocialDeliveryID=returned-id, got %q", got.SocialDeliveryID)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Contract version
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_RejectsObsoleteContractVersions(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	for _, version := range []string{"", "velox-instaedit.v1", "velox.job.v1", "velox.delivery.v0", "unknown"} {
		t.Run(version, func(t *testing.T) {
			c := New(Config{BaseURL: server.URL})
			_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: version})
			if !errors.Is(err, ErrPermanent) {
				t.Fatalf("contract_version=%q: want ErrPermanent, got %v", version, err)
			}
		})
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("obsolete contract requests reached the server: %d", got)
	}
}

func TestDeliverArtifactRequest_ValidateAcceptsOnlyCanonicalVersion(t *testing.T) {
	if err := (DeliverArtifactRequest{ContractVersion: ContractVersionDelivery}).Validate(); err != nil {
		t.Fatalf("canonical contract rejected: %v", err)
	}
	for _, version := range []string{"", "velox-instaedit.v1", "velox.job.v1"} {
		if err := (DeliverArtifactRequest{ContractVersion: version}).Validate(); err == nil {
			t.Fatalf("contract_version=%q unexpectedly accepted", version)
		}
	}
}

// ─────────────────────────────────────────────────────────────────────
// Not configured (empty BaseURL)
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_NotConfigured(t *testing.T) {
	c := New(Config{BaseURL: ""})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("want ErrNotConfigured, got %v", err)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Status mapping: HTTP 401/403 → ErrAuth
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_AuthError(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "denied", code)
			}))
			defer server.Close()
			c := New(Config{BaseURL: server.URL})
			_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
			if !errors.Is(err, ErrAuth) {
				t.Fatalf("HTTP %d: want ErrAuth, got %v", code, err)
			}
		})
	}
}

// ─────────────────────────────────────────────────────────────────────
// Status mapping: HTTP 429 → ErrRateLimit
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_RateLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "slow down", http.StatusTooManyRequests)
	}))
	defer server.Close()
	c := New(Config{BaseURL: server.URL})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if !errors.Is(err, ErrRateLimit) {
		t.Fatalf("want ErrRateLimit, got %v", err)
	}
}

func TestClient_DeliverArtifact_RateLimitPreservesRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "17")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	}))
	defer server.Close()
	c := New(Config{BaseURL: server.URL})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if !errors.Is(err, ErrRateLimit) {
		t.Fatalf("want ErrRateLimit, got %v", err)
	}
	var rateLimitErr *RateLimitError
	if !errors.As(err, &rateLimitErr) {
		t.Fatalf("want RateLimitError metadata, got %T (%v)", err, err)
	}
	remaining := time.Until(rateLimitErr.RetryAfter)
	if remaining < 16*time.Second || remaining > 18*time.Second {
		t.Fatalf("Retry-After remaining=%s, want about 17s", remaining)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Status mapping: HTTP 5xx → ErrTransient
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_Transient(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "downstream", code)
			}))
			defer server.Close()
			c := New(Config{BaseURL: server.URL})
			_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
			if !errors.Is(err, ErrTransient) {
				t.Fatalf("HTTP %d: want ErrTransient, got %v", code, err)
			}
		})
	}
}

// ─────────────────────────────────────────────────────────────────────
// Status mapping: 4xx (other than auth/ratelimit) → ErrPermanent
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_Permanent4xx(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusNotFound, http.StatusConflict} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "bad", code)
			}))
			defer server.Close()
			c := New(Config{BaseURL: server.URL})
			_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
			if !errors.Is(err, ErrPermanent) {
				t.Fatalf("HTTP %d: want ErrPermanent, got %v", code, err)
			}
		})
	}
}

// ─────────────────────────────────────────────────────────────────────
// Permanent: 2xx without social_delivery_id → ErrPermanent
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_MissingSocialDeliveryID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer server.Close()
	c := New(Config{BaseURL: server.URL})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent for 2xx missing social_delivery_id, got %v", err)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Network error → ErrTransient
// Reflects the production "social_repo unreachable" case at the
// boundary owned by this package (the provider tests cover the same
// path at the deliveries.Provider boundary).
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_NetworkError(t *testing.T) {
	// Bind a listener and immediately close it — every dial returns
	// ECONNREFUSED, the realistic shape of a 503-side social_repo.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	dead := "http://" + ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	c := New(Config{BaseURL: dead, Timeout: 200 * time.Millisecond})
	_, err = c.DeliverArtifact(context.Background(), DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("want ErrTransient on network error, got %v", err)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Idempotency key: same key on two requests is preserved verbatim.
// The runner's retry path relies on this: the social_repo dedupes
// server-side based on the idempotency_key we forward.
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_IdempotencyKeyStable(t *testing.T) {
	var (
		count atomic.Int32
		keys  []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		body, _ := io.ReadAll(r.Body)
		// crude JSON sniff; ok for this test
		if i := bytes.Index(body, []byte(`"idempotency_key":"`)); i >= 0 {
			rest := body[i+len(`"idempotency_key":"`):]
			j := bytes.IndexByte(rest, '"')
			if j >= 0 {
				keys = append(keys, string(rest[:j]))
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"social_delivery_id":"idempotent","status":"accepted"}`))
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL})
	const key = "stable-key"
	for i := 0; i < 3; i++ {
		_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{
			ContractVersion:    ContractVersionDelivery,
			ExternalDeliveryID: "ext",
			IdempotencyKey:     key,
		})
		if err != nil {
			t.Fatalf("attempt %d: unexpected error: %v", i, err)
		}
	}
	if got := count.Load(); got != 3 {
		t.Fatalf("want 3 POSTs received, got %d", got)
	}
	for i, k := range keys {
		if k != key {
			t.Fatalf("attempt %d: want idempotency_key=%q, got %q", i, key, k)
		}
	}
}

// ─────────────────────────────────────────────────────────────────────
// Propagation of context cancellation: caller-cancelled ctx is
// surfaced via ErrTransient so the runner can classify correctly.
// ─────────────────────────────────────────────────────────────────────

func TestClient_DeliverArtifact_ContextCancelled(t *testing.T) {
	// Slow handler that sleeps past the ctx deadline.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			return
		}
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL, Timeout: 5 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := c.DeliverArtifact(ctx, DeliverArtifactRequest{ContractVersion: ContractVersionDelivery})
	if err == nil {
		t.Fatal("want error on ctx cancel, got nil")
	}
	// Errors from a cancelled ctx are surfaced as ErrTransient so the
	// runner can retry. The exact err.Error() wording is platform
	// dependent, so we only check the sentinel wrap.
	if !errors.Is(err, ErrTransient) && !strings.Contains(strings.ToLower(err.Error()), "context") {
		t.Fatalf("want ErrTransient or context error, got %v", err)
	}
}

// ─────────────────────────────────────────────────────────────────────
// URL helpers: empty CallbackBaseURL → empty derived URL
// ─────────────────────────────────────────────────────────────────────

func TestClient_DerivedURLs_EmptyCallback(t *testing.T) {
	c := New(Config{BaseURL: "http://unused"})
	if got := c.ArtifactDownloadURL("art-1"); got != "" {
		t.Fatalf("want empty ArtifactDownloadURL when CallbackBaseURL is unset, got %q", got)
	}
	if got := c.DirectAssetDownloadURL("asset-1"); got != "" {
		t.Fatalf("want empty DirectAssetDownloadURL when CallbackBaseURL is unset, got %q", got)
	}
	if got := c.CallbackURL("delivery-1"); got != "" {
		t.Fatalf("want empty CallbackURL when CallbackBaseURL is unset, got %q", got)
	}
}

func TestClient_DirectAssetDownloadURL(t *testing.T) {
	c := New(Config{BaseURL: "http://social.example", CallbackBaseURL: "https://master.example/"})
	if got, want := c.DirectAssetDownloadURL("asset-id"), "https://master.example/api/internal/assets/asset-id/download"; got != want {
		t.Fatalf("DirectAssetDownloadURL() = %q, want %q", got, want)
	}
}

func TestClient_DeliverArtifactBatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/velox/deliveries/batch" {
			t.Errorf("path=%q, want batch delivery route", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer service-token" {
			t.Errorf("authorization=%q, want configured service token", got)
		}
		var request DeliverArtifactBatchRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode batch request: %v", err)
		}
		if len(request.Deliveries) != 2 || request.Deliveries[0].Metadata["privacy_status"] != "private" {
			t.Errorf("batch request did not preserve private deliveries: %+v", request)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"accepted_count":2,"failed_count":0,"deliveries":[{"external_delivery_id":"d1","social_delivery_id":"s1","status":"accepted"},{"external_delivery_id":"d2","social_delivery_id":"s2","status":"accepted"}]}`)
	}))
	defer server.Close()
	client := New(Config{BaseURL: server.URL, APIKey: "service-token"})
	request := DeliverArtifactBatchRequest{Deliveries: []DeliverArtifactRequest{
		{ContractVersion: ContractVersionDelivery, ExternalDeliveryID: "d1", IdempotencyKey: "i1", ExternalDestinationID: "x1", Metadata: map[string]any{"privacy_status": "private"}},
		{ContractVersion: ContractVersionDelivery, ExternalDeliveryID: "d2", IdempotencyKey: "i2", ExternalDestinationID: "x2", Metadata: map[string]any{"privacy_status": "private"}},
	}}
	response, err := client.DeliverArtifactBatch(context.Background(), request)
	if err != nil {
		t.Fatalf("DeliverArtifactBatch: %v", err)
	}
	if response.AcceptedCount != 2 || response.FailedCount != 0 || len(response.Deliveries) != 2 || response.Deliveries[1].SocialDeliveryID != "s2" {
		t.Fatalf("batch response=%+v", response)
	}
}

func TestClient_DeliverArtifactBatchRejectsMismatchedResponseOrder(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted_count":2,"failed_count":0,"deliveries":[{"external_delivery_id":"second","social_delivery_id":"s2","status":"accepted"},{"external_delivery_id":"first","social_delivery_id":"s1","status":"accepted"}]}`))
	}))
	defer server.Close()

	client := New(Config{BaseURL: server.URL})
	_, err := client.DeliverArtifactBatch(context.Background(), DeliverArtifactBatchRequest{Deliveries: []DeliverArtifactRequest{
		{ExternalDeliveryID: "first", IdempotencyKey: "i1", ExternalDestinationID: "d1", Artifact: ArtifactPayload{ArtifactID: "a1", SHA256: strings.Repeat("a", 64), SizeBytes: 1, MimeType: "video/mp4", DownloadURL: "https://example.test/a1"}},
		{ExternalDeliveryID: "second", IdempotencyKey: "i2", ExternalDestinationID: "d2", Artifact: ArtifactPayload{ArtifactID: "a2", SHA256: strings.Repeat("b", 64), SizeBytes: 1, MimeType: "video/mp4", DownloadURL: "https://example.test/a2"}},
	}})
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("DeliverArtifactBatch error = %v, want permanent identity/order error", err)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Wire-shape assertions for DeliverArtifactRequest.
//
// Residuo 3 of the YouTube→Social closure: the request DTO carries
// only the opaque-mode fields. These tests pin the wire JSON at the
// top-level keys; legacy keys (platform / account_id / channel_id)
// are NOT allowed at the top level even when an operator's metadata
// blob legitimately contains them (the metadata blob is opaque
// pass-through, NOT the legacy top-level routing plumbing).
// ─────────────────────────────────────────────────────────────────────

// TestClient_DeliverArtifact_WireShape_Minimal pins the wire JSON for
// a minimal DeliverArtifactRequest: must contain external_delivery_id,
// idempotency_key, social_destination_id, artifact + nothing else at
// the top level (no metadata, no publish_at, no callback_url).
func TestClient_DeliverArtifact_WireShape_Minimal(t *testing.T) {
	bodyCh := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodyCh <- raw
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"social_delivery_id":"x","status":"accepted"}`))
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{
		ContractVersion:       ContractVersionDelivery,
		ExternalDeliveryID:    "delivery_wm_min",
		IdempotencyKey:        "idem_wm_min",
		ExternalDestinationID: "external_dest_wm_min",
		Artifact:              ArtifactPayload{ArtifactID: "art_wm_min", SHA256: "sh", SizeBytes: 10, MimeType: "video/mp4"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var body []byte
	select {
	case body = <-bodyCh:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for wire body")
	}

	var top map[string]any
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("unmarshal wire JSON: %v\nbody=%s", err, body)
	}

	required := []string{
		"external_delivery_id", "idempotency_key", "external_destination_id", "artifact",
	}
	for _, k := range required {
		if _, ok := top[k]; !ok {
			t.Errorf("wire JSON must contain top-level key %q; got=%v body=%s", k, top, body)
		}
	}

	optional := []string{"metadata", "publish_at", "callback_url"}
	for _, k := range optional {
		if _, ok := top[k]; ok {
			t.Errorf("wire JSON must NOT contain optional key %q on minimal request; top=%v", k, top)
		}
	}
}

// TestClient_DeliverArtifact_WireShape_Full pins the wire JSON for a
// fully populated DeliverArtifactRequest: must contain all 7 wire keys
// at the top level.
func TestClient_DeliverArtifact_WireShape_Full(t *testing.T) {
	bodyCh := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodyCh <- raw
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"social_delivery_id":"x","status":"accepted"}`))
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL})
	_, err := c.DeliverArtifact(context.Background(), DeliverArtifactRequest{
		ContractVersion:       ContractVersionDelivery,
		ExternalDeliveryID:    "delivery_wm_full",
		IdempotencyKey:        "idem_wm_full",
		ExternalDestinationID: "external_dest_wm_full",
		Artifact:              ArtifactPayload{ArtifactID: "art_wm_full", SHA256: "sh", SizeBytes: 10, MimeType: "video/mp4"},
		Metadata:              map[string]any{"title": "hello"},
		PublishAt:             "2026-07-20T12:00:00Z",
		CallbackURL:           "https://velox/cb",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var body []byte
	select {
	case body = <-bodyCh:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for wire body")
	}

	var top map[string]any
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("unmarshal wire JSON: %v\nbody=%s", err, body)
	}

	allKeys := []string{
		"external_delivery_id", "idempotency_key", "external_destination_id",
		"artifact", "metadata", "publish_at", "callback_url",
	}
	for _, k := range allKeys {
		if _, ok := top[k]; !ok {
			t.Errorf("wire JSON must contain top-level key %q on full request; got=%v body=%s", k, top, body)
		}
	}
}

// TestClient_DeliverArtifact_WireShape_LegacyKeysNeverPresent pins
// the regression invariant: top-level wire JSON keys may NEVER
// include platform, account_id, or channel_id even if an operator's
// metadata blob legitimately contains those sub-keys. Metadata is
// opaque pass-through, NOT the legacy top-level routing plumbing.
func TestClient_DeliverArtifact_WireShape_LegacyKeysNeverPresent(t *testing.T) {
	bodyCh := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodyCh <- raw
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"social_delivery_id":"x","status":"accepted"}`))
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL})
	_, _ = c.DeliverArtifact(context.Background(), DeliverArtifactRequest{
		ContractVersion:       ContractVersionDelivery,
		ExternalDeliveryID:    "ext",
		IdempotencyKey:        "idem",
		ExternalDestinationID: "external",
		Artifact:              ArtifactPayload{ArtifactID: "a", SHA256: "s", SizeBytes: 0, MimeType: ""},
		// Metadata CAN contain platform-shaped sub-keys — they're
		// opaque pass-through. The test verifies these do NOT leak
		// into the top-level wire JSON.
		Metadata: map[string]any{
			"title":      "hello",
			"platform":   "youtube",
			"account_id": "acc_42",
			"channel_id": "UC_42",
		},
	})

	var body []byte
	select {
	case body = <-bodyCh:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for wire body")
	}

	var top map[string]any
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatalf("unmarshal wire JSON: %v\nbody=%s", err, body)
	}

	legacyKeys := []string{"platform", "account_id", "channel_id"}
	for _, k := range legacyKeys {
		if _, ok := top[k]; ok {
			t.Errorf("wire JSON TOP-LEVEL must NOT contain legacy key %q (metadata may contain it); top=%v body=%s", k, top, body)
		}
	}
}

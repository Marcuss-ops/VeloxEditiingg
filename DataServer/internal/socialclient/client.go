package socialclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"velox-server/internal/credentials"
)

// Client is the typed Velox-side boundary against the social_repo.
// Construct it via New(cfg). One Client is safe for concurrent use by
// multiple DeliveryRunner goroutines; the underlying *http.Client is
// goroutine-safe per Go stdlib docs.
type Client struct {
	cfg    Config
	client *http.Client
}

// DeliveryStatusResponse is the canonical reconciliation view returned by
// GET /api/v1/velox/deliveries/{id}. It deliberately has no v0 aliases:
// delivery_id, publish_status, thumbnail_status and remote_media_id
// are the only delivery identity/state/media fields consumed by Velox.
type DeliveryStatusResponse struct {
	DeliveryID       string `json:"delivery_id"`
	PublishStatus    string `json:"publish_status"`
	ThumbnailStatus  string `json:"thumbnail_status"`
	RemoteMediaID    string `json:"remote_media_id"`
	RequestedPrivacy string `json:"requested_privacy"`
	EffectivePrivacy string `json:"effective_privacy"`
	PrivacyCheckedAt string `json:"privacy_checked_at"`
	LastErrorCode    string `json:"last_error_code"`
	LastErrorMessage string `json:"last_error_message"`
}

type RetryDeliveryResponse struct {
	DeliveryID    string `json:"delivery_id"`
	PublishStatus string `json:"publish_status"`
	Status        string `json:"status"`
}

// New builds a Client from a validated Config. If the Config has
// BaseURL == "", New still returns a non-nil Client so the caller can
// decide what to do at DeliverArtifact time (typically: return
// ErrNotConfigured). The empty-BaseURL semantic is the dev/off switch
// the bootstrap can use without nil-pointer guards.
func New(cfg Config) *Client {
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 30 * 1_000_000_000 // 30s in ns; time.Duration units
	}
	return &Client{
		cfg:    cfg,
		client: &http.Client{Timeout: timeout},
	}
}

// BaseURL exposes the configured endpoint (used by callers that need
// to log the destination of an outbound publish).
func (c *Client) BaseURL() string {
	if c == nil {
		return ""
	}
	return c.cfg.BaseURL
}

// endpoint joins a path to the configured BaseURL, normalizing any
// trailing slash so callers do not need to know whether BaseURL ends
// in "/" or not. It is the single place where Social API URLs are
// built; all outbound requests methods must use it.
func (c *Client) endpoint(path string) string {
	return strings.TrimRight(c.cfg.BaseURL, "/") + path
}

// DeliverArtifact POSTs the DeliverArtifactRequest to the social_repo
// and parses the response. Single-attempt: the caller (typically the
// deliveries.DeliveryRunner) handles retry via the runner's
// BackoffSchedule. Honors ctx cancellation between request building
// and the HTTP Do call.
//
// Mapping of upstream status codes:
//
//	200/2xx                   → returns (DeliverArtifactResponse, nil)
//	401, 403                  → ErrAuth
//	429                       → ErrRateLimit (with Retry-After when valid)
//	5xx                       → ErrUpstreamTransient
//	other 4xx                 → ErrUpstreamPermanent
//	network/timeout/cancelled → ErrUpstreamTransient
//	missing social_delivery_id → ErrUpstreamPermanent
func (c *Client) DeliverArtifact(ctx context.Context, req DeliverArtifactRequest) (*DeliverArtifactResponse, error) {
	return c.deliverArtifact(ctx, req, c.cfg.APIKey)
}

// DeliverArtifactBatch submits several idempotent deliveries through one
// service request. InstaEdit persists each item independently and reports
// partial acceptance so callers can retry safely with the same keys.
func (c *Client) DeliverArtifactBatch(ctx context.Context, req DeliverArtifactBatchRequest) (*DeliverArtifactBatchResponse, error) {
	if c == nil || c.cfg.BaseURL == "" {
		return nil, ErrNotConfigured
	}
	if len(req.Deliveries) == 0 {
		return nil, fmt.Errorf("%w: empty delivery batch", ErrPermanent)
	}
	for i := range req.Deliveries {
		if err := req.Deliveries[i].Validate(); err != nil {
			return nil, fmt.Errorf("%w: delivery %d: %w", ErrPermanent, i, err)
		}
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal batch request: %w", ErrPermanent, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint("/api/v1/velox/deliveries/batch"), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: build batch request: %w", ErrTransient, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("%w: social api batch request failed: %w", ErrTransient, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, classifyStatusError(resp.StatusCode, credentials.JSON(string(bytes.TrimSpace(respBody))), resp.Header.Get("Retry-After"))
	}
	var out DeliverArtifactBatchResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%w: decode batch response: %w", ErrTransient, err)
	}
	if len(out.Deliveries) != len(req.Deliveries) {
		return nil, fmt.Errorf("%w: batch response item count mismatch: got %d want %d", ErrPermanent, len(out.Deliveries), len(req.Deliveries))
	}
	for i, item := range out.Deliveries {
		if item.ExternalDeliveryID != req.Deliveries[i].ExternalDeliveryID {
			return nil, fmt.Errorf("%w: batch response order/identity mismatch at index %d: got %q want %q", ErrPermanent, i, item.ExternalDeliveryID, req.Deliveries[i].ExternalDeliveryID)
		}
	}
	return &out, nil
}

// DeliverArtifactWithAccessToken sends one request with the short-lived
// access token supplied by the central credential vault.
func (c *Client) DeliverArtifactWithAccessToken(ctx context.Context, req DeliverArtifactRequest, accessToken string) (*DeliverArtifactResponse, error) {
	return c.deliverArtifact(ctx, req, strings.TrimSpace(accessToken))
}

// GetDelivery is the reconciliation read path. It is intentionally
// separate from DeliverArtifact so a lost callback never causes another
// upload or changes the idempotency key.
func (c *Client) GetDelivery(ctx context.Context, deliveryID string) (*DeliveryStatusResponse, error) {
	if c == nil || c.cfg.BaseURL == "" || strings.TrimSpace(deliveryID) == "" {
		return nil, ErrNotConfigured
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint("/api/v1/velox/deliveries/"+url.PathEscape(deliveryID)), nil)
	if err != nil {
		return nil, fmt.Errorf("%w: build reconciliation request: %w", ErrTransient, err)
	}
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: reconciliation request failed: %w", ErrTransient, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, classifyStatusError(resp.StatusCode, credentials.JSON(string(bytes.TrimSpace(body))), resp.Header.Get("Retry-After"))
	}
	var out DeliveryStatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%w: decode reconciliation response: %w", ErrTransient, err)
	}
	if out.DeliveryID == "" {
		return nil, fmt.Errorf("%w: response missing delivery_id", ErrPermanent)
	}
	return &out, nil
}

// RetryDelivery asks InstaEdit to resume a failed publish phase. InstaEdit
// accepts this only when it has a saved platform_media_id, which prevents a
// retry from repeating the video upload.
func (c *Client) RetryDelivery(ctx context.Context, deliveryID string) (*RetryDeliveryResponse, error) {
	if c == nil || c.cfg.BaseURL == "" || strings.TrimSpace(deliveryID) == "" {
		return nil, ErrNotConfigured
	}
	endpoint := c.endpoint("/api/v1/velox/deliveries/" + url.PathEscape(deliveryID) + "/retry")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: build retry request: %w", ErrTransient, err)
	}
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: retry request failed: %w", ErrTransient, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, classifyStatusError(resp.StatusCode, credentials.JSON(string(bytes.TrimSpace(body))), resp.Header.Get("Retry-After"))
	}
	var out RetryDeliveryResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%w: decode retry response: %w", ErrTransient, err)
	}
	if out.DeliveryID != deliveryID {
		return nil, fmt.Errorf("%w: retry response delivery id mismatch", ErrPermanent)
	}
	return &out, nil
}

func (c *Client) deliverArtifact(ctx context.Context, req DeliverArtifactRequest, bearerToken string) (*DeliverArtifactResponse, error) {
	if c == nil {
		return nil, ErrNotConfigured
	}
	if c.cfg.BaseURL == "" {
		return nil, ErrNotConfigured
	}
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPermanent, err)
	}

	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal request: %w", ErrPermanent, err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint("/api/v1/velox/deliveries"), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: build request: %w", ErrTransient, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if bearerToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+bearerToken)
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("%w: social api request failed: %w", ErrTransient, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, classifyStatusError(resp.StatusCode, credentials.JSON(string(bytes.TrimSpace(respBody))), resp.Header.Get("Retry-After"))
	}

	var out DeliverArtifactResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%w: decode response: %w", ErrTransient, err)
	}
	if out.SocialDeliveryID == "" {
		return nil, fmt.Errorf("%w: response missing social_delivery_id", ErrPermanent)
	}
	return &out, nil
}

// ArtifactDownloadURL builds the canonical Velox-side artifact
// download URL given an artifact ID. Returns empty string when
// CallbackBaseURL is unset (the caller must omit DownloadURL from the
// request in that case so the social_repo knows to download via its
// own alternative).
func (c *Client) ArtifactDownloadURL(artifactID string) string {
	if c == nil || c.cfg.CallbackBaseURL == "" || artifactID == "" {
		return ""
	}
	return c.cfg.CallbackBaseURL + "/api/internal/artifacts/" + artifactID + "/download"
}

// DirectAssetDownloadURL builds the service-authenticated URL used by an
// InstaEdit delivery to download a creator-uploaded, already-final MP4.
// Direct uploads live in the canonical asset registry rather than the
// renderer artifact table, so they use the sibling asset download route.
func (c *Client) DirectAssetDownloadURL(assetID string) string {
	if c == nil || c.cfg.CallbackBaseURL == "" || assetID == "" {
		return ""
	}
	return strings.TrimRight(c.cfg.CallbackBaseURL, "/") + "/api/internal/assets/" + url.PathEscape(assetID) + "/download"
}

// CallbackURL builds the post-publish callback URL. Returns empty when
// CallbackBaseURL is unset.
func (c *Client) CallbackURL(deliveryID string) string {
	if c == nil || c.cfg.CallbackBaseURL == "" || deliveryID == "" {
		return ""
	}
	// The callback is a control-plane event stream, not a per-delivery
	// browser/webhook URL. Velox owns deduplication and ordering by the
	// event_id + sequence carried in the signed body.
	return strings.TrimRight(c.cfg.CallbackBaseURL, "/") + "/internal/v1/instaedit/delivery-events"
}

// ValidateDestination pre-flights a social destination against the
// social_repo's service-authenticated `POST /api/v1/velox/destinations/:id/validate` endpoint.
// Used by the enqueue-layer validator (jobs/enqueue/delivery_plan_validator.go)
// to delegate destination validation to the social_repo before Velox
// commits a Job + delivery_plan row. Single-attempt; the caller is
// responsible for any soft-fail continuation policy.
//
// Mapping of upstream status codes mirrors DeliverArtifact:
//
//	200/2xx                   → returns (nil)
//	401, 403                  → ErrAuth
//	429                       → ErrRateLimit
//	5xx                       → ErrTransient
//	other 4xx                 → ErrPermanent
//	network/timeout/cancelled → ErrTransient
//	missing BaseURL           → ErrNotConfigured
//	nil receiver              → ErrNotConfigured
//
// The endpoint contract is OWNED by the social_repo: documented as
// `POST {BaseURL}/api/v1/velox/destinations/{id}/validate`. A 2xx
// response means the destination is routable (channel bound, token
// valid, platform enabled); 4xx means hard-rejectable; 5xx means
// retry-able by the runner.
func (c *Client) ValidateDestination(ctx context.Context, socialDestID string) error {
	if c == nil {
		return ErrNotConfigured
	}
	if c.cfg.BaseURL == "" {
		return ErrNotConfigured
	}
	if socialDestID == "" {
		// Refuse an empty path-segment rather than POST
		// `/api/v1/velox/destinations//validate`. Empty
		// external_destination_id is treated as a permanent caller error.
		return fmt.Errorf("%w: empty external_destination_id", ErrPermanent)
	}

	endpoint := c.endpoint("/api/v1/velox/destinations/" + url.PathEscape(socialDestID) + "/validate")
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return fmt.Errorf("%w: build validate request: %w", ErrTransient, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("%w: validate request failed: %w", ErrTransient, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return classifyStatusError(resp.StatusCode, credentials.JSON(string(bytes.TrimSpace(respBody))), resp.Header.Get("Retry-After"))
	}
	return nil
}

// classifyStatusError maps an HTTP status code to the canonical error
// sentinel so the SocialGatewayProvider can wrap it with the matching
// deliveries.* sentinel for the runner's retry classification.
func classifyStatusError(status int, body string, retryAfter ...string) error {
	msg := fmt.Sprintf("social api returned status %d: %s", status, body)
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return fmt.Errorf("%w: %s", ErrAuth, msg)
	case status == http.StatusTooManyRequests:
		value := ""
		if len(retryAfter) > 0 {
			value = retryAfter[0]
		}
		return newRateLimitError(status, body, parseRetryAfter(value, time.Now().UTC()))
	case status >= 500:
		return fmt.Errorf("%w: %s", ErrTransient, msg)
	default:
		return fmt.Errorf("%w: %s", ErrPermanent, msg)
	}
}

// parseRetryAfter accepts both forms defined by RFC 9110: delay-seconds and
// an HTTP date. Invalid or negative values are ignored and let the durable
// delivery runner apply its bounded default schedule.
func parseRetryAfter(value string, now time.Time) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return now.Add(time.Duration(seconds) * time.Second)
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return at
	}
	return time.Time{}
}

package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"net/http"

	"github.com/gin-gonic/gin"

	"velox-server/internal/socialclient"
	"velox-server/internal/store"
)

var errDirectPublicationConflict = errors.New("direct publication idempotency conflict")

func stableDirectPublicationID(workspaceID int64, idempotencyKey string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s", workspaceID, strings.TrimSpace(idempotencyKey))))
	return "pub_" + hex.EncodeToString(sum[:16])
}

func directPublicationRequestHash(sha256Hex, privacy string, deliveries []socialclient.DeliverArtifactRequest) (string, error) {
	payload, err := json.Marshal(struct {
		SHA256     string
		Privacy    string
		Deliveries []socialclient.DeliverArtifactRequest
	}{strings.ToLower(strings.TrimSpace(sha256Hex)), privacy, deliveries})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func (h *Handlers) persistDirectPublication(ctx context.Context, workspaceID int64, idempotencyKey, requestHash string, response directPublishResponse) error {
	if h == nil || h.store == nil {
		return errors.New("direct publication store unavailable")
	}
	body, err := json.Marshal(response)
	if err != nil {
		return err
	}
	_, err = h.store.InsertDirectPublicationIdempotent(ctx, store.DirectPublicationRecord{
		PublicationID:  response.PublicationID,
		WorkspaceID:    workspaceID,
		IdempotencyKey: idempotencyKey,
		RequestHash:    requestHash,
		ResponseJSON:   body,
	}, time.Now().UTC())
	if errors.Is(err, store.ErrDirectPublicationConflict) {
		return errDirectPublicationConflict
	}
	return err
}

func (h *Handlers) updateDirectPublication(ctx context.Context, response directPublishResponse) error {
	if h == nil || h.store == nil {
		return errors.New("direct publication store unavailable")
	}
	body, err := json.Marshal(response)
	if err != nil {
		return err
	}
	return h.store.UpdateDirectPublicationResponse(ctx, response.PublicationID, body, time.Now().UTC())
}

func (h *Handlers) getDirectPublication(ctx context.Context, workspaceID int64, publicationID string) (*directPublishResponse, error) {
	if h == nil || h.store == nil {
		return nil, errors.New("direct publication store unavailable")
	}
	rec, err := h.store.GetDirectPublication(ctx, workspaceID, publicationID)
	if errors.Is(err, store.ErrDirectPublicationNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var response directPublishResponse
	if err := json.Unmarshal(rec.ResponseJSON, &response); err != nil {
		return nil, fmt.Errorf("decode direct publication: %w", err)
	}
	return &response, nil
}

func (h *Handlers) DirectSocialPublication() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := KeyFromContext(c)
		if key == nil || !key.HasScope("social.channels.read") {
			c.JSON(http.StatusForbidden, gin.H{"ok": false, "error": "m2m_scope_rejected"})
			return
		}
		if key.WorkspaceID <= 0 {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "workspace_not_found"})
			return
		}
		response, err := h.getDirectPublication(c.Request.Context(), key.WorkspaceID, c.Param("publication_id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_lookup_failed"})
			return
		}
		if response == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "publication_not_found"})
			return
		}
		c.JSON(http.StatusOK, response)
	}
}

func (h *Handlers) DirectSocialPublicationDeliveries() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := KeyFromContext(c)
		if key == nil || !key.HasScope("social.channels.read") {
			c.JSON(http.StatusForbidden, gin.H{"ok": false, "error": "m2m_scope_rejected"})
			return
		}
		if key.WorkspaceID <= 0 {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "workspace_not_found"})
			return
		}
		response, err := h.getDirectPublication(c.Request.Context(), key.WorkspaceID, c.Param("publication_id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_lookup_failed"})
			return
		}
		if response == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "publication_not_found"})
			return
		}
		if h.socialClient == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "social_status_unavailable"})
			return
		}
		for i := range response.Deliveries {
			item := &response.Deliveries[i]
			if strings.TrimSpace(item.SocialDeliveryID) == "" {
				continue
			}
			status, err := h.socialClient.GetDelivery(c.Request.Context(), item.SocialDeliveryID)
			if err != nil {
				// Keep the last durable projection when InstaEdit is temporarily
				// unavailable. A read endpoint must not turn a transient outage
				// into a fabricated delivery failure.
				continue
			}
			projectLiveDirectDelivery(item, status)
		}
		if err := h.updateDirectPublication(c.Request.Context(), *response); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_state_persistence_failed"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"publication_id": response.PublicationID, "accepted_count": response.AcceptedCount, "failed_count": response.FailedCount, "deliveries": response.Deliveries})
	}
}

func (h *Handlers) RetryDirectSocialPublication() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := KeyFromContext(c)
		if key == nil || !key.HasScope("jobs.submit") || !key.HasScope("social.channels.read") {
			c.JSON(http.StatusForbidden, gin.H{"ok": false, "error": "m2m_scope_rejected"})
			return
		}
		if key.WorkspaceID <= 0 {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "workspace_not_found"})
			return
		}
		if h == nil || h.socialClient == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "social_retry_unavailable"})
			return
		}
		response, err := h.getDirectPublication(c.Request.Context(), key.WorkspaceID, c.Param("publication_id"))
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_lookup_failed"})
			return
		}
		if response == nil {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "publication_not_found"})
			return
		}
		attempted := 0
		for i := range response.Deliveries {
			item := &response.Deliveries[i]
			if strings.TrimSpace(item.SocialDeliveryID) == "" {
				continue
			}
			// The persisted publication response is only the acceptance-time
			// projection. Re-read InstaEdit before retrying so a delivery that
			// has since published is not acted on from stale state.
			status, statusErr := h.socialClient.GetDelivery(c.Request.Context(), item.SocialDeliveryID)
			if statusErr != nil {
				item.Error = directPublishErrorCode(statusErr)
				continue
			}
			projectLiveDirectDelivery(item, status)
			if !directDeliveryCanRetry(item) {
				continue
			}
			attempted++
			retry, retryErr := h.socialClient.RetryDelivery(c.Request.Context(), item.SocialDeliveryID)
			if retryErr != nil {
				item.Error = directPublishErrorCode(retryErr)
				continue
			}
			item.Status = retry.PublishStatus
			item.Error = ""
		}
		if err := h.updateDirectPublication(c.Request.Context(), *response); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "publication_state_persistence_failed"})
			return
		}
		if attempted == 0 {
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "no_retryable_deliveries", "publication_id": response.PublicationID, "deliveries": response.Deliveries})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{"ok": true, "publication_id": response.PublicationID, "attempted_count": attempted, "deliveries": response.Deliveries})
	}
}

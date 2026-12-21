// Package pipeline — job_lookup.go owns LookupSubmittedJob, the SG-46
// reconciliation read surface:
//
//	GET /api/v1/jobs/by-idempotency-key/:key
//	GET /api/v1/jobs/by-correlation/:correlation_id
//	GET /api/v1/jobs?correlation_id=<id>   (or ?idempotency_key=<id>)
//
// A producer that lost a PREPARE response (timeout, crash, restarted
// watcher) resolves its stable idempotency key here BEFORE deciding
// whether a retry is safe: the M2M intake stamps that key as the
// forwarding source_job_id and the payload correlation_id, so one exact
// owner-scoped match either returns the existing job receipt (the same
// projection as GET /api/v1/jobs/:id) or a JSON 404 job_not_found — never
// a bare route-missing page, and never a second submit.
package pipeline

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	forwardingstore "velox-server/internal/forwardingstore"
)

func lookupJobNotFound(c *gin.Context, message string) {
	c.JSON(http.StatusNotFound, gin.H{
		"ok":      false,
		"error":   "job_not_found",
		"message": message,
	})
}

// LookupSubmittedJob resolves an idempotency key / correlation id to the
// submitted-job receipt. It is M2M-only and fail-closed like
// GetSubmittedJob: a missing client identity, an unknown key, and a key
// owned by another client are indistinguishable.
func (h *Handlers) LookupSubmittedJob() gin.HandlerFunc {
	return func(c *gin.Context) {
		key := strings.TrimSpace(firstNonEmptyLookupParam(c))
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if clientID == "" || h == nil || h.store == nil {
			lookupJobNotFound(c, "job_id does not match any known creator forwarding")
			return
		}
		if key == "" {
			c.JSON(http.StatusBadRequest, gin.H{
				"ok":      false,
				"error":   "lookup_key_required",
				"message": "provide /by-idempotency-key/:key, /by-correlation/:correlation_id, or ?idempotency_key= / ?correlation_id=",
			})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
		defer cancel()
		forwarding, err := h.store.Forwarding().GetCreatorForwardingBySourceJobIDForClient(ctx, key, clientID)
		if err != nil {
			if errors.Is(err, forwardingstore.ErrCreatorForwardingNoRow) {
				lookupJobNotFound(c, "no submitted job matches the lookup key")
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{
				"ok":      false,
				"error":   "store_failure",
				"message": err.Error(),
			})
			return
		}
		targetJobID := strings.TrimSpace(forwarding.TargetJobID)
		if targetJobID == "" {
			// The forwarding intent is recorded but the resolver has not
			// materialized a job yet. This is a found-but-pending answer,
			// deliberately distinct from an unknown key: the caller must
			// NOT submit a second PREPARE, only poll again.
			c.JSON(http.StatusOK, gin.H{
				"ok":              true,
				"found":           true,
				"job_id":          "",
				"idempotency_key": forwarding.SourceJobID,
				"dispatch_status": forwarding.Status,
				"message":         "forwarding recorded; job not yet materialized",
			})
			return
		}
		// Delegate to the canonical receipt projection so by-key and by-id
		// polls can never drift apart.
		c.Params = gin.Params{{Key: "id", Value: targetJobID}}
		h.GetSubmittedJob()(c)
	}
}

func firstNonEmptyLookupParam(c *gin.Context) string {
	for _, value := range []string{c.Param("key"), c.Param("correlation_id"), c.Query("idempotency_key"), c.Query("correlation_id")} {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

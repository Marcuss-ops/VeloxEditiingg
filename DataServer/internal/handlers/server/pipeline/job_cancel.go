package pipeline

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/forwardingstore"
	"velox-server/internal/jobs"
)

// CancelSubmittedJob cancels an M2M-owned render job and the task/attempts
// atomically through the canonical job writer. The forwarding lookup is an
// ownership check; callers cannot cancel jobs created by another client.
func (h *Handlers) CancelSubmittedJob() gin.HandlerFunc {
	return func(c *gin.Context) {
		jobID := strings.TrimSpace(c.Param("id"))
		clientID := strings.TrimSpace(ClientIDFromContext(c))
		if jobID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "job_id_required"})
			return
		}
		if clientID == "" || h.store == nil {
			writeM2MJobNotFound(c)
			return
		}
		if h.jobs.Writer == nil || h.jobs.Reader == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "job_cancellation_unavailable"})
			return
		}
		forwarding, err := h.store.Forwarding().GetCreatorForwardingByTargetJobID(c.Request.Context(), jobID, clientID)
		if err != nil {
			if errors.Is(err, forwardingstore.ErrCreatorForwardingNoRow) {
				writeM2MJobNotFound(c)
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "store_failure"})
			return
		}
		if forwarding == nil {
			writeM2MJobNotFound(c)
			return
		}
		current, err := h.jobs.Reader.Get(c.Request.Context(), jobID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "store_failure"})
			return
		}
		if current == nil {
			writeM2MJobNotFound(c)
			return
		}
		if current.Status.IsTerminal() {
			if current.Status == jobs.StatusCancelled {
				if err := h.queueRemoteCancel(c, jobID, clientID); err != nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "remote_cancel_propagation_pending", "job_id": jobID, "status": string(current.Status)})
					return
				}
			}
			c.JSON(http.StatusOK, gin.H{"ok": true, "job_id": jobID, "status": string(current.Status), "terminal": true, "status_url": "/api/v1/jobs/" + jobID})
			return
		}
		var cancelErr error
		if sourced, ok := h.jobs.Writer.(interface {
			CancelWithSource(context.Context, string, string, int, string) error
		}); ok {
			cancelErr = sourced.CancelWithSource(c.Request.Context(), jobID, "cancelled by job owner", -1, "m2m_api")
		} else {
			cancelErr = h.jobs.Writer.Cancel(c.Request.Context(), jobID, "cancelled by job owner", -1)
		}
		if cancelErr != nil {
			// The render may have completed between the status read and cancel
			// CAS. Re-read the authority and return that terminal outcome so the
			// caller can reconcile a successful artifact instead of guessing.
			latest, readErr := h.jobs.Reader.Get(c.Request.Context(), jobID)
			if readErr == nil && latest != nil && latest.Status.IsTerminal() {
				c.JSON(http.StatusOK, gin.H{"ok": true, "job_id": jobID, "status": string(latest.Status), "terminal": true, "status_url": "/api/v1/jobs/" + jobID})
				return
			}
			c.JSON(http.StatusConflict, gin.H{"ok": false, "error": "job_not_cancellable"})
			return
		}
		if err := h.queueRemoteCancel(c, jobID, clientID); err != nil {
			// The cancellation is already durable. Return its state and let the
			// owner retry this endpoint to reconcile the durable worker command.
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "remote_cancel_propagation_pending", "job_id": jobID, "status": "CANCELLED"})
			return
		}
		if h.store != nil {
			// One terminal event per cancellation: this branch only runs after
			// the durable CANCELLED transition succeeded, so owner retries on
			// the already-cancelled path cannot duplicate it.
			_ = h.store.LogJobEvent(jobID, "REMOTE_JOB_CANCELLED", map[string]interface{}{
				"cancel_reason": "cancelled by job owner",
				"cancel_source": "m2m_api",
				"cancelled_by":  "job_owner",
				"job_id":        jobID,
			})
		}
		c.JSON(http.StatusOK, gin.H{"ok": true, "job_id": jobID, "status": "CANCELLED", "terminal": true, "status_url": "/api/v1/jobs/" + jobID})
	}
}

// queueRemoteCancel reconciles a persisted job cancellation with the worker
// that owned the latest task attempt. The durable command outbox retains the
// request while the worker is disconnected; retries of the owner endpoint
// repair a transient command-store failure after the job state is terminal.
func (h *Handlers) queueRemoteCancel(c *gin.Context, jobID, clientID string) error {
	if h == nil || h.store == nil {
		return errors.New("cancel store is unavailable")
	}
	attempt, err := h.store.GetLatestTaskAttemptForJobForClient(c.Request.Context(), jobID, clientID)
	if err != nil {
		return err
	}
	if attempt == nil || strings.TrimSpace(attempt.WorkerID) == "" {
		return nil
	}
	if h.jobs.CmdMgr == nil {
		return errors.New("worker command manager is unavailable")
	}
	_, err = h.jobs.CmdMgr.PushCommandWithError(strings.TrimSpace(attempt.WorkerID), "cancel_job", map[string]interface{}{"job_id": jobID})
	return err
}

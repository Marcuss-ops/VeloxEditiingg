package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"velox-server/internal/store"
)

const (
	maxSubmittedJobWait = 25 * time.Second
	statusPollInterval  = 500 * time.Millisecond
)

const maxStatusWaiterSlots = 64

// acquireStatusWaiter reserves one long-poll slot owned by this Handlers
// instance. The semaphore is lazily initialized so zero-value handlers in
// tests remain safe (ARCH-08).
func (h *Handlers) acquireStatusWaiter() bool {
	h.statusWaitersOnce.Do(func() {
		h.statusWaiterSlots = make(chan struct{}, maxStatusWaiterSlots)
	})
	select {
	case h.statusWaiterSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (h *Handlers) releaseStatusWaiter() {
	<-h.statusWaiterSlots
}

func parseSubmittedJobWait(raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	wait, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || wait < 0 || wait > maxSubmittedJobWait {
		return 0, fmt.Errorf("wait must be a duration between 0s and %s", maxSubmittedJobWait)
	}
	return wait, nil
}

// waitForSubmittedJobStatusChange returns once the ownership-scoped public job
// status changes or the requested wait expires. It never keeps a SQL
// transaction or connection open while waiting.
func (h *Handlers) waitForSubmittedJobStatusChange(ctx context.Context, jobID, clientID string, wait time.Duration) error {
	if h == nil || h.store == nil {
		return errors.New("job status store unavailable")
	}
	if !h.acquireStatusWaiter() {
		return errors.New("too many concurrent status waiters")
	}
	defer h.releaseStatusWaiter()

	readStatus := func() (string, error) {
		queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		forwarding, err := h.store.Forwarding().GetCreatorForwardingByTargetJobID(queryCtx, jobID, clientID)
		if err != nil {
			return "", err
		}
		status := string(forwarding.Status)
		job, err := h.store.GetJobForClient(queryCtx, jobID, clientID)
		if err != nil && !store.IsNoRows(err) {
			return "", err
		}
		if job != nil {
			if value, ok := job["status"].(string); ok && value != "" {
				status = value
			}
		}
		return status, nil
	}

	initial, err := readStatus()
	if err != nil {
		return err
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	ticker := time.NewTicker(statusPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return nil
		case <-ticker.C:
			status, readErr := readStatus()
			if readErr != nil {
				return readErr
			}
			if status != initial {
				return nil
			}
		}
	}
}

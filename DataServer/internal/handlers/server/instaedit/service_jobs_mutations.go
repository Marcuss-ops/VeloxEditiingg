package instaedit

import (
	"context"
	"fmt"
)

// CancelJob cancels a job after verifying workspace ownership.
func (s *Service) CancelJob(ctx context.Context, workspaceID int64, jobID string) error {
	row, err := s.jobs.GetJobByWorkspace(ctx, jobID, workspaceID)
	if err != nil {
		return err
	}
	if row == nil {
		return fmt.Errorf("%w: job %s", ErrNotFound, jobID)
	}
	if sourced, ok := s.jobs.(interface {
		CancelWithSource(context.Context, string, string, int, string) error
	}); ok {
		return sourced.CancelWithSource(ctx, jobID, "cancelled via InstaEdit BFF", 0, "instaedit_bff")
	}
	return s.jobs.Cancel(ctx, jobID, "cancelled via InstaEdit BFF", 0)
}

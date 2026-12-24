package store

import (
	"context"
	"fmt"
)

// CountActiveLaneTasks returns the number of tasks currently LEASED or RUNNING
// on the given workload lane. Longform lane capacity is enforced by the master
// placement path (LEAN-08 / TP-12).
func (s *SQLiteStore) CountActiveLaneTasks(ctx context.Context, lane string) (int, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	var count int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM tasks t
		JOIN jobs j ON j.job_id = t.job_id
		WHERE COALESCE(NULLIF(j.lane,''),'default') = ?
		  AND UPPER(COALESCE(t.status,'')) IN ('LEASED','RUNNING')`, lane).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count active lane tasks: %w", err)
	}
	return count, nil
}

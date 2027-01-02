package taskgraph

import (
	"errors"

	"velox-shared/contract/domain"
)

// ErrTaskNotFound is returned when a task ID does not match any row.
var ErrTaskNotFound = errors.New("taskgraph: task not found")

// ErrTransitionConflict is returned when the CAS precondition (status or
// revision) does not match.
var ErrTransitionConflict = domain.NewLeaseConflict("taskgraph: transition conflict (status or revision mismatch)")

// ErrLeaseMismatch is returned when a worker-identity CAS tuple does not
// match the stored lease.
var ErrLeaseMismatch = errors.New("taskgraph: lease mismatch (worker or lease ID)")

// ErrInvalidSpec is returned when a TaskSpec fails validation.
var ErrInvalidSpec = errors.New("taskgraph: invalid task spec")

// ErrLaneCapacityFull means a READY task was refused before a lease or
// attempt was created because its durable workload lane has reached capacity.
var ErrLaneCapacityFull = errors.New("taskgraph: workload lane capacity is full")

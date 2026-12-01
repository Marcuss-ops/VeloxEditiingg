package outbox

import "velox-shared/contract/domain"

// EventType is the canonical identifier shared by outbox producers,
// persistence policy, and the production handler registry.
type EventType = domain.EventType

const (
	EventJobFailed = domain.EventJobFailed

	// Audit-only types are durable lifecycle facts. They remain queryable in
	// outbox_events but are born PROCESSED and must never enter dispatcher Claim.
	EventArtifactQuarantined = domain.EventArtifactQuarantined
	EventCompletionCommitted = domain.EventCompletionCommitted
	EventCompletionExpired   = domain.EventCompletionExpired
)

var auditOnlyEventTypes = [...]EventType{
	EventArtifactQuarantined,
	EventCompletionCommitted,
	EventCompletionExpired,
}

// KnownAuditEventTypes returns the closed set of durable facts that are not
// dispatch commands. A defensive copy keeps callers from changing the policy.
func KnownAuditEventTypes() []EventType {
	return append([]EventType(nil), auditOnlyEventTypes[:]...)
}

func isAuditOnlyEventType(eventType EventType) bool {
	for _, known := range auditOnlyEventTypes {
		if eventType == known {
			return true
		}
	}
	return false
}

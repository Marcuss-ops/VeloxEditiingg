package domain

// EventType is the durable identity of a lifecycle fact recorded for
// dispatch or audit. Producers and their owning infrastructure adapters share
// these values instead of maintaining local string vocabularies.
type EventType string

const (
	EventJobFailed EventType = "JOB_FAILED"

	EventArtifactQuarantined EventType = "ARTIFACT_QUARANTINED"
	EventCompletionCommitted EventType = "commit_protocol.committed"
	EventCompletionExpired   EventType = "commit_protocol.expired"
)

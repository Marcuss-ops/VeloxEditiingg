package creatorflow

import (
	"fmt"

	"velox-shared/contract"
	"velox-shared/contract/assembly"
	"velox-shared/publication"
)

func supportedTargetExecutorID(id string) bool {
	switch id {
	case contract.VideoAssemblyCopyExecutorID:
		return true
	default:
		return false
	}
}

// ResolveRequest is the typed input for Resolver.Resolve.
//
//   - ForwardingID: optional. When set (the runner path), the resolver
//     treats req.ForwardingID as the existing creator_forwardings row
//     from the runner's lease and UPDATES its payload + source_status
//     before the atomic enqueue. When empty (the handler sync path),
//     the resolver INSERTs a fresh PENDING creator_forwardings row and
//     immediately promotes it to READY_TO_FORWARD via the leaseless
//     MarkCreatorForwardingReadySync transition.
//   - SourceProvider: e.g. "remote_engine". Required.
//   - SourceJobID: the remote engine's job id. Required.
//   - TargetExecutorID: the executor that the Velox Job should route
//     to. Optional; defaults to "video.assemble.copy.v1".
//   - Payload: the raw remote-engine response map. Required; must pass
//     a producer-compiled CompiledRenderPlanV2 or Resolve returns not-ready
//     ("result not complete — caller should keep polling").
type ResolveRequest struct {
	ForwardingID     string
	RunnerID         string
	LeaseID          string
	WorkspaceID      int64
	ExternalClientID string
	SourceProvider   string
	SourceJobID      string
	TargetExecutorID string
	Payload          map[string]interface{}

	// DeliveryPlan is control-plane routing data. It is passed separately
	// from Payload so the renderer never receives destination aliases.
	DeliveryPlan map[string]interface{}

	// PublicationSpecs are control-plane delivery intents. They are kept
	// outside Payload so renderer workers never receive publication metadata.
	PublicationSpecs []publication.Spec
	Assembly         *assembly.AssemblyJobV1
}

// ResolveOutput is what every caller receives. JobID and ForwardingID
// are guaranteed to be the SAME across the handler and runner paths for
// the same (source_provider, source_job_id, target_executor_id) input.
// Response is the HTTP-flavored envelope (job_id, status, ok, …) that
// the handler returns to the client; the runner ignores it.
type ResolveOutput struct {
	JobID        string
	ForwardingID string
	Response     map[string]interface{}
}

// ErrResolverNotComplete is the sentinel for "payload not complete —
// caller should keep polling". Returned as (nil, ErrResolverNotComplete);
// the caller decides whether nil-output means "early exit" (handler:
// respond 202 polling, runner: mark retry-wait).
var ErrResolverNotComplete = fmt.Errorf("creatorflow: Resolve: payload is not complete enough to forward")

// ErrIdempotencyKeyReused is the sentinel for "idempotency key already
// ingested with a different payload". The resolver detects this when the
// existing forwarding row's payload_sha256 differs from the SHA of the
// freshly-rebuilt (URL-rewritten) worker payload. Returned as
// (nil, ErrIdempotencyKeyReused); the handler maps it to HTTP 409
// `idempotency_key_reused`. Pre-055 rows whose payload_sha256 is empty
// cleanly skip this check (legacy idempotency semantics preserved).
var ErrIdempotencyKeyReused = fmt.Errorf("creatorflow: Resolve: idempotency key reused with a different payload")

package socialclient

import "fmt"

// ContractVersionDelivery is the only contract accepted by the
// social_repo delivery endpoint. Keep this value at the client boundary
// so every Velox delivery producer uses the same wire discriminator.
const ContractVersionDelivery = "velox.delivery.v1"

// DeliverArtifactRequest is the typed payload Velox POSTs to the
// social_repo's service-authenticated `/api/v1/velox/deliveries` endpoint.
//
// Opaque-mode wire contract (Residuo 3 + Residuo 4 of the
// YouTube→Social closure):
//
//	{
//	  "external_delivery_id":     "delivery_<uuid>",          // Velox job_deliveries.delivery_id
//	  "idempotency_key":          "delivery_<uuid>|dest_X",  // artifact × destination stable
//	  "external_destination_id":  "external_dest_<uuid>",   // opaque, social_repo-resolved
//	  "artifact":                 ArtifactPayload,
//	  "metadata":                 { ... title/desc/tags/... },  // unknown to Velox, passed through
//	  "publish_at":               "2026-07-20T12:00:00Z",     // optional scheduling
//	  "callback_url":             "https://velox/.../callback"  // optional webhook
//	}
//
// Velox does NOT know the platform, the account, the channel, or any
// other platform-specific concept: the social_repo is the
// authoritative resolver from the opaque ExternalDestinationID. Velox
// only forwards what the operator set on
// `delivery_destinations.external_destination_id` (column renamed from
// `social_destination_id` by migration 092 in the Residuo 4 closure).
//
// The DeliveryRunner hydrates destinations and fails-closed with
// code DESTINATION_UNMAPPED on empty ExternalDestinationID — see
// internal/deliveries/runner.go::hydrateDestination — so this
// field is never empty at DeliverArtifact time. The struct tags
// reflect that contract: ExternalDestinationID has NO `omitempty` so
// any drift between runner and socialclient is detected at marshal
// time rather than producing a silent malformed JSON POST.
type DeliverArtifactRequest struct {
	ContractVersion       string `json:"contract_version"`
	ExternalDeliveryID    string `json:"external_delivery_id"`
	IdempotencyKey        string `json:"idempotency_key"`
	ExternalDestinationID string `json:"external_destination_id"`

	Artifact ArtifactPayload `json:"artifact"`

	// Metadata is unknown to Velox and passed through verbatim so the
	// social_repo can pick title / description / tags / privacy /
	// publish / etc. without Velox having to grow new fields every
	// time the social_repo adds a feature. map[string]any keeps the
	// JSON encoding close to what the operator authored.
	Metadata map[string]any `json:"metadata,omitempty"`

	// PublishAt is forwarded only if non-empty so the social_repo can
	// schedule the publish outside Velox's loop. RFC3339 string.
	PublishAt string `json:"publish_at,omitempty"`

	// CallbackURL is the canonical Velox event endpoint the social_repo
	// will POST to when publication state changes. Empty omits the field.
	CallbackURL string `json:"callback_url,omitempty"`
}

// Validate enforces the single delivery wire contract before any HTTP
// request is sent. Obsolete, empty, or unknown versions fail closed.
func (r DeliverArtifactRequest) Validate() error {
	if r.ContractVersion != ContractVersionDelivery {
		return fmt.Errorf("unsupported delivery contract_version %q", r.ContractVersion)
	}
	return nil
}

// ArtifactPayload is the typed view of the artifact reference inside
// DeliverArtifactRequest. All fields are required except DownloadURL,
// which is set when Velox's CallbackBaseURL is configured (the social_repo
// will then download the bytes via this signed URL rather than
// requiring Velox to push again on the delivery callback).
type ArtifactPayload struct {
	ArtifactID  string `json:"artifact_id"`
	SHA256      string `json:"sha256"`
	SizeBytes   int64  `json:"size_bytes"`
	MimeType    string `json:"mime_type"`
	DownloadURL string `json:"download_url,omitempty"`
}

// DeliverArtifactResponse is the typed view of the social_repo's
// response. The runner persists SocialDeliveryID on
// `job_deliveries.remote_id` so operators can correlate a Velox
// delivery row with the social_repo's record by ID alone.
type DeliverArtifactResponse struct {
	SocialDeliveryID string `json:"social_delivery_id"`
	Status           string `json:"status"`
}

// DeliverArtifactBatchRequest batches direct, already-rendered uploads into
// one InstaEdit service call. Each child retains the canonical single-delivery
// contract and its own idempotency key.
type DeliverArtifactBatchRequest struct {
	Deliveries []DeliverArtifactRequest `json:"deliveries"`
}

type DeliverArtifactBatchItem struct {
	ExternalDeliveryID string `json:"external_delivery_id"`
	SocialDeliveryID   string `json:"social_delivery_id,omitempty"`
	Status             string `json:"status"`
	Error              string `json:"error,omitempty"`
}

type DeliverArtifactBatchResponse struct {
	AcceptedCount int                         `json:"accepted_count"`
	FailedCount   int                         `json:"failed_count"`
	Deliveries    []DeliverArtifactBatchItem `json:"deliveries"`
}

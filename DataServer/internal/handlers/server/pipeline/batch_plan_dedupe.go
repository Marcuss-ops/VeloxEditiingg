// Package pipeline / batch_plan_dedupe.go — in-batch plan dedupe for
// POST /api/v1/jobs/batch.
//
// Only requests without publication or delivery intent may share an accepted
// job in this batch. The fingerprint covers the whole normalized wire request
// except the per-item idempotency key. A publication variant must pass through
// canonical intake so its intent is durably registered.
//
// Wire contract for consumers (SubmitJobBatchItemResult gains `deduped_of`):
//
//	{
//	  "index": 4,
//	  "idempotency_key": "variant-4",
//	  "job_id": "<job of items.0>",
//	  "status": "dedup",
//	  "deduped_of": 0
//	}
//
// The `status: "dedup"` outcome is distinct from accepted/conflict so
// producers can distinguish a fresh enqueue from a reuse. job_id is always
// populated on dedup items, matching the anchor item's job.
package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// BatchItemFingerprint renders the dedupe fingerprint of one normalized item.
//
// Every normalized wire field except idempotency_key participates. This
// prevents a later field from silently changing behavior without changing
// the dedupe identity.
func BatchItemFingerprint(item SubmitJobRequest) (string, error) {
	identity := item
	identity.IdempotencyKey = ""
	// json.Marshal on a struct with fixed field order is deterministic. Two
	// items are fingerprint-equal iff this identity is deep-equal.
	data, err := json.Marshal(identity)
	if err != nil {
		return "", fmt.Errorf("batch fingerprint marshal: %w", err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func canDedupeBatchItem(item SubmitJobRequest) bool {
	return item.RenderOnly && len(item.Publications) == 0 && len(item.DeliveryPlan) == 0 &&
		item.PublishingTarget == nil && len(item.PublishingTargets) == 0 && item.PublicationMetadata == nil &&
		item.Assembly == nil && !item.RuntimeAssetsPending &&
		item.RuntimeFinalizeRequest == nil
}

// batchDedupeWindow is the per-request dedupe state. It is created by the
// batch handler and never shared across requests. The batch loop is the only
// writer; the window is a passive ledger of accepted anchors plus counters.
type batchDedupeWindow struct {
	// anchorByFingerprint maps fingerprint → index of the first accepted item
	// with that fingerprint.
	anchorByFingerprint map[string]int
	// jobByIndex maps item index → job_id for accepted items.
	jobByIndex map[int]string
	// counts summarize the batch for the response envelope.
	accepted int
	deduped  int
	rejected int
	conflict int
	failed   int
}

func newBatchDedupeWindow() *batchDedupeWindow {
	return &batchDedupeWindow{
		anchorByFingerprint: map[string]int{},
		jobByIndex:          map[int]string{},
	}
}

// recordAccepted registers a fresh enqueue at index with the given
// fingerprint. The first accepted item with a given fingerprint is the dedupe
// anchor; later identical items dedupe onto it.
func (w *batchDedupeWindow) recordAccepted(index int, fingerprint, jobID string) {
	w.jobByIndex[index] = jobID
	if _, exists := w.anchorByFingerprint[fingerprint]; !exists {
		w.anchorByFingerprint[fingerprint] = index
	}
	w.accepted++
}

// recordDedup registers one item that reused an earlier item's job.
func (w *batchDedupeWindow) recordDedup() { w.deduped++ }

// recordRejected registers one item rejected for its own validation errors.
func (w *batchDedupeWindow) recordRejected() { w.rejected++ }

// recordConflict registers one cross-item conflict (duplicate key in-batch).
func (w *batchDedupeWindow) recordConflict() { w.conflict++ }

// recordFailed registers one item failed for infrastructure reasons.
func (w *batchDedupeWindow) recordFailed() { w.failed++ }

// lookup returns (anchorIndex, anchorJobID, true) when fingerprint matches an
// already-accepted item, else (0, "", false).
func (w *batchDedupeWindow) lookup(fingerprint string) (int, string, bool) {
	index, ok := w.anchorByFingerprint[fingerprint]
	if !ok {
		return 0, "", false
	}
	return index, w.jobByIndex[index], true
}

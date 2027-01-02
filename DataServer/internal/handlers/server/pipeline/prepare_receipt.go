package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
)

const runtimePrepareReceiptKey = "runtime_prepare_receipt"

var errPrepareReceiptConflict = errors.New("PREPARE idempotency key was already used for a different envelope")

// RuntimePrepareReceipt is the durable reference returned by PREPARE and
// retained in the task spec until the job reaches a terminal state.
type RuntimePrepareReceipt struct {
	PrepareID      string    `json:"prepare_id"`
	PreparedAt     time.Time `json:"prepared_at"`
	ExpiresAt      time.Time `json:"expires_at"`
	EnvelopeSHA256 string    `json:"envelope_sha256"`
}

func newRuntimePrepareReceipt(req SubmitJobRequest, now time.Time) (RuntimePrepareReceipt, error) {
	canonical, err := json.Marshal(req)
	if err != nil {
		return RuntimePrepareReceipt{}, fmt.Errorf("encode PREPARE envelope for receipt: %w", err)
	}
	digest := sha256.Sum256(canonical)
	envelopeSHA := hex.EncodeToString(digest[:])
	identity := sha256.Sum256([]byte("velox-prepare-v1\x00" + strings.TrimSpace(req.IdempotencyKey) + "\x00" + envelopeSHA))
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	return RuntimePrepareReceipt{
		PrepareID:      "prep_" + hex.EncodeToString(identity[:12]),
		PreparedAt:     now,
		ExpiresAt:      now.Add(taskgraph.DefaultRuntimeAssetsPrepareTTL),
		EnvelopeSHA256: envelopeSHA,
	}, nil
}

func runtimePrepareReceiptFromPayload(payload map[string]interface{}) (*RuntimePrepareReceipt, error) {
	if payload == nil || payload[runtimePrepareReceiptKey] == nil {
		return nil, nil
	}
	raw, err := json.Marshal(payload[runtimePrepareReceiptKey])
	if err != nil {
		return nil, fmt.Errorf("encode durable PREPARE receipt: %w", err)
	}
	var receipt RuntimePrepareReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return nil, fmt.Errorf("decode durable PREPARE receipt: %w", err)
	}
	if receipt.PrepareID == "" || receipt.EnvelopeSHA256 == "" || receipt.ExpiresAt.IsZero() {
		return nil, errors.New("durable PREPARE receipt is incomplete")
	}
	return &receipt, nil
}

func (h *Handlers) persistRuntimePrepareReceipt(ctx context.Context, jobID string, proposed RuntimePrepareReceipt) (RuntimePrepareReceipt, error) {
	if h == nil || h.jobs.TaskReader == nil {
		return RuntimePrepareReceipt{}, errors.New("task reader is required to persist PREPARE receipt")
	}
	task, err := h.jobs.TaskReader.GetByJobID(ctx, jobID)
	if err != nil {
		return RuntimePrepareReceipt{}, fmt.Errorf("read prepared job: %w", err)
	}
	if task == nil || task.JobID != jobID {
		return RuntimePrepareReceipt{}, errors.New("prepared job was not found while persisting PREPARE receipt")
	}
	specStore, ok := h.jobs.TaskReader.(taskgraph.TaskSpecStore)
	if !ok {
		return RuntimePrepareReceipt{}, errors.New("task spec store is required to persist PREPARE receipt")
	}
	payload, err := specStore.GetTaskSpecPayload(ctx, task.ID)
	if err != nil {
		return RuntimePrepareReceipt{}, fmt.Errorf("read PREPARE task spec: %w", err)
	}
	if stored, err := runtimePrepareReceiptFromPayload(payload); err != nil {
		return RuntimePrepareReceipt{}, err
	} else if stored != nil {
		if stored.EnvelopeSHA256 != proposed.EnvelopeSHA256 || stored.PrepareID != proposed.PrepareID {
			return RuntimePrepareReceipt{}, errPrepareReceiptConflict
		}
		return *stored, nil
	}
	if _, err := mergeTaskSpecWithPhaseBoundaries(ctx, specStore, task.ID,
		map[string]interface{}{runtimePrepareReceiptKey: proposed},
		store.JobPhaseBoundary{
			EventKey: phaseBoundaryKey("prepare_committed", jobID, proposed.PrepareID),
			Phase:    "prepare_committed", Outcome: "recorded", PlanSHA256: proposed.EnvelopeSHA256,
		},
	); err != nil {
		return RuntimePrepareReceipt{}, fmt.Errorf("persist PREPARE receipt: %w", err)
	}
	return proposed, nil
}

func runtimeMissingAssetsFromPayload(payload map[string]interface{}) []taskgraph.RuntimeMissingAsset {
	if payload == nil || payload["runtime_finalize_missing_assets"] == nil {
		return nil
	}
	raw, err := json.Marshal(payload["runtime_finalize_missing_assets"])
	if err != nil {
		return nil
	}
	var missing []taskgraph.RuntimeMissingAsset
	if json.Unmarshal(raw, &missing) != nil {
		return nil
	}
	return missing
}

func runtimeMissingAssetIDs(missing []taskgraph.RuntimeMissingAsset) []string {
	seen := make(map[string]struct{}, len(missing))
	ids := make([]string, 0, len(missing))
	for _, asset := range missing {
		id := strings.TrimSpace(asset.AssetID)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

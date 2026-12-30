package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"velox-shared/contract"

	"velox-server/internal/taskgraph"
)

type finalizeProcessInput struct {
	candidate taskgraph.RuntimeFinalizationCandidate
	req       *FinalizeJobRequest
	current   map[string]interface{}
	planJSON  string
	bindings  []map[string]interface{}
}

func (p *RuntimeFinalizationProcessor) loadFinalizeProcessInput(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate) (*finalizeProcessInput, bool, error) {

	claimed, err := p.queue.ClaimRuntimeFinalization(ctx, candidate.TaskID)
	if err != nil {
		return nil, false, fmt.Errorf("runtime finalizer: claim task %s: %w", candidate.TaskID, err)
	}
	if !claimed {
		return nil, false, nil
	}
	current, err := p.specs.GetTaskSpecPayload(ctx, candidate.TaskID)
	if err != nil {
		return nil, false, fmt.Errorf("runtime finalizer: reread task %s: %w", candidate.TaskID, err)
	}
	requestValue, ok := current[runtimeFinalizeRequestKey]
	if !ok || requestValue == nil {
		return nil, true, p.fail(ctx, candidate, errors.New("durable finalize request is missing"))
	}
	encoded, err := json.Marshal(requestValue)
	if err != nil {
		return nil, true, p.fail(ctx, candidate, fmt.Errorf("encode durable finalize request: %w", err))
	}
	var req FinalizeJobRequest
	if err := json.Unmarshal(encoded, &req); err != nil {
		return nil, true, p.fail(ctx, candidate, fmt.Errorf("decode durable finalize request: %w", err))
	}
	planJSON, _ := current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	bindings, err := runtimeFinalizeBindings(req, current)
	if err != nil {
		return nil, true, p.fail(ctx, candidate, fmt.Errorf("invalid runtime assets: %w", err))
	}

	in := &finalizeProcessInput{candidate: candidate, req: &req, current: current, planJSON: planJSON, bindings: bindings}
	return in, false, nil
}

func (p *RuntimeFinalizationProcessor) finalizeWithWorkerCertifications(ctx context.Context, in *finalizeProcessInput, rawTasks interface{}) error {
	candidate, req, current, planJSON, bindings := in.candidate, in.req, in.current, in.planJSON, in.bindings
	if rawTasks, waiting := current[runtimeSourceCertTasksKey]; waiting {
		patch, err := p.completeWorkerSourceCertifications(ctx, candidate, planJSON, *req, current, bindings, rawTasks)
		if err != nil {
			return p.fail(ctx, candidate, err)
		}
		if err := p.validateFinalizedAdmission(ctx, candidate.JobID, patch, current); err != nil {
			var pending *pendingAssetAdmissionError
			if errors.As(err, &pending) {
				return p.waitForAssets(ctx, candidate, pending)
			}
			return p.fail(ctx, candidate, err)
		}
		finalPlanJSON, _ := patch[contract.PayloadKeyCompiledRenderPlanJSON].(string)
		if strings.TrimSpace(finalPlanJSON) == "" {
			finalPlanJSON, _ = current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
		}
		if err := p.issueFinalPlanReceipt(patch, finalPlanJSON); err != nil {
			return p.fail(ctx, candidate, err)
		}
		return p.commitFinalization(ctx, candidate, patch)
	}

	return nil
}

func (p *RuntimeFinalizationProcessor) runFinalizePlan(ctx context.Context, in *finalizeProcessInput) error {
	candidate, req, current, planJSON, bindings := in.candidate, in.req, in.current, in.planJSON, in.bindings
	var err error

	if strings.TrimSpace(planJSON) != "" {
		enriched, enrichErr := p.assets.EnrichPlanWithSourceCertificates(ctx, planJSON, bindings)
		if enrichErr != nil {
			return p.fail(ctx, candidate, fmt.Errorf("resolve source certificates: %w", enrichErr))
		}
		if enriched != planJSON {
			planJSON = enriched
			if req.RuntimePayload == nil {
				req.RuntimePayload = make(map[string]interface{})
			}
			req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanJSON] = planJSON
			req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanSHA] = contract.HashCompiledPlanV2([]byte(planJSON))
		}
	}
	var stockPoolSnapshot interface{}
	if compiledPlanHasStockPool(planJSON) {
		stockPlan, selectedBindings, snapshot, prepareErr := prepareRuntimeStockPoolPlan(planJSON, candidate.JobID, bindings)
		if prepareErr != nil {
			return p.fail(ctx, candidate, fmt.Errorf("select stock pool sources: %w", prepareErr))
		}
		planJSON, bindings = stockPlan, selectedBindings
		stockPoolSnapshot = snapshot
		req.RuntimeAssets = selectedBindings
		if req.RuntimePayload == nil {
			req.RuntimePayload = make(map[string]interface{})
		}
		planHash := contract.HashCompiledPlanV2([]byte(planJSON))
		req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanJSON] = planJSON
		req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanSHA] = planHash
		req.RuntimePayload["runtime_assets"] = bindings
		req.RuntimePayload["runtime_stock_pool_snapshot"] = snapshot
	}
	if strings.TrimSpace(planJSON) != "" {
		certifications, planErr := p.assets.PlanVideoSourceCertificationTasks(planJSON, bindings)
		if planErr != nil {
			return p.fail(ctx, candidate, fmt.Errorf("plan immutable video source certification: %w", planErr))
		}
		if len(certifications) > 0 {
			planHash := contract.HashCompiledPlanV2([]byte(planJSON))
			if err := p.publishSourceCertifications(ctx, candidate, bindings, certifications, planJSON, planHash, stockPoolSnapshot); err != nil {
				return p.fail(ctx, candidate, err)
			}
			return nil
		}
	}
	if stockPoolSnapshot != nil {
		planJSON, err = expandRuntimeStockPoolPlanFromSnapshot(planJSON, candidate.JobID, stockPoolSnapshot, bindings)
		if err != nil {
			return p.fail(ctx, candidate, fmt.Errorf("expand certified stock pool plan: %w", err))
		}
		if req.RuntimePayload == nil {
			req.RuntimePayload = make(map[string]interface{})
		}
		planHash := contract.HashCompiledPlanV2([]byte(planJSON))
		req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanJSON] = planJSON
		req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanSHA] = planHash
		req.RuntimePayload["runtime_assets"] = bindings
	}
	// New jobs never publish intermediate window-MP4 tasks. Source certification
	// must resolve immutable source identity before FINALIZE reaches the direct
	// packet-copy assembly route. Persisted preparation task metadata is filtered
	// from the final task payload and remains available in the immutable DB
	// history for audit.
	// Drive source bytes are worker-owned. FINALIZE publishes only plans whose
	// stock sources satisfy the source-certificate and packet-copy contract.
	patch, err := buildRuntimeFinalizePatch(ctx, candidate.JobID, planJSON, *req, current, p.assets)
	if err != nil {
		return p.fail(ctx, candidate, err)
	}
	if err := p.validateFinalizedAdmission(ctx, candidate.JobID, patch, current); err != nil {
		var pending *pendingAssetAdmissionError
		if errors.As(err, &pending) {
			return p.waitForAssets(ctx, candidate, pending)
		}
		return p.fail(ctx, candidate, err)
	}
	finalPlanJSON, _ := patch[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	if strings.TrimSpace(finalPlanJSON) == "" {
		finalPlanJSON, _ = current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	}
	if err := p.issueFinalPlanReceipt(patch, finalPlanJSON); err != nil {
		return p.fail(ctx, candidate, err)
	}
	return p.commitFinalization(ctx, candidate, patch)

}

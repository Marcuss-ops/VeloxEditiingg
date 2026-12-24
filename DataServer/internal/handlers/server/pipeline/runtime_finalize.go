package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

const (
	runtimeFinalizeRequestKey         = "runtime_finalize_request"
	runtimeFinalizeStatusKey          = "runtime_finalize_status"
	runtimeFinalizeErrorKey           = "runtime_finalize_error"
	runtimeFinalizeCompletedAtKey     = "runtime_finalize_completed_at"
	runtimePrepareTaskIDsKey          = "runtime_prepare_task_ids"
	runtimePrepareTasksKey            = "runtime_prepare_window_tasks"
	runtimePrepareWindowReuseKey      = "runtime_prepare_window_reuse"
	runtimeSourceCertTaskIDsKey       = "runtime_source_certification_task_ids"
	runtimeSourceCertTasksKey         = "runtime_source_certification_tasks"
	runtimeFinalizeQueued             = "QUEUED"
	runtimeFinalizeRunning            = "RUNNING"
	runtimeFinalizeSucceeded          = "SUCCEEDED"
	runtimeFinalizeFailed             = "FAILED"
	runtimeFinalizeRetryWait          = "RETRY_WAIT"
	runtimeFinalizeWaitingPreparation = "WAITING_PREPARATION"
	runtimeFinalizeWaitingAssets      = "WAITING_ASSETS"
	runtimeFinalizePoll               = 100 * time.Millisecond
	runtimeFinalizeReconcileInterval  = 15 * time.Second
	runtimeFinalizeBatch              = 16
	runtimeFinalizeConcurrency        = 4
)

func isNilInterface(value interface{}) bool {
	if value == nil {
		return true
	}
	ref := reflect.ValueOf(value)
	switch ref.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return ref.IsNil()
	default:
		return false
	}
}

type RuntimeStockWindowTaskPlanner interface {
	PlanDriveStockWindowTasks(string, []map[string]interface{}) ([]contract.VideoPrepareWindowTaskV1, error)
}

type RuntimeSourceCertificationTaskPlanner interface {
	PlanVideoSourceCertificationTasks(string, []map[string]interface{}) ([]contract.VideoSourceCertificationTaskV1, error)
}

type RuntimeSourceCertificateEnricher interface {
	EnrichPlanWithSourceCertificates(context.Context, string, []map[string]interface{}) (string, error)
}

type RuntimeFinalizationAssetPlanner interface {
	RuntimeStockWindowTaskPlanner
	RuntimeSourceCertificationTaskPlanner
	RuntimeSourceCertificateEnricher
}

type RuntimeTaskGraphExpander interface {
	Extend(context.Context, string, []taskgraph.ExpandedTask, []string, map[string]interface{}) ([]taskgraph.Task, error)
}

// RuntimeTaskUpdateNotifier refreshes the worker-scoped future asset plan only
// after the final render plan and its runtime bindings have been committed.
type RuntimeTaskUpdateNotifier interface {
	NotifyTaskUpdated(context.Context, string)
}

type RuntimeFinalizationReconciler interface {
	ReconcileIncompleteRuntimeFinalizations(context.Context, int) (int, error)
}

type RuntimeFinalizationProcessor struct {
	queue            taskgraph.RuntimeFinalizationQueue
	specs            taskgraph.TaskSpecStore
	finalizer        taskgraph.RuntimeTaskFinalizer
	failures         taskgraph.RuntimeFinalizationFailures
	expander         RuntimeTaskGraphExpander
	evidence         taskattempts.SuccessfulSegmentTimingReader
	assets           RuntimeFinalizationAssetPlanner
	notifier         RuntimeTaskUpdateNotifier
	receiptSigner    *planReceiptSigner
	receiptSignerErr error
}

// NewRuntimeFinalizationProcessor fails bootstrap when the persistent queue,
// worker stock-window planner or post-commit hook is missing. A production
// FINALIZE must never be accepted into an in-memory-only/noop path.
func NewRuntimeFinalizationProcessor(
	repository taskgraph.Repository,
	assets RuntimeFinalizationAssetPlanner,
	notifier RuntimeTaskUpdateNotifier,
) (*RuntimeFinalizationProcessor, error) {
	if isNilInterface(repository) {
		return nil, errors.New("runtime finalizer: task repository is required")
	}
	queue, ok := repository.(taskgraph.RuntimeFinalizationQueue)
	if !ok || isNilInterface(queue) {
		return nil, errors.New("runtime finalizer: durable queue is not configured")
	}
	specs, ok := repository.(taskgraph.TaskSpecStore)
	if !ok || isNilInterface(specs) {
		return nil, errors.New("runtime finalizer: task spec store is not configured")
	}
	finalizer, ok := repository.(taskgraph.RuntimeTaskFinalizer)
	if !ok || isNilInterface(finalizer) {
		return nil, errors.New("runtime finalizer: atomic task executor update is not configured")
	}
	failures, ok := repository.(taskgraph.RuntimeFinalizationFailures)
	if !ok || isNilInterface(failures) {
		return nil, errors.New("runtime finalizer: atomic failure reconciliation is not configured")
	}
	if isNilInterface(assets) {
		return nil, errors.New("runtime finalizer: worker stock-window planner is not configured")
	}
	if isNilInterface(notifier) {
		return nil, errors.New("runtime finalizer: task update notifier is not configured")
	}
	expander, err := taskgraph.NewExpandService(repository)
	if err != nil {
		return nil, fmt.Errorf("runtime finalizer: task graph expansion is not configured: %w", err)
	}
	if _, ok := repository.(taskgraph.AtomicTaskGraphExtender); !ok {
		return nil, errors.New("runtime finalizer: atomic task graph extension is not configured")
	}
	evidence, ok := repository.(taskattempts.SuccessfulSegmentTimingReader)
	if !ok || isNilInterface(evidence) {
		return nil, errors.New("runtime finalizer: successful segment evidence reader is not configured")
	}
	return &RuntimeFinalizationProcessor{queue: queue, specs: specs, finalizer: finalizer, failures: failures, expander: expander, evidence: evidence, assets: assets, notifier: notifier}, nil
}

// Run replays queued and interrupted FINALIZE work. Queue state and request
// bytes live in task_specs, so restarting the Master does not lose accepted
// work. Per-job materialization failures are persisted for GET polling and do
// not stop unrelated finalizations.
func (p *RuntimeFinalizationProcessor) Run(ctx context.Context) error {
	if p == nil || p.queue == nil || p.specs == nil || p.finalizer == nil || p.failures == nil || p.assets == nil || p.notifier == nil {
		return errors.New("runtime finalizer: processor is not configured")
	}
	if err := p.queue.RecoverInterruptedRuntimeFinalizations(ctx); err != nil {
		return fmt.Errorf("runtime finalizer: recover interrupted work: %w", err)
	}
	ticker := time.NewTicker(runtimeFinalizePoll)
	defer ticker.Stop()
	var nextReconcile time.Time
	for {
		if reconciler, ok := p.queue.(RuntimeFinalizationReconciler); ok && (nextReconcile.IsZero() || !time.Now().Before(nextReconcile)) {
			count, reconcileErr := reconciler.ReconcileIncompleteRuntimeFinalizations(ctx, runtimeFinalizeBatch)
			if reconcileErr != nil {
				return fmt.Errorf("runtime finalizer: reconcile completed-but-pending requests: %w", reconcileErr)
			}
			if count > 0 {
				log.Printf("[FINALIZE] reconciled %d completed request(s) whose runtime assets remained pending", count)
			}
			nextReconcile = time.Now().Add(runtimeFinalizeReconcileInterval)
		}
		if _, err := p.failures.ReconcileFailedRuntimePreparations(ctx, runtimeFinalizeBatch); err != nil {
			return fmt.Errorf("runtime finalizer: reconcile failed preparations: %w", err)
		}
		candidates, err := p.queue.ListRuntimeFinalizationCandidates(ctx, runtimeFinalizeBatch)
		if err != nil {
			return fmt.Errorf("runtime finalizer: list queue: %w", err)
		}
		if err := p.processBatch(ctx, candidates); err != nil {
			return err
		}
		if len(candidates) > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (p *RuntimeFinalizationProcessor) processBatch(ctx context.Context, candidates []taskgraph.RuntimeFinalizationCandidate) error {
	if len(candidates) == 0 {
		return nil
	}
	workers := runtimeFinalizeConcurrency
	if workers < 1 {
		workers = 1
	}
	if workers > len(candidates) {
		workers = len(candidates)
	}
	queue := make(chan taskgraph.RuntimeFinalizationCandidate)
	errCh := make(chan error, len(candidates))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for candidate := range queue {
				if err := ctx.Err(); err != nil {
					return
				}
				if err := p.processOne(ctx, candidate); err != nil {
					errCh <- err
				}
			}
		}()
	}
send:
	for _, candidate := range candidates {
		select {
		case <-ctx.Done():
			break send
		case queue <- candidate:
		}
	}
	close(queue)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		return err
	}
	return nil
}

func (p *RuntimeFinalizationProcessor) processOne(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate) error {
	claimed, err := p.queue.ClaimRuntimeFinalization(ctx, candidate.TaskID)
	if err != nil {
		return fmt.Errorf("runtime finalizer: claim task %s: %w", candidate.TaskID, err)
	}
	if !claimed {
		return nil
	}
	current, err := p.specs.GetTaskSpecPayload(ctx, candidate.TaskID)
	if err != nil {
		return fmt.Errorf("runtime finalizer: reread task %s: %w", candidate.TaskID, err)
	}
	requestValue, ok := current[runtimeFinalizeRequestKey]
	if !ok || requestValue == nil {
		return p.fail(ctx, candidate, errors.New("durable finalize request is missing"))
	}
	encoded, err := json.Marshal(requestValue)
	if err != nil {
		return p.fail(ctx, candidate, fmt.Errorf("encode durable finalize request: %w", err))
	}
	var req FinalizeJobRequest
	if err := json.Unmarshal(encoded, &req); err != nil {
		return p.fail(ctx, candidate, fmt.Errorf("decode durable finalize request: %w", err))
	}
	planJSON, _ := current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	bindings, err := runtimeFinalizeBindings(req, current)
	if err != nil {
		return p.fail(ctx, candidate, fmt.Errorf("invalid runtime assets: %w", err))
	}
	if rawTasks, waiting := current[runtimeSourceCertTasksKey]; waiting {
		patch, err := p.completeWorkerSourceCertifications(ctx, candidate, planJSON, req, current, bindings, rawTasks)
		if err != nil {
			return p.fail(ctx, candidate, err)
		}
		if err := p.validateFinalizedAdmission(ctx, patch, current); err != nil {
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
	patch, err := buildRuntimeFinalizePatch(ctx, candidate.JobID, planJSON, req, current, p.assets)
	if err != nil {
		return p.fail(ctx, candidate, err)
	}
	if err := p.validateFinalizedAdmission(ctx, patch, current); err != nil {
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

func (p *RuntimeFinalizationProcessor) waitForAssets(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate, pending *pendingAssetAdmissionError) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.failures == nil {
		return fmt.Errorf("runtime finalizer: asset wait persistence unavailable for task %s", candidate.TaskID)
	}
	scheduled, err := p.failures.WaitRuntimeFinalizationForAssets(ctx, candidate.TaskID, pending.Error(), pending.Missing)
	if err != nil {
		return fmt.Errorf("runtime finalizer: persist asset wait for task %s: %w", candidate.TaskID, err)
	}
	if !scheduled {
		return p.fail(ctx, candidate, fmt.Errorf("asset evidence remained pending after finalization became ineligible: %s", pending.Error()))
	}
	return nil
}

func (p *RuntimeFinalizationProcessor) WithPlanReceiptSigningKey(path, keyID string) {
	p.receiptSigner, p.receiptSignerErr = loadPlanReceiptSigner(path, keyID)
}

func (p *RuntimeFinalizationProcessor) issueFinalPlanReceipt(patch map[string]interface{}, planJSON string) error {
	if err := issuePlanReceiptIntoPayload(p.receiptSigner, patch, planJSON); err != nil {
		if p.receiptSignerErr != nil {
			return fmt.Errorf("runtime finalizer: issue certified plan receipt: %w", p.receiptSignerErr)
		}
		return fmt.Errorf("runtime finalizer: issue certified plan receipt: %w", err)
	}
	return nil
}

func (p *RuntimeFinalizationProcessor) validateFinalizedAdmission(ctx context.Context, patch, current map[string]interface{}) error {
	planJSON, _ := patch[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	if strings.TrimSpace(planJSON) == "" {
		planJSON, _ = current[contract.PayloadKeyCompiledRenderPlanJSON].(string)
	}
	checker, _ := p.assets.(voiceoverassets.AssetAdmissionChecker)
	certReader, _ := p.assets.(videoSourceCertificateReader)
	bindings, err := runtimeBindingsFromPayload(patch)
	if err != nil {
		return fmt.Errorf("runtime finalizer: read patch runtime bindings: %w", err)
	}
	merged, err := appendRuntimeAssetBindings(bindings, current["runtime_assets"])
	if err != nil {
		return fmt.Errorf("runtime finalizer: merge runtime asset bindings: %w", err)
	}
	return validateFinalizedPlanAdmission(ctx, checker, certReader, planJSON, merged)
}

func runtimeBindingsFromPayload(payload map[string]interface{}) ([]map[string]interface{}, error) {
	if payload == nil {
		return nil, nil
	}
	bindings, err := appendRuntimeAssetBindings(nil, payload["runtime_assets"])
	if err != nil {
		return nil, err
	}
	if runtimePayload, ok := payload["runtime_payload"].(map[string]interface{}); ok {
		bindings, err = appendRuntimeAssetBindings(bindings, runtimePayload["runtime_assets"])
		if err != nil {
			return nil, err
		}
	}
	return bindings, nil
}

func (p *RuntimeFinalizationProcessor) commitFinalization(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate, patch map[string]interface{}) error {
	current, err := p.specs.GetTaskSpecPayload(ctx, candidate.TaskID)
	if err != nil {
		return fmt.Errorf("runtime finalizer: reread task %s before commit: %w", candidate.TaskID, err)
	}
	finalPayload := make(map[string]interface{}, len(current)+len(patch))
	for key, value := range current {
		finalPayload[key] = value
	}
	for key, value := range patch {
		if value == nil {
			delete(finalPayload, key)
		} else {
			finalPayload[key] = value
		}
	}
	executorID := contract.RequiredVideoAssemblyExecutor(finalPayload)
	if executorID == "" {
		return p.fail(ctx, candidate, errors.New("finalized render plan has no valid video assembly executor"))
	}
	if _, err := p.finalizer.FinalizeTaskSpec(ctx, candidate.TaskID, executorID, patch); err != nil {
		return fmt.Errorf("runtime finalizer: commit task %s: %w", candidate.TaskID, err)
	}
	p.notifier.NotifyTaskUpdated(ctx, candidate.JobID)
	log.Printf("[PIPELINE] runtime FINALIZE materialized job_id=%s task_id=%s", candidate.JobID, candidate.TaskID)
	return nil
}

func runtimeFinalizeBindings(req FinalizeJobRequest, current map[string]interface{}) ([]map[string]interface{}, error) {
	bindings := append([]map[string]interface{}(nil), req.RuntimeAssets...)
	var err error
	bindings, err = appendRuntimeAssetBindings(bindings, req.RuntimePayload["runtime_assets"])
	if err == nil {
		bindings, err = appendRuntimeAssetBindings(bindings, current["runtime_assets"])
	}
	if storedPayload, ok := current["runtime_payload"].(map[string]interface{}); ok && err == nil {
		bindings, err = appendRuntimeAssetBindings(bindings, storedPayload["runtime_assets"])
	}
	return bindings, err
}

func (p *RuntimeFinalizationProcessor) fail(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	message := strings.TrimSpace(err.Error())
	if len(message) > 2048 {
		message = message[:2048]
	}
	if p.failures == nil {
		return fmt.Errorf("runtime finalizer: atomic failure writer unavailable for task %s: %w", candidate.TaskID, err)
	}
	var networkError net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError) {
		scheduled, retryErr := p.failures.ScheduleRuntimeFinalizationRetry(ctx, candidate.TaskID, message)
		if retryErr != nil {
			return fmt.Errorf("runtime finalizer: schedule retry for task %s: %w", candidate.TaskID, retryErr)
		}
		if scheduled {
			log.Printf("[PIPELINE] runtime FINALIZE retry scheduled job_id=%s task_id=%s", candidate.JobID, candidate.TaskID)
			return nil
		}
	}
	failureCode := "RUNTIME_FINALIZE_FAILED"
	if errors.Is(err, ErrFinalizeAdmissionTerminal) {
		failureCode = "FINALIZE_ADMISSION_REJECTED"
	}
	if failErr := p.failures.FailRuntimeFinalization(ctx, candidate.TaskID, failureCode, message); failErr != nil {
		return fmt.Errorf("runtime finalizer: persist failure for task %s: %w", candidate.TaskID, errors.Join(err, failErr))
	}
	log.Printf("[PIPELINE] runtime FINALIZE failed job_id=%s task_id=%s error=%q", candidate.JobID, candidate.TaskID, message)
	return nil
}

func buildRuntimeFinalizePatch(
	ctx context.Context,
	jobID string,
	planJSON string,
	req FinalizeJobRequest,
	current map[string]interface{},
	assets RuntimeFinalizationAssetPlanner,
) (map[string]interface{}, error) {
	bindings := append([]map[string]interface{}(nil), req.RuntimeAssets...)
	var err error
	bindings, err = appendRuntimeAssetBindings(bindings, req.RuntimePayload["runtime_assets"])
	if err == nil {
		bindings, err = appendRuntimeAssetBindings(bindings, current["runtime_assets"])
	}
	if storedPayload, ok := current["runtime_payload"].(map[string]interface{}); ok && err == nil {
		bindings, err = appendRuntimeAssetBindings(bindings, storedPayload["runtime_assets"])
	}
	if err != nil {
		return nil, fmt.Errorf("invalid runtime assets: %w", err)
	}
	var compiledPlan contract.CompiledRenderPlanV2
	if strings.TrimSpace(planJSON) != "" {
		if err := json.Unmarshal([]byte(planJSON), &compiledPlan); err != nil {
			return nil, fmt.Errorf("decode compiled render plan: %w", err)
		}
	}
	finalRuntimeAssets := append([]map[string]interface{}(nil), req.RuntimeAssets...)
	if compiledPlan.StockPool != nil {
		return nil, errors.New("runtime finalizer: unresolved stock_pool reached dispatch; source certification and copy routing were not completed")
	}
	preparedStockPlan := compiledPlanHasDriveStock(planJSON, finalRuntimeAssets)
	if preparedStockPlan {
		if isNilInterface(assets) {
			return nil, errors.New("runtime finalizer: worker stock-window planner is unavailable; refusing Master-side source download")
		}
		pending, planErr := assets.PlanDriveStockWindowTasks(planJSON, bindings)
		if planErr != nil {
			return nil, fmt.Errorf("runtime finalizer: check worker stock-window plan: %w", planErr)
		}
		if len(pending) > 0 {
			return nil, errors.New("runtime finalizer: unresolved stock windows reached dispatch; refusing Master-side source download")
		}
	}
	patch := make(map[string]interface{}, len(req.RuntimePayload)+8)
	for key, value := range req.RuntimePayload {
		if key == "runtime_assets_pending" || key == runtimeFinalizeStatusKey || key == runtimeFinalizeRequestKey || key == runtimeFinalizeErrorKey || key == "runtime_finalize_error_code" || key == "runtime_finalize_retry_at" || key == "runtime_finalize_retry_count" || key == runtimePrepareTaskIDsKey || key == runtimePrepareTasksKey || key == runtimePrepareWindowReuseKey {
			continue
		}
		patch[key] = value
	}
	if len(req.RuntimeAssets) > 0 {
		patch["runtime_assets"] = req.RuntimeAssets
	}
	patch["runtime_assets_pending"] = false
	patch["runtime_finalize_idempotency_key"] = req.IdempotencyKey
	patch[runtimeFinalizeCompletedAtKey] = time.Now().UTC().Format(time.RFC3339Nano)
	patch[runtimeFinalizeStatusKey] = runtimeFinalizeSucceeded
	patch[runtimeFinalizeRequestKey] = nil
	patch[runtimeFinalizeErrorKey] = nil
	patch["runtime_finalize_error_code"] = nil
	patch["runtime_finalize_retry_at"] = nil
	patch["runtime_finalize_retry_count"] = nil
	patch["runtime_finalize_missing_assets"] = nil
	return patch, nil
}

package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"

	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

// runtimeAssetBinding is the small, typed projection used for source identity
// and certificate checks. The original map remains the persisted/transport
// payload owned by the producer contract.
type runtimeAssetBinding struct {
	assetID      string
	driveFileID  string
	sourceSHA256 string
	sizeBytes    int64
}

func decodeRuntimeAssetBinding(raw map[string]interface{}) runtimeAssetBinding {
	return runtimeAssetBinding{
		assetID:      runtimeBindingString(raw, "asset_id", "id"),
		driveFileID:  runtimeBindingString(raw, "drive_file_id"),
		sourceSHA256: runtimeBindingSHA(raw),
		sizeBytes:    runtimeBindingInt64(raw, "size_bytes"),
	}
}

func (p *RuntimeFinalizationProcessor) publishSourceCertifications(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate, bindings []map[string]interface{}, tasks []contract.VideoSourceCertificationTaskV1, planJSON, planHash string, stockPoolSnapshot interface{}) error {
	if p.expander == nil {
		return errors.New("runtime finalizer: atomic task graph extension is unavailable")
	}
	additions := make([]taskgraph.ExpandedTask, 0, len(tasks))
	dependencies := make([]string, 0, len(tasks))
	identityToTask := make(map[string]string, len(tasks))
	bindingIndex := indexRuntimeSourceBindings(bindings)
	for _, task := range tasks {
		if task.Identity == "" || len(task.Identity) < 24 || len(task.AssetIDs) == 0 {
			return errors.New("runtime finalizer: source certification identity is invalid")
		}
		if err := task.Request.Validate(); err != nil {
			return fmt.Errorf("runtime finalizer: invalid source certification request: %w", err)
		}
		canonicalIdentity, err := contract.VideoSourceCertificationIdentity(task.Request)
		if err != nil || canonicalIdentity != task.Identity {
			return errors.New("runtime finalizer: source certification identity does not match request")
		}
		taskID := candidate.TaskID + "-source-" + strings.TrimPrefix(task.Identity, "source:")[:24]
		if strings.HasPrefix(task.Identity, "discovery:") {
			taskID = candidate.TaskID + "-source-discovery-" + strings.TrimPrefix(task.Identity, "discovery:")[:24]
		}
		identityToTask[task.Identity] = taskID
		dependencies = append(dependencies, taskID)
		additions = append(additions, taskgraph.ExpandedTask{
			TaskID: taskID, ExecutorID: contract.VideoSourceCertificationExecutorID, ExecutorVer: contract.VideoSourceCertificationVersion,
			Payload: map[string]interface{}{
				contract.VideoSourceCertificationPayloadKey: task.Request,
				"runtime_assets":                        bindingIndex.forSource(bindings, task.Request.Source),
				"runtime_source_certification_identity": task.Identity,
			},
		})
	}
	patch := map[string]interface{}{
		runtimeFinalizeStatusKey:    runtimeFinalizeWaitingPreparation,
		runtimeSourceCertTaskIDsKey: dependencies,
		runtimeSourceCertTasksKey:   identityToTask,
		"runtime_assets":            bindings,
		"runtime_assets_pending":    true,
	}
	if planJSON != "" {
		patch[contract.PayloadKeyCompiledRenderPlanJSON] = planJSON
	}
	if planHash != "" {
		patch[contract.PayloadKeyCompiledRenderPlanSHA] = planHash
	}
	if stockPoolSnapshot != nil {
		patch["runtime_stock_pool_snapshot"] = stockPoolSnapshot
	}
	if _, err := p.expander.Extend(ctx, candidate.TaskID, additions, dependencies, patch); err != nil {
		return fmt.Errorf("runtime finalizer: publish source certification DAG: %w", err)
	}
	p.notifier.NotifyTaskUpdated(ctx, candidate.JobID)
	log.Printf("[PIPELINE] runtime FINALIZE published source certification DAG job_id=%s task_id=%s sources=%d", candidate.JobID, candidate.TaskID, len(additions))
	return nil
}

type runtimeSourceBindingIndex struct {
	typed   []runtimeAssetBinding
	byAsset map[string][]int
	byDrive map[string][]int
	bySHA   map[string][]int
}

func indexRuntimeSourceBindings(bindings []map[string]interface{}) runtimeSourceBindingIndex {
	index := runtimeSourceBindingIndex{
		typed:   make([]runtimeAssetBinding, len(bindings)),
		byAsset: make(map[string][]int, len(bindings)),
		byDrive: make(map[string][]int),
		bySHA:   make(map[string][]int),
	}
	for pos, binding := range bindings {
		value := decodeRuntimeAssetBinding(binding)
		index.typed[pos] = value
		index.byAsset[value.assetID] = append(index.byAsset[value.assetID], pos)
		if value.driveFileID != "" {
			index.byDrive[value.driveFileID] = append(index.byDrive[value.driveFileID], pos)
		}
		if value.sourceSHA256 != "" {
			index.bySHA[value.sourceSHA256] = append(index.bySHA[value.sourceSHA256], pos)
		}
	}
	return index
}

func (idx runtimeSourceBindingIndex) forSource(bindings []map[string]interface{}, source contract.AssetRefV2) []map[string]interface{} {
	first := len(bindings)
	if matches := idx.byAsset[source.AssetID]; len(matches) > 0 {
		first = matches[0]
	}
	if matches := idx.byDrive[source.DriveFileID]; len(matches) > 0 {
		first = min(first, matches[0])
	}
	if matches := idx.bySHA[strings.ToLower(strings.TrimSpace(source.SHA256))]; len(matches) > 0 {
		first = min(first, matches[0])
	}
	if first == len(bindings) {
		return nil
	}
	return []map[string]interface{}{bindings[first]}
}

func (p *RuntimeFinalizationProcessor) completeWorkerSourceCertifications(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate, planJSON string, req FinalizeJobRequest, current map[string]interface{}, bindings []map[string]interface{}, rawTasks interface{}) (map[string]interface{}, error) {
	if isNilInterface(p.assets) || isNilInterface(p.evidence) {
		return nil, errors.New("runtime finalizer: source certification recovery is not configured")
	}
	encoded, err := json.Marshal(rawTasks)
	if err != nil {
		return nil, fmt.Errorf("decode source certification task map: %w", err)
	}
	var identityToTask map[string]string
	if err := json.Unmarshal(encoded, &identityToTask); err != nil || len(identityToTask) == 0 {
		return nil, errors.New("runtime finalizer: source certification task map is invalid")
	}
	tasks, err := p.assets.PlanVideoSourceCertificationTasks(planJSON, bindings)
	if err != nil {
		return nil, fmt.Errorf("rebuild source certification plan: %w", err)
	}
	byIdentity := make(map[string]contract.VideoSourceCertificationTaskV1, len(tasks))
	taskIDs := make([]string, 0, len(identityToTask))
	taskToIdentity := make(map[string]string, len(identityToTask))
	for _, task := range tasks {
		byIdentity[task.Identity] = task
	}
	for identity, taskID := range identityToTask {
		if _, exists := byIdentity[identity]; !exists || taskID == "" {
			return nil, fmt.Errorf("runtime finalizer: source certification %q no longer matches immutable plan", identity)
		}
		taskIDs = append(taskIDs, taskID)
		taskToIdentity[taskID] = identity
	}
	segmentEvidence, err := p.evidence.ListSuccessfulSegmentTimings(ctx, taskIDs)
	if err != nil {
		return nil, fmt.Errorf("runtime finalizer: read source certification evidence: %w", err)
	}
	certificates := make(map[string]contract.VideoSourceCertificateV1, len(identityToTask))
	for _, segment := range segmentEvidence {
		identity := taskToIdentity[segment.TaskID]
		task, exists := byIdentity[identity]
		if !exists || segment.SourceType != contract.VideoSourceCertificationExecutorID || segment.Status != "succeeded" || segment.MetadataJSON == "" {
			continue
		}
		var certificate contract.VideoSourceCertificateV1
		if err := json.Unmarshal([]byte(segment.MetadataJSON), &certificate); err != nil {
			return nil, fmt.Errorf("runtime finalizer: decode source certificate for %s: %w", segment.TaskID, err)
		}
		if err := certificate.Validate(); err != nil || certificate.SHA256 == "" || certificate.SizeBytes != task.Request.Source.SizeBytes || certificate.ProfileID != task.Request.OutputProfileID || certificate.PreparationRevision != task.Request.OutputProfileRevision || (task.Request.Source.SHA256 != "" && certificate.SHA256 != task.Request.Source.SHA256) {
			return nil, fmt.Errorf("runtime finalizer: invalid full-source certificate for %s", segment.TaskID)
		}
		if certificate.Chunks != nil {
			if err := certificate.Chunks.Validate(certificate.SizeBytes); err != nil {
				return nil, fmt.Errorf("runtime finalizer: invalid authenticated source blocks for %s: %w", segment.TaskID, err)
			}
		}
		certificates[identity] = certificate
	}
	if len(certificates) != len(byIdentity) {
		return nil, fmt.Errorf("runtime finalizer: recovered %d of %d source certificates", len(certificates), len(byIdentity))
	}
	certifiedBindings, err := bindSourceCertificateIdentities(bindings, byIdentity, certificates)
	if err != nil {
		return nil, err
	}
	enriched, err := p.assets.EnrichPlanWithSourceCertificates(ctx, planJSON, certifiedBindings)
	if err != nil {
		return nil, fmt.Errorf("runtime finalizer: project certified sources into plan: %w", err)
	}
	remaining, err := p.assets.PlanVideoSourceCertificationTasks(enriched, certifiedBindings)
	if err != nil || len(remaining) != 0 {
		if err != nil {
			return nil, fmt.Errorf("runtime finalizer: validate certified plan: %w", err)
		}
		return nil, errors.New("runtime finalizer: source certificates did not resolve all required sources")
	}
	if compiledPlanHasStockPool(enriched) {
		snapshot := current["runtime_stock_pool_snapshot"]
		if snapshot == nil {
			snapshot = req.RuntimePayload["runtime_stock_pool_snapshot"]
		}
		if snapshot == nil {
			return nil, errors.New("runtime finalizer: persisted stock pool selection is missing after source certification")
		}
		enriched, err = expandRuntimeStockPoolPlanFromSnapshot(enriched, candidate.JobID, snapshot, certifiedBindings)
		if err != nil {
			return nil, fmt.Errorf("runtime finalizer: expand stock pool from certified sources: %w", err)
		}
	}
	if req.RuntimePayload == nil {
		req.RuntimePayload = make(map[string]interface{})
	}
	planHash := contract.HashCompiledPlanV2([]byte(enriched))
	req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanJSON] = enriched
	req.RuntimePayload[contract.PayloadKeyCompiledRenderPlanSHA] = planHash
	req.RuntimePayload["runtime_assets"] = certifiedBindings
	req.RuntimeAssets = certifiedBindings
	patch, err := buildRuntimeFinalizePatch(ctx, candidate.JobID, enriched, req, current, p.assets)
	if err != nil {
		return nil, err
	}
	patch[contract.PayloadKeyCompiledRenderPlanJSON] = enriched
	patch[contract.PayloadKeyCompiledRenderPlanSHA] = planHash
	patch["runtime_assets"] = certifiedBindings
	patch[runtimeSourceCertTaskIDsKey] = nil
	patch[runtimeSourceCertTasksKey] = nil
	// Automatic PREPARE→FINALIZE affinity: the worker that certified the
	// sources already holds them in its local CAS, so the assembly task must
	// start there. Only a Master-derived pin is replaced; an explicit operator
	// pin is never overridden.
	if pin := sourceCertificationPreparationWorker(taskToIdentity, segmentEvidence); applyAutomaticPreparationPin(patch, current, pin) {
		log.Printf("[PIPELINE] runtime FINALIZE pinned to PREPARE worker job_id=%s task_id=%s worker_id=%s", candidate.JobID, candidate.TaskID, pin)
	}
	return patch, nil
}

// applyAutomaticPreparationPin stores a PREPARE→FINALIZE pin in the FINALIZE
// patch. An explicit operator pin (no automatic origin) always wins, both on
// the durable spec and on the incoming runtime payload; a previous automatic
// pin is replaced when the preparation evidence points at a different worker.
func applyAutomaticPreparationPin(patch, current map[string]interface{}, pin string) bool {
	if pin == "" {
		return false
	}
	existingPin := runtimeBindingString(current, contract.PlacementPinWorkerIDPayloadKey)
	existingOrigin := runtimeBindingString(current, contract.PlacementPinOriginPayloadKey)
	if existingPin != "" && !contract.IsAutomaticPlacementPinOrigin(existingOrigin) {
		return false
	}
	if runtimeBindingString(patch, contract.PlacementPinWorkerIDPayloadKey) != "" {
		return false
	}
	patch[contract.PlacementPinWorkerIDPayloadKey] = pin
	patch[contract.PlacementPinOriginPayloadKey] = contract.PlacementPinOriginPrepareFinalize
	return true
}

// sourceCertificationPreparationWorker returns the worker that executed the
// source-certification DAG for this FINALIZE, or "" when the evidence is
// missing or split evenly enough that no single worker is the CAS holder.
// The newest successful attempt per source task is authoritative (the
// evidence reader already applies that rule).
func sourceCertificationPreparationWorker(taskToIdentity map[string]string, evidence []taskattempts.SegmentTiming) string {
	trackedTasks := make(map[string]struct{}, len(taskToIdentity))
	for _, taskID := range taskToIdentity {
		if taskID != "" {
			trackedTasks[taskID] = struct{}{}
		}
	}
	workerByTask := make(map[string]string, len(trackedTasks))
	for _, segment := range evidence {
		if _, tracked := trackedTasks[segment.TaskID]; !tracked {
			continue
		}
		if segment.Status != "succeeded" || segment.SourceType != contract.VideoSourceCertificationExecutorID || segment.WorkerID == "" {
			continue
		}
		if previous, seen := workerByTask[segment.TaskID]; seen && previous != segment.WorkerID {
			// Conflicting worker evidence for one source task: never pin on
			// ambiguity. The task itself already refuses incomplete evidence.
			workerByTask[segment.TaskID] = ""
			continue
		}
		workerByTask[segment.TaskID] = segment.WorkerID
	}
	counts := make(map[string]int, len(workerByTask))
	for _, worker := range workerByTask {
		if worker != "" {
			counts[worker]++
		}
	}
	best, bestCount, tied := "", 0, false
	for worker, count := range counts {
		switch {
		case count > bestCount:
			best, bestCount, tied = worker, count, false
		case count == bestCount && worker != best:
			tied = true
		}
	}
	if tied {
		return ""
	}
	return best
}

func bindSourceCertificateIdentities(bindings []map[string]interface{}, tasks map[string]contract.VideoSourceCertificationTaskV1, certificates map[string]contract.VideoSourceCertificateV1) ([]map[string]interface{}, error) {
	index := indexRuntimeSourceBindings(bindings)
	out := make([]map[string]interface{}, len(bindings))
	for pos, binding := range bindings {
		copyBinding := make(map[string]interface{}, len(binding)+2)
		for key, value := range binding {
			copyBinding[key] = value
		}
		out[pos] = copyBinding
	}
	apply := func(matches []int, certificate contract.VideoSourceCertificateV1) error {
		for _, pos := range matches {
			typed := &index.typed[pos]
			if (typed.sourceSHA256 != "" && !strings.EqualFold(typed.sourceSHA256, certificate.SHA256)) ||
				(typed.sizeBytes > 0 && typed.sizeBytes != certificate.SizeBytes) {
				return fmt.Errorf("runtime source binding conflicts with certificate for %s", typed.assetID)
			}
			typed.sourceSHA256 = certificate.SHA256
			typed.sizeBytes = certificate.SizeBytes
			out[pos]["source_sha256"] = certificate.SHA256
			out[pos]["size_bytes"] = certificate.SizeBytes
		}
		return nil
	}

	for identity, task := range tasks {
		certificate, exists := certificates[identity]
		if !exists {
			continue
		}
		for _, assetID := range task.AssetIDs {
			if err := apply(index.byAsset[assetID], certificate); err != nil {
				return nil, err
			}
		}
		if err := apply(index.byDrive[task.Request.Source.DriveFileID], certificate); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func runtimeBindingSHA(binding map[string]interface{}) string {
	return strings.ToLower(runtimeBindingString(binding, "source_sha256", "sha256", "asset_sha256"))
}

func runtimeBindingString(binding map[string]interface{}, keys ...string) string {
	for _, key := range keys {
		if value, ok := binding[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func runtimeBindingInt64(binding map[string]interface{}, key string) int64 {
	switch value := binding[key].(type) {
	case int:
		return int64(value)
	case int32:
		return int64(value)
	case int64:
		return value
	case float64:
		if value == float64(int64(value)) {
			return int64(value)
		}
	case json.Number:
		parsed, _ := value.Int64()
		return parsed
	case string:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		return parsed
	}
	return 0
}

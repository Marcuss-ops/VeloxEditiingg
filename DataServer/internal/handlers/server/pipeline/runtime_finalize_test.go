package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"velox-server/internal/taskattempts"
	"velox-server/internal/taskgraph"
	"velox-shared/contract"
)

func TestRuntimeFinalizationShutdownDoesNotFailJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := &RuntimeFinalizationProcessor{}
	if err := p.fail(ctx, taskgraph.RuntimeFinalizationCandidate{TaskID: "task-1", JobID: "job-1"}, errors.New("preparation interrupted")); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown failure = %v, want context cancellation", err)
	}
}

type runtimeFailureRecorder struct {
	scheduled                bool
	scheduleCalls, failCalls int
}

func (r *runtimeFailureRecorder) ScheduleRuntimeFinalizationRetry(context.Context, string, string) (bool, error) {
	r.scheduleCalls++
	return r.scheduled, nil
}
func (r *runtimeFailureRecorder) WaitRuntimeFinalizationForAssets(context.Context, string, string, []taskgraph.RuntimeMissingAsset) (bool, error) {
	r.scheduleCalls++
	return r.scheduled, nil
}
func (r *runtimeFailureRecorder) FailRuntimeFinalization(context.Context, string, string, string) error {
	r.failCalls++
	return nil
}
func (r *runtimeFailureRecorder) ReconcileFailedRuntimePreparations(context.Context, int) (int, error) {
	return 0, nil
}

func TestRuntimeFinalizationRetriesTransientErrorsBeforeFailing(t *testing.T) {
	for _, scheduled := range []bool{true, false} {
		r := &runtimeFailureRecorder{scheduled: scheduled}
		p := &RuntimeFinalizationProcessor{failures: r}
		if err := p.fail(context.Background(), taskgraph.RuntimeFinalizationCandidate{TaskID: "task-1", JobID: "job-1"}, fmt.Errorf("fetch: %w", context.DeadlineExceeded)); err != nil {
			t.Fatal(err)
		}
		wantFail := 0
		if !scheduled {
			wantFail = 1
		}
		if r.scheduleCalls != 1 || r.failCalls != wantFail {
			t.Fatalf("scheduled=%v schedule calls=%d failure calls=%d", scheduled, r.scheduleCalls, r.failCalls)
		}
	}
}

func TestRuntimeFinalizationWaitsForPendingAssetEvidence(t *testing.T) {
	r := &runtimeFailureRecorder{scheduled: true}
	p := &RuntimeFinalizationProcessor{failures: r}
	err := p.waitForAssets(context.Background(), taskgraph.RuntimeFinalizationCandidate{TaskID: "task-1", JobID: "job-1"}, &pendingAssetAdmissionError{Missing: []taskgraph.RuntimeMissingAsset{{AssetID: "audio-1", Role: "final_audio", Status: "VERIFYING"}}, Reason: "worker_media_metadata_unverified"})
	if err != nil {
		t.Fatal(err)
	}
	if r.scheduleCalls != 1 || r.failCalls != 0 {
		t.Fatalf("asset wait calls=%d fail calls=%d", r.scheduleCalls, r.failCalls)
	}
}

type runtimeFinalizeTestSpecStore struct {
	payload    map[string]interface{}
	executorID string
}

func (s *runtimeFinalizeTestSpecStore) FinalizeTaskSpec(_ context.Context, _ string, executorID string, patch map[string]interface{}) (map[string]interface{}, error) {
	s.executorID = executorID
	return s.MergeTaskSpecPayload(context.Background(), "", patch)
}

func (s *runtimeFinalizeTestSpecStore) GetTaskSpecPayload(context.Context, string) (map[string]interface{}, error) {
	copy := make(map[string]interface{}, len(s.payload))
	for key, value := range s.payload {
		copy[key] = value
	}
	return copy, nil
}

func (s *runtimeFinalizeTestSpecStore) MergeTaskSpecPayload(_ context.Context, _ string, patch map[string]interface{}) (map[string]interface{}, error) {
	for key, value := range patch {
		if value == nil {
			delete(s.payload, key)
		} else {
			s.payload[key] = value
		}
	}
	return s.payload, nil
}

type runtimeFinalizeTerminalCall struct {
	code    string
	message string
}

type runtimeFinalizeRetryCall struct {
	code       string
	message    string
	next       time.Time
	maxRetries int
}

type runtimeFinalizeTestQueue struct {
	terminal []runtimeFinalizeTerminalCall
	retries  []runtimeFinalizeRetryCall
	applied  bool
}

func (q *runtimeFinalizeTestQueue) RecoverInterruptedRuntimeFinalizations(context.Context) error {
	return nil
}
func (q *runtimeFinalizeTestQueue) ListRuntimeFinalizationCandidates(context.Context, int) ([]taskgraph.RuntimeFinalizationCandidate, error) {
	return nil, nil
}
func (q *runtimeFinalizeTestQueue) ClaimRuntimeFinalization(context.Context, string) (bool, error) {
	return true, nil
}
func (q *runtimeFinalizeTestQueue) FailRuntimeFinalization(_ context.Context, _ string, code, message string) (bool, error) {
	q.terminal = append(q.terminal, runtimeFinalizeTerminalCall{code: code, message: message})
	return q.applied, nil
}
func (q *runtimeFinalizeTestQueue) ScheduleRuntimeFinalizationRetry(_ context.Context, _ string, code, message string, next time.Time, maxRetries int) (bool, error) {
	q.retries = append(q.retries, runtimeFinalizeRetryCall{code: code, message: message, next: next, maxRetries: maxRetries})
	return q.applied, nil
}

type runtimeFinalizeTestPreparer struct{}

func (runtimeFinalizeTestPreparer) PlanDriveStockWindowTasks(string, []map[string]interface{}) ([]contract.VideoPrepareWindowTaskV1, error) {
	return nil, nil
}

func (runtimeFinalizeTestPreparer) PlanVideoSourceCertificationTasks(string, []map[string]interface{}) ([]contract.VideoSourceCertificationTaskV1, error) {
	return nil, nil
}

func (runtimeFinalizeTestPreparer) EnrichPlanWithSourceCertificates(_ context.Context, plan string, _ []map[string]interface{}) (string, error) {
	return plan, nil
}

func TestSourceCertificationPreparationWorkerPinsSingleWorker(t *testing.T) {
	tasks := map[string]string{"source:a": "task-a", "source:b": "task-b"}
	evidence := []taskattempts.SegmentTiming{
		{TaskID: "task-a", WorkerID: "w-prep", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
		{TaskID: "task-b", WorkerID: "w-prep", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
	}
	if got := sourceCertificationPreparationWorker(tasks, evidence); got != "w-prep" {
		t.Fatalf("prepare worker=%q, want w-prep", got)
	}
}

func TestSourceCertificationPreparationWorkerUsesPlurality(t *testing.T) {
	tasks := map[string]string{"source:a": "task-a", "source:b": "task-b", "source:c": "task-c"}
	evidence := []taskattempts.SegmentTiming{
		{TaskID: "task-a", WorkerID: "w-warm", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
		{TaskID: "task-b", WorkerID: "w-warm", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
		{TaskID: "task-c", WorkerID: "w-other", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
	}
	if got := sourceCertificationPreparationWorker(tasks, evidence); got != "w-warm" {
		t.Fatalf("prepare worker=%q, want plurality holder w-warm", got)
	}
}

func TestSourceCertificationPreparationWorkerRejectsTie(t *testing.T) {
	tasks := map[string]string{"source:a": "task-a", "source:b": "task-b"}
	evidence := []taskattempts.SegmentTiming{
		{TaskID: "task-a", WorkerID: "w-a", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
		{TaskID: "task-b", WorkerID: "w-b", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
	}
	if got := sourceCertificationPreparationWorker(tasks, evidence); got != "" {
		t.Fatalf("prepare worker=%q, want no pin when the CAS is split evenly", got)
	}
}

func TestSourceCertificationPreparationWorkerIgnoresFailedEvidence(t *testing.T) {
	tasks := map[string]string{"source:a": "task-a"}
	evidence := []taskattempts.SegmentTiming{
		{TaskID: "task-a", WorkerID: "w-failed", SourceType: contract.VideoSourceCertificationExecutorID, Status: "failed"},
		{TaskID: "task-a", WorkerID: "w-ok", SourceType: contract.VideoSourceCertificationExecutorID, Status: "succeeded"},
	}
	if got := sourceCertificationPreparationWorker(tasks, evidence); got != "w-ok" {
		t.Fatalf("prepare worker=%q, want successful attempt w-ok", got)
	}
}

func TestApplyAutomaticPreparationPin(t *testing.T) {
	t.Run("sets on empty spec", func(t *testing.T) {
		patch := map[string]interface{}{}
		if !applyAutomaticPreparationPin(patch, map[string]interface{}{}, "w-prep") {
			t.Fatal("automatic pin was not applied")
		}
		if patch[contract.PlacementPinWorkerIDPayloadKey] != "w-prep" || patch[contract.PlacementPinOriginPayloadKey] != contract.PlacementPinOriginPrepareFinalize {
			t.Fatalf("patch=%+v", patch)
		}
	})
	t.Run("operator pin wins", func(t *testing.T) {
		patch := map[string]interface{}{}
		current := map[string]interface{}{contract.PlacementPinWorkerIDPayloadKey: "w-operator"}
		if applyAutomaticPreparationPin(patch, current, "w-prep") {
			t.Fatal("automatic pin overrode an operator pin")
		}
		if len(patch) != 0 {
			t.Fatalf("patch=%+v", patch)
		}
	})
	t.Run("incoming operator pin wins", func(t *testing.T) {
		patch := map[string]interface{}{contract.PlacementPinWorkerIDPayloadKey: "w-operator"}
		if applyAutomaticPreparationPin(patch, map[string]interface{}{}, "w-prep") {
			t.Fatal("automatic pin overrode the runtime operator pin")
		}
		if patch[contract.PlacementPinWorkerIDPayloadKey] != "w-operator" {
			t.Fatalf("patch=%+v", patch)
		}
	})
	t.Run("previous automatic pin is refreshed", func(t *testing.T) {
		patch := map[string]interface{}{}
		current := map[string]interface{}{
			contract.PlacementPinWorkerIDPayloadKey: "w-old",
			contract.PlacementPinOriginPayloadKey:   contract.PlacementPinOriginPrepareFinalize,
		}
		if !applyAutomaticPreparationPin(patch, current, "w-new") {
			t.Fatal("automatic pin was not refreshed")
		}
		if patch[contract.PlacementPinWorkerIDPayloadKey] != "w-new" {
			t.Fatalf("patch=%+v", patch)
		}
	})
}

func TestBindSourceCertificateIdentitiesUsesTypedBindingProjection(t *testing.T) {
	sha := strings.Repeat("a", 64)
	tasks := map[string]contract.VideoSourceCertificationTaskV1{
		"source:identity": {
			Identity: "source:identity",
			AssetIDs: []string{"asset-1"},
			Request: contract.VideoSourceCertificationV1{
				Source: contract.AssetRefV2{DriveFileID: "drive-1"},
			},
		},
	}
	bindings := []map[string]interface{}{{
		"asset_id": "asset-1", "drive_file_id": "drive-1", "sha256": sha,
		"size_bytes": int64(120), "producer_extension": "preserved",
	}}
	certificates := map[string]contract.VideoSourceCertificateV1{
		"source:identity": {SHA256: sha, SizeBytes: 120},
	}

	got, err := bindSourceCertificateIdentities(bindings, tasks, certificates)
	if err != nil {
		t.Fatalf("bindSourceCertificateIdentities: %v", err)
	}
	if got[0]["source_sha256"] != sha || got[0]["size_bytes"] != int64(120) || got[0]["producer_extension"] != "preserved" {
		t.Fatalf("certified binding = %#v", got[0])
	}
}

func TestRuntimeSourceBindingIndexPreservesFirstMatchingBinding(t *testing.T) {
	bindings := []map[string]interface{}{
		{"id": "alias", "drive_file_id": "drive-1"},
		{"asset_id": "asset-1"},
	}
	index := indexRuntimeSourceBindings(bindings)
	matches := index.forSource(bindings, contract.AssetRefV2{AssetID: "asset-1", DriveFileID: "drive-1"})
	if len(matches) != 1 || matches[0]["id"] != "alias" {
		t.Fatalf("first matching binding changed: %#v", matches)
	}
}

func TestBindSourceCertificateIdentitiesRejectsConflictingEvidence(t *testing.T) {
	tasks := map[string]contract.VideoSourceCertificationTaskV1{
		"by-asset": {AssetIDs: []string{"asset-1"}},
		"by-drive": {Request: contract.VideoSourceCertificationV1{Source: contract.AssetRefV2{DriveFileID: "drive-1"}}},
	}
	certificates := map[string]contract.VideoSourceCertificateV1{
		"by-asset": {SHA256: strings.Repeat("a", 64), SizeBytes: 120},
		"by-drive": {SHA256: strings.Repeat("b", 64), SizeBytes: 120},
	}
	bindings := []map[string]interface{}{{"asset_id": "asset-1", "drive_file_id": "drive-1"}}
	if _, err := bindSourceCertificateIdentities(bindings, tasks, certificates); err == nil {
		t.Fatal("conflicting source evidence was accepted")
	}
}

type runtimeFinalizeTestNotifier struct{ jobs []string }

func (n *runtimeFinalizeTestNotifier) NotifyTaskUpdated(_ context.Context, jobID string) {
	n.jobs = append(n.jobs, jobID)
}

type runtimeFinalizeTestExpander struct {
	parent       string
	additions    []taskgraph.ExpandedTask
	dependencies []string
	patch        map[string]interface{}
}

func (e *runtimeFinalizeTestExpander) Extend(_ context.Context, parent string, additions []taskgraph.ExpandedTask, dependencies []string, patch map[string]interface{}) ([]taskgraph.Task, error) {
	e.parent, e.additions, e.dependencies, e.patch = parent, additions, dependencies, patch
	return nil, nil
}

func TestRuntimeFinalizationPublishesArtifactFreeSourceCertification(t *testing.T) {
	profile := contract.CanonicalVideoProfileV1Default
	revision, err := contract.VideoWindowPreparationRevision(profile, contract.CanonicalPreparationQualityPolicyDefault)
	if err != nil {
		t.Fatal(err)
	}
	request := contract.VideoSourceCertificationV1{
		Version:         contract.VideoSourceCertificationVersion,
		Source:          contract.AssetRefV2{AssetID: "source-a", Kind: "video", SHA256: strings.Repeat("a", 64), SizeBytes: 2048},
		OutputProfileID: profile.ProfileID, OutputProfileRevision: revision,
	}
	identity, err := contract.VideoSourceCertificationIdentity(request)
	if err != nil {
		t.Fatal(err)
	}
	expander := &runtimeFinalizeTestExpander{}
	notifier := &runtimeFinalizeTestNotifier{}
	processor := &RuntimeFinalizationProcessor{expander: expander, notifier: notifier}
	task := contract.VideoSourceCertificationTaskV1{Identity: identity, Request: request, AssetIDs: []string{"source-a"}}
	if err := processor.publishSourceCertifications(context.Background(), taskgraph.RuntimeFinalizationCandidate{TaskID: "assembly-a", JobID: "job-a"}, []map[string]interface{}{{"asset_id": "runtime-binding-id", "sha256": strings.Repeat("a", 64), "source_uri": "https://objects.example/source.mp4"}}, []contract.VideoSourceCertificationTaskV1{task}, `{"plan_version":2}`, strings.Repeat("b", 64), nil); err != nil {
		t.Fatal(err)
	}
	if len(expander.additions) != 1 || expander.additions[0].ExecutorID != contract.VideoSourceCertificationExecutorID || len(expander.dependencies) != 1 {
		t.Fatalf("source certification DAG = %+v", expander)
	}
	if _, exists := expander.additions[0].Payload[contract.VideoSourceCertificationPayloadKey]; !exists {
		t.Fatal("source certification request missing from task payload")
	}
	if got := expander.additions[0].Payload["runtime_assets"].([]map[string]interface{}); len(got) != 1 || got[0]["source_uri"] != "https://objects.example/source.mp4" {
		t.Fatalf("source certification runtime locator = %#v, want matching signed HTTPS source", expander.additions[0].Payload["runtime_assets"])
	}
	if _, exists := expander.additions[0].Payload["outputs"]; exists {
		t.Fatal("artifact-free source task unexpectedly declares outputs")
	}
	if expander.patch[runtimeSourceCertTasksKey] == nil || expander.patch["runtime_assets_pending"] != true || len(notifier.jobs) != 1 {
		t.Fatalf("source certification finalization patch = %+v", expander.patch)
	}
}

func TestRuntimeFinalizationProcessorCommitsBeforeNotifying(t *testing.T) {
	store := &runtimeFinalizeTestSpecStore{payload: map[string]interface{}{
		"runtime_assets_pending":                  true,
		contract.PayloadKeyCompiledRenderPlanJSON: `{"plan_version":2,"assets":[]}`,
		runtimeFinalizeStatusKey:                  runtimeFinalizeQueued,
		runtimeFinalizeRequestKey: map[string]interface{}{
			"idempotency_key": "finalize-1",
			"runtime_assets":  []interface{}{},
			"runtime_payload": map[string]interface{}{"render_quality": "high"},
		},
	}}
	notifier := &runtimeFinalizeTestNotifier{}
	processor := &RuntimeFinalizationProcessor{
		queue:     &runtimeFinalizeTestQueue{},
		specs:     store,
		finalizer: store,
		assets:    runtimeFinalizeTestPreparer{},
		notifier:  notifier,
	}
	if err := processor.processOne(context.Background(), taskgraph.RuntimeFinalizationCandidate{TaskID: "task-1", JobID: "job-1"}); err != nil {
		t.Fatalf("processOne: %v", err)
	}
	if store.payload[runtimeFinalizeStatusKey] != runtimeFinalizeSucceeded {
		t.Fatalf("finalization status = %v, want %s", store.payload[runtimeFinalizeStatusKey], runtimeFinalizeSucceeded)
	}
	if store.payload["runtime_assets_pending"] != false {
		t.Fatalf("runtime_assets_pending = %v, want false", store.payload["runtime_assets_pending"])
	}
	if store.payload["runtime_finalize_idempotency_key"] != "finalize-1" {
		t.Fatalf("idempotency key = %v", store.payload["runtime_finalize_idempotency_key"])
	}
	if value, ok := store.payload[runtimeFinalizeCompletedAtKey].(string); !ok || value == "" {
		t.Fatalf("finalize completion timestamp = %v, want RFC3339 timestamp", store.payload[runtimeFinalizeCompletedAtKey])
	} else if _, err := time.Parse(time.RFC3339Nano, value); err != nil {
		t.Fatalf("finalize completion timestamp %q is invalid: %v", value, err)
	}
	if store.executorID != contract.VideoAssemblyCopyExecutorID {
		t.Fatalf("final executor = %q, want %q", store.executorID, contract.VideoAssemblyCopyExecutorID)
	}
	if _, exists := store.payload[runtimeFinalizeRequestKey]; exists {
		t.Fatal("completed durable request was not cleared")
	}
	if len(notifier.jobs) != 1 || notifier.jobs[0] != "job-1" {
		t.Fatalf("notifications = %v, want [job-1]", notifier.jobs)
	}
}

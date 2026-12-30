package store

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"velox-shared/contract"
)

func TestReconcileFailedAssemblyJobIsAtomicAndIdempotent(t *testing.T) {
	ctx := context.Background()
	db := newTestPipelineRunStore(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO jobs(job_id,status,revision,max_retries,created_at,updated_at,failed_at,failed_by,migrated_at) VALUES('job-admin-recovery','FAILED',7,3,?,?,?,'worker',?)`, now, now, now, now); err != nil {
		t.Fatal(err)
	}
	versionedAssemblyExecutorID := contract.VideoAssemblyCopyExecutorID + "@1"
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO tasks(task_id,job_id,executor_id,status,revision,attempt_count,worker_id,lease_id,created_at,updated_at,completed_at,depends_on) VALUES('task-admin-recovery','job-admin-recovery',?,'FAILED',4,4,'worker-1','lease-1',?,?,?,'[]')`, versionedAssemblyExecutorID, now, now, now); err != nil {
		t.Fatal(err)
	}
	planJSON := retryTestPlan(t)
	planHash := sha256.Sum256([]byte(planJSON))
	payload, err := json.Marshal(map[string]interface{}{
		contract.PayloadKeyCompiledRenderPlanJSON: planJSON,
		contract.PayloadKeyCompiledRenderPlanSHA:  hex.EncodeToString(planHash[:]),
		"runtime_assets_pending":                  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `UPDATE jobs SET request_json=? WHERE job_id='job-admin-recovery'`, string(payload)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO task_specs(task_id,executor_id,payload_json,created_at) VALUES('task-admin-recovery',?,?,?)`, versionedAssemblyExecutorID, string(payload), now); err != nil {
		t.Fatal(err)
	}
	var plan contract.CompiledRenderPlanV2
	if err := json.Unmarshal([]byte(planJSON), &plan); err != nil {
		t.Fatal(err)
	}
	certificateJSON, err := json.Marshal(plan.Assets[1].SourceCertificate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO video_source_certificates(source_reference,source_sha256,source_size_bytes,profile_revision,certificate_json,created_at) VALUES('video',?,?, ?,?,?)`, plan.Assets[1].SHA256, plan.Assets[1].SizeBytes, plan.Assets[1].SourceCertificate.PreparationRevision, string(certificateJSON), now); err != nil {
		t.Fatalf("insert source certificate: %v", err)
	}
	if err := db.RecordWorkerAssetMediaEvidence(ctx, WorkerAssetMediaEvidence{
		AssetID: "audio", WorkerID: "worker-1", SHA256: strings.Repeat("a", 64), SizeBytes: 10,
		Kind: "audio", DurationUS: 1_000_000, Format: "mov,mp4", AudioCodec: "aac", HasAudio: true,
		AudioSampleRateHz: 48000, AudioChannels: 2, AudioTrackCount: 1,
		MetadataVerified: true, ProbeStatus: "VERIFIED",
	}); err != nil {
		t.Fatalf("insert worker audio evidence: %v", err)
	}
	for i, sha := range []string{strings.Repeat("a", 64), strings.Repeat("b", 64)} {
		assetKey := "sha256:" + sha
		// Transfer rows are scoped to the job's own task: recovery must never
		// adopt a download recorded for another job that shares the same SHA.
		if _, err := db.DB().ExecContext(ctx, `INSERT INTO worker_asset_downloads(worker_id,asset_key,asset_id,sha256,state,attempt,received_at,hash_verified,task_id) VALUES('worker-1',?,?,?,'CACHE_HIT',1,?,1,'task-admin-recovery')`, assetKey, sha, sha, now); err != nil {
			t.Fatalf("insert verified worker cache row %d: %v", i, err)
		}
	}
	oldManifest := strings.Repeat("c", 64)
	for _, asset := range plan.Assets {
		if asset.AssetID == plan.FinalAudio.AssetID {
			continue
		}
		if _, err := db.DB().ExecContext(ctx, `INSERT INTO job_required_assets(job_id,asset_id,sha256,size_bytes,kind,paths_json,manifest_sha256,created_at) VALUES(?,?,?,?,?,'[]',?,?)`, "job-admin-recovery", asset.AssetID, strings.ToLower(asset.SHA256), asset.SizeBytes, asset.Kind, oldManifest, now); err != nil {
			t.Fatalf("insert original required asset %s: %v", asset.AssetID, err)
		}
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO job_required_assets(job_id,asset_id,sha256,size_bytes,kind,paths_json,manifest_sha256,created_at) VALUES(?,?,?,?,?,'[]',?,?)`, "job-admin-recovery", plan.FinalAudio.AssetID, strings.ToLower(plan.FinalAudio.SHA256), plan.FinalAudio.SizeBytes, "final_audio", oldManifest, now); err != nil {
		t.Fatalf("insert original final audio manifest: %v", err)
	}

	request := AdminAssemblyRecoveryRequest{
		JobID: "job-admin-recovery", RequestID: "request-admin-recovery", ExpectedRevision: 7,
		ActorID: "admin", Reason: "retry after certified worker contract update",
	}
	_, signingKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	request.IssuePlanReceipt = func(plan *contract.CompiledRenderPlanV2) (*contract.CertifiedPlanReceiptV1, error) {
		receipt, receiptErr := contract.NewCertifiedPlanReceiptV1(plan, "1.0.0", "test-master-key", time.Now().UTC().Add(5*time.Minute), signingKey)
		return &receipt, receiptErr
	}
	preparedPlan := false
	request.PreparePlan = func(plan *contract.CompiledRenderPlanV2) error {
		preparedPlan = true
		return nil
	}
	result, err := db.ReconcileFailedAssemblyJob(ctx, request)
	if err != nil {
		t.Fatalf("ReconcileFailedAssemblyJob: %v", err)
	}
	if result.JobID != request.JobID || result.TaskID != "task-admin-recovery" || result.Status != "PENDING" || result.Replayed || result.PlanSHA256 == "" || result.RequiredAssets != 2 {
		t.Fatalf("unexpected result: %+v", result)
	}
	var jobStatus, taskStatus string
	var taskRevision int
	if err := db.DB().QueryRowContext(ctx, `SELECT status FROM jobs WHERE job_id=?`, request.JobID).Scan(&jobStatus); err != nil {
		t.Fatal(err)
	}
	if err := db.DB().QueryRowContext(ctx, `SELECT status,revision FROM tasks WHERE task_id=?`, result.TaskID).Scan(&taskStatus, &taskRevision); err != nil {
		t.Fatal(err)
	}
	if jobStatus != "PENDING" || taskStatus != "READY" || taskRevision != 5 {
		t.Fatalf("recovery states job=%s task=%s revision=%d", jobStatus, taskStatus, taskRevision)
	}
	if !preparedPlan {
		t.Fatal("recovery did not prepare the finalized plan before signing")
	}
	var recoveredPayload string
	if err := db.DB().QueryRowContext(ctx, `SELECT payload_json FROM task_specs WHERE task_id=?`, result.TaskID).Scan(&recoveredPayload); err != nil {
		t.Fatal(err)
	}
	var recoveredSpec map[string]any
	if err := json.Unmarshal([]byte(recoveredPayload), &recoveredSpec); err != nil || recoveredSpec["runtime_assets_pending"] != false || recoveredSpec[contract.PayloadKeyCertifiedPlanReceipt] == nil {
		t.Fatalf("runtime asset wait state was not cleared: payload=%s err=%v", recoveredPayload, err)
	}
	if recoveredSpec[contract.PayloadKeyCompiledRenderPlanJSON] != planJSON || recoveredSpec[contract.PayloadKeyCompiledRenderPlanSHA] != contract.HashCompiledPlanV2([]byte(planJSON)) {
		t.Fatalf("recovered spec does not persist the finalized compiled plan: payload=%s", recoveredPayload)
	}
	var requiredCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM job_required_assets WHERE job_id=?`, request.JobID).Scan(&requiredCount); err != nil || requiredCount != 2 {
		t.Fatalf("durable required asset manifest count=%d err=%v", requiredCount, err)
	}
	var manifestCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(DISTINCT manifest_sha256) FROM job_required_assets WHERE job_id=? AND manifest_sha256=?`, request.JobID, result.PlanSHA256).Scan(&manifestCount); err != nil || manifestCount != 1 {
		t.Fatalf("recovery did not atomically update the asset manifest: count=%d err=%v", manifestCount, err)
	}
	var refCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM job_asset_refs WHERE job_id=?`, request.JobID).Scan(&refCount); err != nil || refCount != 2 {
		t.Fatalf("reconciled transfer references=%d err=%v", refCount, err)
	}
	var auditCount int
	if err := db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_events WHERE request_id=? AND action='admin_job_assembly_reconciled'`, request.RequestID).Scan(&auditCount); err != nil {
		t.Fatal(err)
	}
	if auditCount != 1 {
		t.Fatalf("audit events=%d, want one", auditCount)
	}

	replayed, err := db.ReconcileFailedAssemblyJob(ctx, request)
	if err != nil || !replayed.Replayed || replayed.TaskID != result.TaskID {
		t.Fatalf("idempotent replay = %+v, %v", replayed, err)
	}
	request.RequestID = "request-admin-recovery-stale-revision"
	if _, err := db.ReconcileFailedAssemblyJob(ctx, request); !errors.Is(err, ErrAdminAssemblyRecoveryNotEligible) {
		t.Fatalf("stale status/revision must not requeue twice, got %v", err)
	}
}

func TestAdminRecoveryPlanMatchesCertifiedEnrichment(t *testing.T) {
	var accepted contract.CompiledRenderPlanV2
	if err := json.Unmarshal([]byte(retryTestPlan(t)), &accepted); err != nil {
		t.Fatal(err)
	}
	finalized := accepted
	finalized.Assets = append([]contract.AssetRefV2(nil), accepted.Assets...)
	for i := range finalized.Assets {
		asset := &finalized.Assets[i]
		if asset.Kind != "video" {
			continue
		}
		asset.SourceCertificate = nil
		asset.ProfileID, asset.FrameCount, asset.Width, asset.Height = "", 0, 0, 0
		asset.FirstFrameKeyframe, asset.ClosedGOP, asset.ExtradataSHA256 = false, false, ""
		asset.DurationUS = 0
	}
	if !adminRecoveryPlanMatchesAccepted(&finalized, &accepted) {
		t.Fatal("an accepted producer plan must match its persisted certified video enrichment")
	}
	changedTimeline := accepted
	changedTimeline.VideoTracks = append([]contract.VideoTrackV2(nil), accepted.VideoTracks...)
	changedTimeline.VideoTracks[0].Segments = append([]contract.VideoSegmentV2(nil), accepted.VideoTracks[0].Segments...)
	changedTimeline.VideoTracks[0].Segments[0].TimelineStartFrame++
	if adminRecoveryPlanMatchesAccepted(&changedTimeline, &accepted) {
		t.Fatal("recovery must reject changed editorial timeline data")
	}
}

func TestIsRecoveryPreparedVideoAcceptsWorkerProbedCanonicalFragmentsWithoutExtradataField(t *testing.T) {
	asset := contract.AssetRefV2{
		AssetID: "final-fragment-prepared", Kind: "video", ProfileID: contract.CanonicalVideoProfileIDV1,
		FrameCount: 912, DurationUS: 38_000_000, Width: 1920, Height: 1080,
		FirstFrameKeyframe: true, ClosedGOP: true,
	}
	if !isRecoveryPreparedVideo(asset, contract.CanonicalVideoProfileIDV1) {
		t.Fatal("a canonical prepared fragment with independently probed media metadata should not require an extradata field in the persisted plan")
	}
	asset.ProfileID = "unregistered-profile"
	if isRecoveryPreparedVideo(asset, contract.CanonicalVideoProfileIDV1) {
		t.Fatal("prepared fragment must use the exact registered output profile")
	}
}

func TestReconcileFailedAssemblyJobRefusesActiveTask(t *testing.T) {
	ctx := context.Background()
	db := newTestPipelineRunStore(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO jobs(job_id,status,revision,max_retries,created_at,updated_at,migrated_at) VALUES('job-admin-active','FAILED',1,3,?,?,?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, `INSERT INTO tasks(task_id,job_id,executor_id,status,created_at,updated_at,depends_on) VALUES('task-admin-active','job-admin-active',?,'RUNNING',?,?,'[]')`, contract.VideoAssemblyCopyExecutorID, now, now); err != nil {
		t.Fatal(err)
	}
	request := AdminAssemblyRecoveryRequest{JobID: "job-admin-active", RequestID: "request-admin-active", ExpectedRevision: 1, ActorID: "admin", Reason: "safety check"}
	if _, err := db.ReconcileFailedAssemblyJob(ctx, request); !errors.Is(err, ErrAdminAssemblyRecoveryNotEligible) {
		t.Fatalf("active task must block recovery, got %v", err)
	}
}

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"velox-server/internal/app"
	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-server/internal/creatorflow"
	"velox-server/internal/deliveries"
	deliveryProviders "velox-server/internal/deliveries/providers"
	"velox-server/internal/forwarding"
	"velox-server/internal/handlers/server/api"
	"velox-server/internal/jobs/enqueue"
	"velox-server/internal/logging"
	"velox-server/internal/observability"
	"velox-server/internal/remoteengine"
	"velox-server/internal/store"
	"velox-server/internal/workers"
)

// workerRegistryAdapter adapts *workers.Registry to the
// observability.WorkerReader interface, converting Worker
// structs to map[string]any.
type workerRegistryAdapter struct {
	reg   *workers.Registry
	store *store.SQLiteStore
}

// sqliteJobInspectionAdapter exposes the already persisted job read models
// through observability's backend-neutral contract. It is intentionally an
// adapter at the composition root: the observability package must not import
// SQLite or leak raw database rows into its API.
type sqliteJobInspectionAdapter struct {
	store *store.SQLiteStore
}

type sqliteLiveAttemptAdapter struct {
	store *store.SQLiteStore
}

// sqliteAssetProgressAdapter bridges the store-level admin query to the
// observability AssetProgressReader contract.
type sqliteAssetProgressAdapter struct {
	store *store.SQLiteStore
}

func (a *sqliteAssetProgressAdapter) ListAssetDownloadProgressForJob(ctx context.Context, jobID string) ([]observability.AssetProgressView, error) {
	rows, err := a.store.ListAssetDownloadProgressForJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	out := make([]observability.AssetProgressView, 0, len(rows))
	for _, r := range rows {
		out = append(out, observability.AssetProgressView{
			JobID:           r.JobID,
			WorkerID:        r.WorkerID,
			AssetKey:        r.AssetKey,
			AssetID:         r.AssetID,
			Role:            r.Role,
			State:           r.State,
			BytesDownloaded: r.BytesDownloaded,
			BytesTotal:      r.BytesTotal,
			BytesPerSecond:  r.BytesPerSecond,
			ETASeconds:      r.ETASeconds,
			Attempt:         r.Attempt,
			CacheHit:        r.CacheHit,
			UpdatedAt:       r.UpdatedAt,
			HTTPStatus:      r.HTTPStatus,
			ContentRange:    r.ContentRange,
			SHA256:          r.SHA256,
			HashVerified:    r.HashVerified,
			ErrorCode:       r.ErrorCode,
			ErrorDetail:     r.ErrorDetail,
			TaskID:          r.TaskID,
		})
	}
	return out, nil
}

var _ observability.AssetProgressReader = (*sqliteAssetProgressAdapter)(nil)

func deliveryRetryCount(attempts int) int {
	if attempts <= 1 {
		return 0
	}
	return attempts - 1
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (a *sqliteLiveAttemptAdapter) GetWorkerTaskRuntimeByJob(ctx context.Context, jobID string) (*observability.LiveAttempt, error) {
	row, err := a.store.GetWorkerTaskRuntimeByJob(ctx, jobID)
	return liveAttemptFromRuntimeRow(row, err)
}

func (a *sqliteLiveAttemptAdapter) GetWorkerTaskRuntimeByTask(ctx context.Context, taskID, jobID string) (*observability.LiveAttempt, error) {
	row, err := a.store.GetWorkerTaskRuntimeByTask(ctx, taskID, jobID)
	return liveAttemptFromRuntimeRow(row, err)
}

func liveAttemptFromRuntimeRow(row *store.WorkerTaskRuntimeRow, err error) (*observability.LiveAttempt, error) {
	if err != nil || row == nil {
		return nil, err
	}
	return &observability.LiveAttempt{
		TaskID: row.TaskID, JobID: row.JobID, AttemptID: row.AttemptID,
		AttemptNumber: row.AttemptNumber, WorkerID: row.WorkerID, LeaseID: row.LeaseID,
		RuntimeStatus: row.RuntimeStatus, WorkerConnectionState: row.WorkerConnectionState,
		ProgressPercent: row.ProgressPercent,
		ProgressPhase:   row.ProgressPhase, CurrentScene: row.CurrentScene,
		TotalScenes: row.TotalScenes, CurrentSegment: row.CurrentSegment,
		TotalSegments: row.TotalSegments, FramesEncoded: row.FramesEncoded,
		FramesDecoded: row.FramesDecoded, FramesComposited: row.FramesComposited,
		FFmpegSpeedX: row.FFmpegSpeedX, ElapsedMS: row.ElapsedMS,
		CumulativeMetrics: row.CumulativeMetrics, CanonicalAttemptEvents: row.CanonicalAttemptEvents,
		AttemptMilestones: row.AttemptMilestones,
		StartedAt:         row.StartedAt, LastProgressAt: row.LastProgressAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

var _ observability.LiveAttemptReader = (*sqliteLiveAttemptAdapter)(nil)
var _ observability.LiveAttemptTaskReader = (*sqliteLiveAttemptAdapter)(nil)

func (a *sqliteJobInspectionAdapter) ListJobEvents(ctx context.Context, jobID string, limit int) ([]observability.JobEvent, error) {
	rows, err := a.store.ListJobEvents(jobID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]observability.JobEvent, 0, len(rows))
	for _, row := range rows {
		out = append(out, observability.JobEvent{
			Timestamp: row.Timestamp,
			JobID:     row.JobID,
			Event:     row.Event,
			Payload:   observability.DecodeJobEventPayload(row.RawJSON),
		})
	}
	// job_events contains the legacy/operator lifecycle journal. The detailed
	// worker/master timeline is canonical in task_execution_events; expose both
	// projections through the same inspect response so operators do not need to
	// correlate a second endpoint or inspect worker logs.
	executionRows, err := a.store.ListExecutionEventsByJob(ctx, jobID, limit)
	if err != nil {
		return nil, err
	}
	for _, row := range executionRows {
		payload := observability.DecodeJobEventPayload(row.Metadata)
		if payload == nil {
			payload = map[string]any{}
		}
		payload["attempt_id"] = row.AttemptID
		payload["event_index"] = row.EventIndex
		payload["origin"] = row.Origin
		payload["scope"] = row.Scope
		payload["status"] = row.Status
		if row.StartedAt != "" {
			payload["started_at"] = row.StartedAt
		}
		if row.CompletedAt != "" {
			payload["completed_at"] = row.CompletedAt
		}
		out = append(out, observability.JobEvent{Timestamp: row.Timestamp, JobID: row.JobID, Event: row.Event, Payload: payload})
	}
	return out, nil
}

func (a *sqliteJobInspectionAdapter) ListArtifacts(_ context.Context, jobID string, limit int) ([]observability.ArtifactSnapshot, error) {
	rows, err := a.store.GetArtifactsByJob(jobID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]observability.ArtifactSnapshot, 0, len(rows))
	for _, row := range rows {
		out = append(out, observability.ArtifactSnapshot{
			ID: row.ID, Type: row.Type, Status: row.Status, SHA256: row.SHA256,
			SizeBytes: row.SizeBytes, DurationSeconds: row.DurationSeconds,
			MimeType: row.MimeType, CreatedAt: row.CreatedAt, VerifiedAt: row.VerifiedAt,
		})
	}
	return out, nil
}

func (a *sqliteJobInspectionAdapter) ListDeliveries(_ context.Context, jobID string) ([]observability.DeliverySnapshot, error) {
	rows, err := a.store.Delivery().ListJobDeliveriesByJob(jobID)
	if err != nil {
		return nil, err
	}
	out := make([]observability.DeliverySnapshot, 0, len(rows))
	for _, row := range rows {
		out = append(out, observability.DeliverySnapshot{
			DeliveryID: row.DeliveryID, ArtifactID: row.ArtifactID,
			DestinationID: row.DestinationID, Status: string(row.Status),
			RemoteID: row.RemoteID, RemoteURL: row.RemoteURL,
			AttemptCount: row.AttemptCount, RetryCount: deliveryRetryCount(row.AttemptCount), MaxAttempts: row.MaxAttempts,
			LastError: row.LastError, LastErrorMessage: row.LastErrorMessage,
			QueuedAt: firstNonEmptyString(row.QueuedAt, row.CreatedAt), StartedAt: row.StartedAt,
			CompletedAt: row.CompletedAt,
		})
	}
	return out, nil
}

var _ observability.JobInspectionReader = (*sqliteJobInspectionAdapter)(nil)

func (a *workerRegistryAdapter) ListWorkers() ([]map[string]any, error) {
	if a.reg == nil {
		if a.store != nil {
			return a.store.ListWorkers()
		}
		return nil, nil
	}
	infos := a.reg.List(context.Background())
	if len(infos) == 0 && a.store != nil {
		return a.store.ListWorkers()
	}
	out := make([]map[string]any, len(infos))
	for i, info := range infos {
		targetDigest := ""
		if a.store != nil {
			// The read model's DesiredDigest is the control-plane intent
			// ("what the fleet wants") — the ONLY source for target_digest.
			// deployment_records is audit history: a newer FAILED rollout
			// keeps the FAILED target as the latest journal row while the
			// read model still shows the true desired digest as drift, so
			// reconstructing from history would LIE about current state.
			state, err := a.store.GetWorkerDeploymentState(context.Background(), info.WorkerID.String())
			if err != nil && !errors.Is(err, store.ErrWorkerDeploymentStateNotFound) {
				return nil, fmt.Errorf("load deployment state for worker %s: %w", info.WorkerID, err)
			}
			if state != nil {
				targetDigest = state.DesiredDigest
			}
		}
		out[i] = map[string]any{
			// WorkerID is a typed identity value. Observability's map
			// boundary intentionally exposes its canonical string form so
			// downstream aggregation can index workers consistently.
			"worker_id":         string(info.WorkerID),
			"worker_name":       info.WorkerName,
			"status":            info.ConnectionStatus,
			"last_heartbeat":    info.LastHB,
			"engine_version":    info.EngineVersion,
			"code_version":      info.CodeVersion,
			"worker_class":      info.Class,
			"current_job":       info.CurrentJob,
			"connection_status": info.ConnectionStatus,
			"health":            info.Health,
			"health_state":      info.HealthState,
			"image_digest":      info.ImageDigest,
			"target_digest":     targetDigest,
			"readiness":         info.Readiness,
			"metrics":           info.Metrics,
		}
	}
	return out, nil
}

func (a *workerRegistryAdapter) GetWorker(workerID string) (map[string]any, error) {
	if a.reg == nil {
		return nil, fmt.Errorf("worker registry not available")
	}
	info := a.reg.GetWorker(context.Background(), workerID)
	if info == nil {
		return nil, nil
	}
	targetDigest := ""
	if a.store != nil {
		// Same read-model contract as ListWorkers: desired_digest (intent),
		// never a reconstruction from the deployment_records journal.
		state, err := a.store.GetWorkerDeploymentState(context.Background(), info.WorkerID.String())
		if err != nil && !errors.Is(err, store.ErrWorkerDeploymentStateNotFound) {
			return nil, fmt.Errorf("load deployment state for worker %s: %w", info.WorkerID, err)
		}
		if state != nil {
			targetDigest = state.DesiredDigest
		}
	}
	return map[string]any{
		"worker_id":         string(info.WorkerID),
		"worker_name":       info.WorkerName,
		"status":            info.ConnectionStatus,
		"last_heartbeat":    info.LastHB,
		"engine_version":    info.EngineVersion,
		"code_version":      info.CodeVersion,
		"worker_class":      info.Class,
		"current_job":       info.CurrentJob,
		"connection_status": info.ConnectionStatus,
		"health":            info.Health,
		"health_state":      info.HealthState,
		"image_digest":      info.ImageDigest,
		"target_digest":     targetDigest,
		"readiness":         info.Readiness,
		"metrics":           info.Metrics,
	}, nil
}

// deliveryPlanResolverAdapter bridges the concrete
// *deliveries.SQLiteDeliveryPlanResolver to the enqueue.PlanResolver
// interface. The two layers (enqueue and deliveries) intentionally do not
// import each other — the enqueue package defines a minimal local
// PlanResolver contract to avoid an import cycle and to keep the
// precondition testable in isolation. The adapter is the single bridge
// at the composition root; it converts deliveries.PlanContext into the
// minimal enqueue.PlanDestination (only the fields the precondition
// needs: DestinationID, Priority, RetryBudget). Backoff and AcquiredAt
// are dropped because the enqueue precondition does not consume them.
type deliveryPlanResolverAdapter struct {
	inner *deliveries.SQLiteDeliveryPlanResolver
}

func (a *deliveryPlanResolverAdapter) ResolvePlan(ctx context.Context, jobID, artifactID string) (*enqueue.ResolvedPlan, error) {
	if a == nil || a.inner == nil {
		return nil, nil
	}
	plan, err := a.inner.ResolvePlan(ctx, jobID, artifactID)
	if err != nil {
		return nil, err
	}
	if plan == nil {
		return nil, nil
	}
	out := &enqueue.ResolvedPlan{JobID: plan.JobID}
	for _, d := range plan.Destinations {
		out.Destinations = append(out.Destinations, enqueue.PlanDestination{
			DestinationID: d.DestinationID,
			Priority:      d.Priority,
			RetryBudget:   d.RetryBudget,
		})
	}
	return out, nil
}

// moduleDeps holds the module-level components built at bootstrap
// (Drive and Ansible) plus the asset-level services that depend
// on them.
//
// PR 1: the canonical Job+Task writer (store.AtomicJobTaskCreator) is
// NOT stored on moduleDeps. buildTasks already constructs one in
// taskDeps.AtomicCreator; the only job-write caller is
// creatorflow.CreateJobWithPlan (canonical POST /api/v1/jobs) which
// threads the writer from taskDeps directly. Two separate writer
// instances pointed at the same *SQLiteStore would be a stateless
// duplicate — we share the single instance owned by buildTasks.
type moduleDeps struct {
	Registry           *app.Registry
	Health             *app.HealthModule
	Drive              *app.DriveModule
	Ansible            *app.AnsibleModule
	Workers            *app.WorkersModule
	AssetService       *voiceoverassets.AssetService
	Enqueuer           *enqueue.Enqueuer
	DeliveryRunner     *deliveries.DeliveryRunner
	DriveRelay         *deliveryProviders.DriveStreamRelay
	ForwardingRunner   *forwarding.CreatorForwardingRunner
	RemoteEngineClient *remoteengine.Client
}

// buildModules creates all Gin modules, the asset service (which needs
// the Drive service), the enqueuer, the delivery registry + runner, and
// registers everything into an app.Registry.
//
// The returned moduleDeps carries the per-module pointers so the caller
// can wire them into the serverDeps compat path and the supervisor.
func buildModules(cfg *config.Config, p *persistenceDeps, j *jobsDeps, w *workerDeps, a *assetDeps, t *taskDeps) (*moduleDeps, error) {
	registry := app.NewRegistry()
	auth := api.AdminAuthMiddleware(cfg)

	driveMod, err := app.NewDriveModule(cfg, p.SQLite)
	if err != nil {
		return nil, fmt.Errorf("bootstrap: drive module: %w", err)
	}
	var driveSvc voiceoverassets.DriveDownloader
	if driveMod != nil {
		if svc := driveMod.Service(); svc != nil {
			driveSvc = svc
		}
	}
	assets := buildAssetComposition(cfg, p, driveSvc)
	enqueuer, socialCfg, err := buildEnqueuer(cfg, p, j, t, assets)
	if err != nil {
		return nil, err
	}
	healthMod, workersModule, err := registerServerModules(cfg, auth, p, j, w, t, registry, driveMod, assets, enqueuer)
	if err != nil {
		return nil, err
	}
	delivery, err := buildDeliveryComposition(cfg, p, driveMod, socialCfg)
	if err != nil {
		return nil, err
	}
	var fwdRunner *forwarding.CreatorForwardingRunner
	var reClient *remoteengine.Client
	if cfg.Render.RemoteEngineURL != "" {
		reClient = remoteengine.NewClient(remoteengine.Config{
			URL:       cfg.Render.RemoteEngineURL,
			Token:     cfg.Render.RemoteEngineToken,
			TimeoutMS: cfg.Render.RemoteEngineTimeoutMS,
			Retries:   cfg.Render.RemoteEngineRetries,
		})
		fwdRunner = forwarding.NewCreatorForwardingRunner(
			forwarding.DefaultRunnerConfig(),
			p.SQLite.Forwarding(),
			reClient,
			enqueuer,
			fmt.Sprintf("cf-runner-%d", time.Now().UnixNano()),
		)
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] CreatorForwardingRunner initialized (remote_engine=%s)", cfg.Render.RemoteEngineURL)
	}
	return &moduleDeps{
		Registry:           registry,
		Health:             healthMod,
		Drive:              driveMod,
		Workers:            workersModule,
		AssetService:       assets.Service,
		Enqueuer:           enqueuer,
		DeliveryRunner:     delivery.Runner,
		DriveRelay:         delivery.DriveRelay,
		ForwardingRunner:   fwdRunner,
		RemoteEngineClient: reClient,
	}, nil
}

// The static anchor complements the live runtime wiring of
// moduleDeps.CreatorFlowPlanWriter above so the creator-flow payload path
// surface area is reachable both at compile time (these symbols) and at
// runtime (the field populated by buildModules).
var (
	_ = creatorflow.CreateJobWithPlan // canonical Job+Task creation entry point
	_ = creatorflow.New               // constructor symmetry
	_ creatorflow.RenderPlan          // typed input contract; consumed by canonical POST /api/v1/jobs
	_ = store.NewAtomicJobTaskCreator // canonical writer (also bound dynamically above)
)

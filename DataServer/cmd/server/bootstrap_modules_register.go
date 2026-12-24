package main

import (
	"context"

	"github.com/gin-gonic/gin"

	"velox-server/internal/app"
	"velox-server/internal/config"
	validationhandlers "velox-server/internal/handlers/remote/workers/validation"
	"velox-server/internal/handlers/server/api"
	"velox-server/internal/jobs/enqueue"
	"velox-server/internal/logging"
	"velox-server/internal/observability"
)

func registerServerModules(
	cfg *config.Config,
	auth gin.HandlerFunc,
	p *persistenceDeps,
	j *jobsDeps,
	w *workerDeps,
	t *taskDeps,
	registry *app.Registry,
	driveMod *app.DriveModule,
	assets *assetComposition,
	enqueuer *enqueue.Enqueuer,
) (*app.HealthModule, *app.WorkersModule, error) {
	_ = enqueuer
	_ = assets
	// ── Register modules ────────────────────────────────────────────
	healthMod := app.NewHealthModule()
	registry.Register(healthMod)
	workersModule := app.NewWorkersModule(cfg, w.Registry, w.Lifecycle, w.UpdateHandler, auth, assets.Service, p.BlobStore, driveMod.Service())
	if p.SQLite != nil {
		workersModule.SetValidationHandler(validationhandlers.NewHandler(validationhandlers.NewValidationStore(p.SQLite)))
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Worker validation repository and canonical routes wired")
		reader := api.NewSQLDBReader(p.SQLite.DB())
		if reader != nil {
			workersModule.SetMetricsHandler(api.NewMetricsHandler(reader.Metrics))
			workersModule.SetSessionsHandler(api.NewSessionsHandler(reader.Sessions))
			workersModule.SetEventsHandler(api.NewEventsHandler(reader.Events))
			logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Worker metrics/sessions/events read endpoints registered")
		}
	}
	registry.Register(workersModule)
	registry.Register(driveMod)

	ansibleMod := app.NewAnsibleModule(cfg, cfg.Runtime.DataDir, auth, p.SQLite)
	registry.Register(ansibleMod)

	// ── Observability REST API ─────────────────────────────────────
	if t.Observability != nil {
		workerReader := &workerRegistryAdapter{reg: w.Registry, store: p.SQLite}
		obsSvc := t.Observability.WithJobs(j.Repository).WithJobWriter(j.Repository).WithWorkers(workerReader).
			WithJobInspection(&sqliteJobInspectionAdapter{store: p.SQLite}).
			WithLiveAttempts(&sqliteLiveAttemptAdapter{store: p.SQLite}).
			WithAssetProgress(&sqliteAssetProgressAdapter{store: p.SQLite}).
			// Durable twin of velox_prefetch_failures_total: the runtime
			// PrefetchFailureSpike rule reads the event journal, not the
			// metrics registry.
			WithPrefetchFailures(p.SQLite)
		registry.Register(observability.NewModule(obsSvc, api.AdminAuthMiddleware(cfg)))
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Observability REST API registered")
	}

	return healthMod, workersModule, nil
}

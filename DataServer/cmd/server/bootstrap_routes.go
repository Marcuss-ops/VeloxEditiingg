package main

// Route dependency composition for the master HTTP surface.

import (
	workerhandlersuploads "velox-server/internal/handlers/remote/workers/uploads"
	instaedithandler "velox-server/internal/handlers/server/instaedit"
	"velox-server/internal/handlers/server/pipeline"
	velmetrics "velox-server/internal/metrics"
	"velox-server/internal/performance"
	"velox-server/internal/store"
)

// routerBundle assembles the per-route dependency sets from the
// build* return values. Kept as a method on appComponents (rather
// than free-standing) so the next time a new build* helper adds a
// per-route dep, the only place to wire it is in this method.
func (c *appComponents) routerBundle() RouterBundle {
	chunkedHandler := workerhandlersuploads.NewChunkedUploadHandler(c.assets.ChunkedUploadSvc)
	chunkedHandler.SetDriveStreamRelay(c.modules.DriveRelay)
	var benchmarkRenderer performance.RenderRunner
	if c.fleet != nil {
		benchmarkRenderer = c.fleet.BenchmarkRenderer
	}
	return RouterBundle{
		Fleet: FleetRouteDeps{
			// The Handler wraps FleetDep.Controller via the
			// ControllerAudit interface seam defined in
			// internal/handlers/server/api/admin_operations_handler.go;
			// nil-tolerant below (registerFleetOperationsRoutes
			// logs+skips when handler=nil).
			Handler: c.fleet.getHandler(),
		},
		Pipeline: PipelineRouteDeps{
			Cfg:            c.cfg,
			Enqueuer:       c.modules.Enqueuer,
			SQLiteStore:    c.persistence.SQLite,
			BlobStore:      c.assets.BlobStore,
			JobsRepo:       c.jobs.Repository,
			CmdMgr:         c.workers.CommandManager,
			TaskReader:     c.tasks.TaskRepository,
			Resolver:       c.resolver,
			AssetService:   c.modules.AssetService,
			WorkerRegistry: c.workers.Registry,
			JobPhaseTiming: c.metricsCollector,
			StockFolderLister: func() pipeline.StockFolderLister {
				if c.modules.Drive != nil {
					return c.modules.Drive.Service()
				}
				return nil
			}(),
		},
		Upload: UploadRouteDeps{
			Cfg:                     c.cfg,
			SQLiteStore:             c.persistence.SQLite,
			WorkerTokens:            c.workers.TokenManager,
			ArtifactSvc:             c.assets.ArtifactSvc,
			ArtifactReader:          c.assets.ArtifactReader,
			BlobStore:               c.assets.BlobStore,
			ChunkedHandler:          chunkedHandler,
			CompletionTokenVerifier: c.assets.CompletionStore,
			EarlyUploadSecretHex:    c.cfg.Runtime.CommitHMACKey,
		},
		Metrics: MetricsRouteDeps{
			Registry:          c.metricsRegistry,
			BenchmarkRuns:     store.NewSQLitePerformanceRepository(c.persistence.SQLite),
			BenchmarkRenderer: benchmarkRenderer,
			BenchmarkStore:    c.persistence.SQLite,
			// Phase 6 route-usage counting: the collector implements the
			// HTTPRouteUsageSink contract and stamps every request's
			// (surface, route template) onto velox_master_http_route_requests_total.
			RouteUsage: c.metricsCollector,
		},
		InstaEdit: InstaEditRouteDeps{
			Verifier: c.instaeditVerifier,
			Service: instaedithandler.NewServiceFromSQLite(
				c.persistence.SQLite, c.jobs.Repository,
				store.NewSQLiteAssetRepository(c.persistence.SQLite),
				c.modules.Enqueuer, c.resolver,
			).WithIntakeSourceRecorder(velmetrics.NewIntakeSourceSink()),
			WebhookSecret: c.cfg.Auth.VeloxWebhookSecret,
		},
	}
}

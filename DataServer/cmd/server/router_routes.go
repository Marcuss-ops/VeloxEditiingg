package main

import (
	"context"
	"fmt"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/artifacts"
	workerhandlersuploads "velox-server/internal/handlers/remote/workers/uploads"
	"velox-server/internal/handlers/server/api"
	instaedithandler "velox-server/internal/handlers/server/instaedit"
	"velox-server/internal/handlers/server/pipeline"
	"velox-server/internal/logging"
	velmetrics "velox-server/internal/metrics"
	"velox-server/internal/repository"
	"velox-server/internal/store"
)

// ── Per-group route registration ──────────────────────────────────────────
//
// Split out of router.go so the composition root (RouterBundle +
// newRouter) stays readable. Each register* function consumes exactly
// its own deps struct; nil-tolerant where documented.

// registerInstaEditRoutes mounts the InstaEdit BFF route group under
// /api/v1/instaedit. Every route in this group is protected by the
// instaeditauth JWT middleware (signature, iss, aud, exp, scopes).
//
// Failure modes:
//   - Verifier nil: feature is explicitly disabled; routes are not
//     mounted and the function returns nil.
//   - Verifier non-nil (feature configured) but any other required
//     dependency is nil: the function returns an error so the master
//     refuses to start in a misconfigured state.
func registerInstaEditRoutes(r *gin.Engine, deps InstaEditRouteDeps) error {
	if deps.Service != nil && deps.WebhookSecret != "" {
		instaedithandler.NewHandler(instaedithandler.HandlerDeps{
			Service: deps.Service, WebhookSecret: deps.WebhookSecret,
		}).RegisterInternalCallbackRoute(r)
	}
	if deps.Verifier == nil {
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] InstaEdit BFF routes skipped: verifier=nil (INSTAEDIT_CONTROL_JWT_SECRET not configured)")
		return nil
	}
	if deps.Service == nil {
		return fmt.Errorf("InstaEdit BFF routes enabled but service is nil")
	}
	instaedithandler.NewHandler(instaedithandler.HandlerDeps{
		Verifier:      deps.Verifier,
		Service:       deps.Service,
		WebhookSecret: deps.WebhookSecret,
	}).RegisterRoutes(r)
	return nil
}

// registerPipelineRoutes mounts the canonical pipeline/job routes.
// jobsRepo is split into Reader + Writer for the Handlers' JobsDeps,
// but since jobs.Repository (the canonical surface) satisfies BOTH
// interfaces by structural typing, the same value passes for both.
//
// m2mAuth is applied EXCLUSIVELY to /api/v1/jobs (the M2M intake).
// The remaining canonical pipeline-run routes use adminAuth. A nil
// m2mAuth falls back to adminAuth so test mounts retain the expected
// authorization shape.
//
// Blocco 4 step #3: the legacy full-handler constructor (which
// built a forwarder Service shim) is gone. Resolver is the
// SINGLE authoritative forward-completed entry point; the composition
// root (buildAppComponents → appComponents.resolver) wires it
// unconditionally. A nil Resolver at this layer is a wiring bug and
// refuses to start (log.Fatal) — surfacing it at boot instead of
// letting clients see 404s later.
func registerPipelineRoutes(r *gin.Engine, auth, m2mAuth gin.HandlerFunc, deps PipelineRouteDeps) {
	if deps.Enqueuer == nil || deps.JobsRepo == nil {
		return
	}
	if deps.Resolver == nil {
		logServerf(context.Background(), logging.LevelError, logging.CodeServerRoutesError, "[ROUTES] pipeline routes require a wired Resolver (PipelineRouteDeps.Resolver is nil); refusing to start (composition-root bug)")
		os.Exit(1)
	}
	pipeline.NewHandlersWithResolver(
		deps.Cfg,
		deps.Enqueuer,
		pipeline.NewRemoteClientFromConfig(deps.Cfg),
		deps.Resolver,
		deps.JobsRepo, deps.JobsRepo, deps.CmdMgr,
	).WithStore(deps.SQLiteStore).WithArtifactBlobStore(deps.BlobStore).WithTaskReader(deps.TaskReader).WithAssetService(deps.AssetService).WithWorkerRegistry(deps.WorkerRegistry).WithPlanReceiptSigningKey(deps.Cfg.Runtime.PlanReceiptSigningKeyFile, deps.Cfg.Runtime.PlanReceiptKeyID).WithStockFolderLister(deps.StockFolderLister).WithIntakeSink(velmetrics.NewCreatorIntakeSink()).WithIntakeSourceRecorder(velmetrics.NewIntakeSourceSink()).WithIntakeRejectionRecorder(velmetrics.NewIntakeRejectionSink()).WithJobPhaseTimingRecorder(deps.JobPhaseTiming).RegisterRoutes(r, auth, m2mAuth, pipeline.NewM2MOrAdminAuthMiddleware(deps.Cfg, deps.SQLiteStore, nil, deps.Cfg.Auth.AdminToken, auth))
}

// registerUploadRoutes mounts upload-completed + chunked-upload routes.
// Each sub-route tolerates a nil sub-component so partial bundles still
// produce a working router. All upload surfaces are wrapped with the
// admin auth middleware: the Velox master HTTP API is internal-only
// (InstaEdit BFF + workers) and must never be reachable from a browser.
func registerUploadRoutes(r *gin.Engine, deps UploadRouteDeps) {
	adminAuth := api.AdminAuthMiddleware(deps.Cfg)
	workerDataPlaneAuth := api.WorkerOrAdminAuthMiddleware(deps.Cfg, deps.WorkerTokens)
	artifactReadAuth := adminAuth
	if deps.SQLiteStore != nil {
		artifactReadAuth = pipeline.NewServiceOrM2MOrAdminAuthMiddleware(deps.Cfg, deps.SQLiteStore, nil, deps.Cfg.Auth.AdminToken, adminAuth)
	}
	if deps.ArtifactReader != nil && deps.BlobStore != nil {
		handler := artifactDownloadHandler(deps.ArtifactReader, deps.BlobStore, deps.SQLiteStore)
		r.GET("/api/internal/artifacts/:artifact_id/download", artifactReadAuth, handler)
		r.HEAD("/api/internal/artifacts/:artifact_id/download", artifactReadAuth, handler)
	}
	if deps.ArtifactSvc != nil {
		r.POST("/api/v1/video/upload-completed",
			workerDataPlaneAuth, workerhandlersuploads.UploadCompletedVideo(deps.Cfg, deps.ArtifactSvc))
	}
	if deps.ChunkedHandler != nil {
		deps.ChunkedHandler.SetCommitTokenVerifier(deps.CompletionTokenVerifier)
		deps.ChunkedHandler.SetEarlyUploadSecret(deps.EarlyUploadSecretHex)
		r.POST("/api/v1/video/chunked/init", adminAuth, deps.ChunkedHandler.InitChunkedUpload())
		r.POST("/api/v1/video/chunked/:job_id/:chunk_index", adminAuth, deps.ChunkedHandler.UploadChunk())
		r.POST("/api/v1/video/chunked/:job_id/complete", adminAuth, deps.ChunkedHandler.CompleteChunkedUpload())
		// Typed worker artifact publication authenticates with its short-lived
		// HMAC commit token, not the master admin bearer.
		r.POST("/api/v1/video/master-stream/:upload_id/:chunk_index", deps.ChunkedHandler.MasterStreamChunk())
		r.POST("/api/v1/video/master-stream/:upload_id/complete", deps.ChunkedHandler.MasterStreamComplete())
		r.POST("/api/v1/video/master-stream/:upload_id/abort", deps.ChunkedHandler.MasterStreamAbort())
	}
}

func artifactDownloadHandler(reader artifacts.ArtifactReader, blobs repository.BlobStore, ownership ...*store.SQLiteStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		a, err := reader.GetByID(c.Request.Context(), c.Param("artifact_id"))
		if err != nil {
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "artifact lookup failed"})
			return
		}
		if a == nil || a.Status != "READY" {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		filename := downloadFileName(c.Request.Context(), a, ownership)
		if len(ownership) > 0 && ownership[0] != nil {
			if clientID := pipeline.ClientIDFromContext(c); clientID != "" {
				if _, err := ownership[0].Forwarding().GetCreatorForwardingByTargetJobID(c.Request.Context(), a.JobID, clientID); err != nil {
					c.AbortWithStatus(http.StatusNotFound)
					return
				}
			}
		}
		f, err := blobs.ReadFinal(a.StorageKey)
		if err != nil {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		contentType := "video/mp4"
		if strings.HasPrefix(a.Type, "video/") {
			contentType = a.Type
		}
		c.Header("Content-Type", contentType)
		// Serve a human-readable filename (the submitted video_name/script
		// title) instead of an opaque artifact digest, so every consumer that
		// saves the attachment (PipelineGen, curl -O, browsers) stores a file
		// it can recognize. FormatMediaType quotes/escapes per RFC 6266.
		c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filename}))
		http.ServeContent(c.Writer, c.Request, filename, st.ModTime(), f)
	}
}

// downloadFileName resolves the human-readable download filename for an
// artifact: the job's video_name/script title when one exists, otherwise the
// artifact ID as before. Title hydration is best-effort display metadata: a
// lookup failure must keep serving the artifact-ID fallback so the download
// surface never becomes unavailable because of a missing jobs row.
func downloadFileName(ctx context.Context, a *store.Artifact, ownership []*store.SQLiteStore) string {
	// The endpoint serves rendered video outputs; a.Type carries the logical
	// artifact kind (e.g. "final_video"), not a MIME type, so the effective
	// content type defaults to video/mp4. Video outputs get an .mp4 extension
	// appended when the title lacks one (same semantics as relayFileName),
	// so saved files stay playable; diagnostic sidecars keep the bare title.
	isVideo := a.Type == "final_video" || strings.HasPrefix(a.Type, "video/")
	for _, st := range ownership {
		if st == nil {
			continue
		}
		job, err := st.GetJob(ctx, a.JobID)
		if err != nil || job == nil {
			continue
		}
		videoName, _ := job["video_name"].(string)
		requestJSON, _ := job["request_json"].(string)
		if title := repository.ResolveArtifactTitle(videoName, requestJSON); title != "" {
			if isVideo && filepath.Ext(title) == "" {
				title += ".mp4"
			}
			return title
		}
		for _, key := range []string{"voiceover_title", "script_title", "title"} {
			if title, ok := job[key].(string); ok && strings.TrimSpace(title) != "" {
				return strings.TrimSpace(title)
			}
		}
		break
	}
	return a.ID
}

// registerMetricsRoutes mounts the Prometheus /metrics endpoint only
// when the exporter is wired (scorecard v1 / PR-5: tests may disable).
// Production passes the admin auth middleware; the optional form keeps
// minimal test routers source-compatible while making the real composition
// root fail closed at the route boundary.
func registerMetricsRoutes(r *gin.Engine, deps MetricsRouteDeps, auth ...gin.HandlerFunc) {
	if deps.Registry == nil {
		return
	}
	handler := gin.WrapH(deps.Registry.Handler())
	if len(auth) > 0 && auth[0] != nil {
		r.GET("/metrics", auth[0], handler)
		return
	}
	r.GET("/metrics", handler)
}

// registerM2MAdminRoutes mounts the admin CRUD endpoints for M2M
// API keys + audit log under /api/v1/admin/m2m/* . The endpoints
// are guarded by the OPERATOR'S adminAuth (VELOX_ADMIN_TOKEN) —
// NOT M2M — because a M2M client must NOT be able to mint another
// client's credentials (else the rate-limit + audit-trail model
// collapses). The split:
//   - /api/v1/jobs           → m2mAuth    (per-client credentials)
//   - /api/v1/admin/m2m/keys → adminAuth  (operator manage keys)
//
// is the canonical authorization boundary.
//
// nil SQLiteStore is treated as "feature disabled" — routes
// skipped silently — so dev/test wiring that doesn't include a
// store still boots (the bootstrap log line tells the operator
// what happened).
func registerAssetQuarantineAdminRoutes(r *gin.Engine, auth gin.HandlerFunc, st *store.SQLiteStore) {
	if st == nil {
		return
	}
	if auth == nil {
		logServerf(context.Background(), logging.LevelError, logging.CodeServerRoutesError, "[ROUTES] asset quarantine admin routes require adminAuth (auth=nil); refusing to start")
		os.Exit(1)
	}
	repo := store.NewSQLiteAssetRepository(st)
	admin := r.Group("/api/v1/admin/assets", auth)
	admin.POST("/:asset_id/unquarantine", api.UnquarantineAsset(repo))
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] Asset quarantine admin route mounted: POST /api/v1/admin/assets/:asset_id/unquarantine")
}

func registerM2MAdminRoutes(r *gin.Engine, auth gin.HandlerFunc, st *store.SQLiteStore) {
	if st == nil {
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] M2M admin routes skipped: store=nil")
		return
	}
	if auth == nil {
		logServerf(context.Background(), logging.LevelError, logging.CodeServerRoutesError, "[ROUTES] M2M admin routes require adminAuth (auth=nil); refusing to start")
		os.Exit(1)
	}
	admin := r.Group("/api/v1/admin/m2m", auth)
	admin.POST("/keys", api.IssueM2MKey(st))
	admin.GET("/keys", api.ListM2MKeys(st))
	admin.GET("/keys/:client_id", api.GetM2MKey(st))
	admin.DELETE("/keys/:client_id", api.DisableM2MKey(st))
	admin.GET("/audit", api.ListM2MAudit(st))
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] M2M admin routes mounted under /api/v1/admin/m2m")
}

// registerFleetOperationsRoutes mounts the fleet-operator audit
// surface at /api/v1/admin/operations/* . The Handler was
// constructed by the composition root from the live FleetController;
// nil-tolerant: a misconfigured boot (handler=nil) keeps the
// route un-mounted rather than serving a 503-on-every-request
// dead route, matching the nil-guard pattern used for admin/workers
// in internal/app/workers.go.
//
// Auth surface mirrors /api/v1/admin/workers (adminAuth via the
// operator's VELOX_ADMIN_TOKEN).
func registerFleetOperationsRoutes(r *gin.Engine, auth gin.HandlerFunc, deps FleetRouteDeps) {
	if deps.Handler == nil {
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] fleet operations audit routes skipped: handler=nil (FleetController not wired at this boot)")
		return
	}
	if auth == nil {
		logServerf(context.Background(), logging.LevelError, logging.CodeServerRoutesError, "[ROUTES] fleet operations audit routes require adminAuth (auth=nil); refusing to start")
		os.Exit(1)
	}
	adminOps := r.Group("/api/v1/admin/operations", auth)
	adminOps.GET("", deps.Handler.ListAdminOperations())
	adminOps.GET("/:operation_id", deps.Handler.GetAdminOperation())
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerRoutes, "[ROUTES] Fleet operations audit routes mounted under /api/v1/admin/operations")
}

// Package pipeline: routes.go carries h.RegisterRoutes, the single Gin
// mount surface for all pipeline-installed HTTP endpoints.
package pipeline

import (
	"net/http"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-server/internal/routesurface"
)

func retiredCatalogHandler(c *gin.Context) {
	c.JSON(http.StatusGone, gin.H{"ok": false, "error": "editor_catalog_removed", "owner": "instaedit"})
}

// routeProbeFinalize is a deliberately non-mutating endpoint used by remote
// producers to verify that this Master implements the FINALIZE surface. The
// actual operation remains POST /api/v1/jobs/:id/finalize.
func routeProbeFinalize(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusBadRequest, gin.H{
		"ok":    false,
		"error": "route_probe_only",
		"route": "/api/v1/jobs/:id/finalize",
	})
}

func routeOptions(allow string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Allow", allow)
		c.Header("Cache-Control", "no-store")
		c.Status(http.StatusNoContent)
	}
}

func listJobTypes(c *gin.Context) {
	types := make([]gin.H, 0, len(recipeRegistry))
	jobTypes := make([]string, 0, len(recipeRegistry))
	for jobType := range recipeRegistry {
		jobTypes = append(jobTypes, jobType)
	}
	sort.Strings(jobTypes)
	for _, jobType := range jobTypes {
		version := ""
		if dot := strings.LastIndex(jobType, "."); dot >= 0 {
			version = jobType[dot+1:]
		}
		types = append(types, gin.H{"type": jobType, "version": version})
	}
	c.JSON(http.StatusOK, gin.H{"types": types})
}

// RegisterRoutes mounts all pipeline endpoints on the given engine.
// m2mJobsAuth protects both job submission and publishing-target discovery:
// they are two steps of the same trusted machine-to-machine workflow.
func (h *Handlers) RegisterRoutes(r *gin.Engine, adminAuth, m2mJobsAuth gin.HandlerFunc, pipelineAuth ...gin.HandlerFunc) {
	creator := r.Group("/api/v1/creator")
	if adminAuth != nil {
		creator.Use(adminAuth)
	}
	creator.POST("/jobs", h.CreatorPush())
	creator.POST("/assets", h.CreatorAssetUpload())

	if m2mJobsAuth == nil {
		panic("pipeline.RegisterRoutes: M2M publishing/job routes require m2mJobsAuth")
	}
	cas := r.Group("/api/v1/cas")
	cas.Use(m2mJobsAuth)
	cas.POST("/missing", h.AssetCASMissing())
	cas.PUT("/blobs/:sha256", h.AssetCASUpload())

	// Legacy discovery routes remain retired. Catalog and status reads use
	// their read-only scope; writes and retries stay jobs.submit-gated.
	publishing := r.Group("/api/v1/publishing")
	publishing.Use(m2mJobsAuth)
	publishing.POST("/targets", retiredCatalogHandler)
	publishing.POST("/catalog", retiredCatalogHandler)
	socialReadAuth := NewM2MJwScopeAuthMiddleware(h.cfg, h.store, nil, "social.channels.read")
	r.GET("/api/v1/social/channels", socialReadAuth, h.PublishingChannels())
	r.GET("/api/v1/social/channels/:destination_id/videos", socialReadAuth, h.PublishingChannelVideos())
	r.POST("/api/v1/social/publish", m2mJobsAuth, h.DirectSocialPublish())
	r.GET("/api/v1/social/publications/:publication_id", socialReadAuth, h.DirectSocialPublication())
	r.GET("/api/v1/social/publications/:publication_id/deliveries", socialReadAuth, h.DirectSocialPublicationDeliveries())
	r.POST("/api/v1/social/publications/:publication_id/retry", m2mJobsAuth, h.RetryDirectSocialPublication())
	// InstaEdit's delivery worker downloads creator-uploaded MP4 bytes from
	// this service-authenticated route after the direct publish request has
	// been accepted. It is intentionally not exposed to browser/M2M callers.
	r.GET("/api/internal/assets/:asset_id/download", NewSocialServiceTokenAuthMiddleware(h.cfg), h.DirectSocialAssetDownload())
	r.HEAD("/api/internal/assets/:asset_id/download", NewSocialServiceTokenAuthMiddleware(h.cfg), h.DirectSocialAssetDownload())

	// Simplified job submission for external M2M automation.
	jobs := r.Group("/api/v1/jobs")
	jobs.Use(m2mJobsAuth, h.ContractVersionMiddleware())
	jobs.GET("/types", listJobTypes)
	jobs.GET("/capabilities", h.Capabilities())
	jobs.POST("", h.SubmitJob())
	jobs.POST("/pre", h.PrepareJob())
	jobs.OPTIONS("/pre", routeOptions("POST, OPTIONS"))
	jobs.POST("/route-probe/finalize", routeProbeFinalize)
	jobs.OPTIONS("/route-probe/finalize", routeOptions("POST, OPTIONS"))
	jobs.POST("/batch", h.SubmitJobBatch())
	jobs.POST("/validate", h.ValidateJob())
	jobs.POST("/estimate", h.EstimateJob())
	// SG-46 reconciliation lookup: resolve a stable idempotency key /
	// correlation id to the existing job before any retry decides to
	// submit again. Registered before /:id so the static segments win.
	jobs.GET("", h.LookupSubmittedJob())
	jobs.GET("/by-idempotency-key/:key", h.LookupSubmittedJob())
	jobs.GET("/by-correlation/:correlation_id", h.LookupSubmittedJob())
	jobs.GET("/:id", h.GetSubmittedJob())
	jobs.GET("/:id/status", h.GetSubmittedJob())
	jobs.GET("/:id/deliveries", h.GetSubmittedJobDeliveries())
	jobs.DELETE("/:id", h.CancelSubmittedJob())
	jobs.POST("/:id/cancel", h.CancelSubmittedJob())
	jobs.POST("/:id/finalize", h.FinalizeJob())
	jobs.OPTIONS("/:id/finalize", routeOptions("POST, OPTIONS"))
	jobs.GET("/:id/asset-progress", h.AssetDownloadProgress())
	jobs.GET("/:id/prefetch", h.PrefetchDiagnostic())
	// Artifact reads are also used by the trusted Producer with its operator
	// bearer. Keep the compatibility exception limited to GET/HEAD; all other
	// job routes remain jobs.submit-only. M2M requests still enforce ownership
	// in JobArtifact, while the admin middleware grants operator-level reads.
	artifactReadAuth := m2mJobsAuth
	if len(pipelineAuth) > 0 && pipelineAuth[0] != nil {
		artifactReadAuth = pipelineAuth[0]
	}
	r.GET("/api/v1/jobs/:id/artifact", artifactReadAuth, h.JobArtifact())
	r.HEAD("/api/v1/jobs/:id/artifact", artifactReadAuth, h.JobArtifact())

	// Operator diagnosis lives under the admin surface: the /api/v1/jobs
	// group is gated by the M2M guard, which rejects the admin token before
	// the handler runs.
	if adminAuth != nil {
		r.GET("/api/v1/admin/jobs", adminAuth, h.AdminJobList())
		r.GET("/api/v1/admin/jobs/lookup", adminAuth, h.AdminLookupSubmittedJob())
		r.GET("/api/v1/admin/jobs/:job_id/prefetch", adminAuth, h.PrefetchDiagnostic())
		r.POST("/api/v1/admin/jobs/:job_id/reconcile", adminAuth, h.AdminJobRecovery())
	}

	// Read-only media catalogue (M2M scope media.read): the Master is the
	// system of record for produced assets, so listing, inspecting and serving
	// them belongs here rather than on a second service. Job output downloads
	// stay under /api/v1/jobs and use jobs.submit plus per-job ownership checks.
	mediaAuth := NewM2MJwScopeAuthMiddleware(h.cfg, h.store, nil, "media.read")
	media := r.Group("/api/v1/media", mediaAuth)
	media.GET("/facets", h.MediaFacets())
	media.GET("/assets", h.MediaAssets())
	media.GET("/assets/:asset_id", h.MediaAsset())
	media.GET("/assets/:asset_id/download", h.MediaAssetDownload())
	media.POST("/search", h.MediaSearch())
	publications := r.Group("/api/v1/publications")
	publications.Use(m2mJobsAuth)
	publications.POST("/preview", h.PreviewPublication())

	// The capability list is additive: worker-backed runtime features plus
	// the contract routes actually mounted on this engine. The route surface
	// is read live so routes mounted after this call (e.g. asset prewarm) are
	// reflected without a second registration.
	engine := r
	h.routeSurface = func() routesurface.Surface { return routesurface.Of(engine) }

	// The former /api/v1/pipeline-runs surface is retired. Job submission and
	// polling use the canonical /api/v1/jobs endpoints above.
}

// RegisterAssetPrewarmRoute mounts the independently wired cache prewarm route.
// It is registered after the worker control handler exists, before HTTP starts.
func RegisterAssetPrewarmRoute(r *gin.Engine, cfg *config.Config, dispatcher AssetPrewarmDispatcher, auth gin.HandlerFunc, assetService *voiceoverassets.AssetService, tracker AssetPrewarmTracker) {
	if r == nil || cfg == nil || dispatcher == nil || auth == nil || tracker == nil {
		panic("pipeline.RegisterAssetPrewarmRoute: router, config, dispatcher, auth and tracker are required")
	}
	h := &Handlers{cfg: cfg, assetPrewarmer: dispatcher, assetPrewarmTracker: tracker}
	if assetService != nil {
		h.assetService = assetService
		h.assetPrewarmCertifier = assetService
	}
	r.POST("/api/v1/assets/prewarm", auth, h.ContractVersionMiddleware(), h.AssetPrewarm())
	r.OPTIONS("/api/v1/assets/prewarm", auth, h.ContractVersionMiddleware(), routeOptions("POST, OPTIONS"))
	r.GET("/api/v1/assets/prewarm/:request_id", auth, h.AssetPrewarmStatus())
}

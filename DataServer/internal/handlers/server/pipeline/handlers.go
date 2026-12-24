package pipeline

import (
	"context"
	"sync"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-server/internal/creatorflow"
	"velox-server/internal/credentials"
	"velox-server/internal/jobs"
	"velox-server/internal/jobs/enqueue"
	targetpublishing "velox-server/internal/publishing"
	"velox-server/internal/remoteengine"
	"velox-server/internal/repository"
	"velox-server/internal/routesurface"
	"velox-server/internal/socialclient"
	"velox-server/internal/store"
	"velox-server/internal/taskgraph"
	"velox-server/internal/workers"
	"velox-shared/controltransport"
)

// Handlers carries every dependency the pipeline HTTP layer needs.
// Resolver and socialClient are built once at construction so target discovery
// and job intake do not create transport clients per request.
type Handlers struct {
	cfg                     *config.Config
	enqueuer                *enqueue.Enqueuer
	client                  *remoteengine.Client
	resolver                *creatorflow.Resolver
	submission              *creatorflow.CanonicalJobSubmitter
	socialClient            *socialclient.Client
	targetResolver          *targetpublishing.TargetResolver
	jobs                    JobsDeps
	store                   *store.SQLiteStore
	artifactBlobStore       repository.BlobStore
	intakeSink              CreatorIntakeSink
	intakeRejectionRecorder IntakeRejectionRecorder
	assetService            *voiceoverassets.AssetService
	assetAdmissionChecker   voiceoverassets.AssetAdmissionChecker
	workerRegistry          *workers.Registry
	stockFolderLister       StockFolderLister
	assetPrewarmer          AssetPrewarmDispatcher
	assetPrewarmCertifier   AssetPrewarmCertifier
	assetPrewarmTracker     AssetPrewarmTracker
	credentialVault         *credentials.Vault
	finalizeMu              sync.Mutex
	assetCASLocks           [256]sync.Mutex
	planReceiptSigner       *planReceiptSigner
	planReceiptSignerErr    error
	jobPhaseTimingRecorder  JobPhaseTimingRecorder
	routeSurface            func() routesurface.Surface

	// Process-instance concurrency gates. Each Handlers owns its own
	// semaphore so tests and multiple routers do not contend on package
	// globals (ARCH-08).
	statusWaitersOnce sync.Once
	statusWaiterSlots chan struct{}
	rejectAuditOnce   sync.Once
	rejectAuditSlots  chan struct{}
}

// JobsDeps bundles the optional jobs-layer dependencies used by
// PipelineCancel: list-all for hit-detection, delete for cleanup,
// command manager for per-worker cancel notifications.
type JobsDeps struct {
	Reader     jobs.Reader
	Writer     jobs.Writer
	CmdMgr     *workers.CommandManager
	TaskReader taskgraph.Reader
}

func NewHandlersWithResolver(
	cfg *config.Config,
	enqueuer *enqueue.Enqueuer,
	client *remoteengine.Client,
	resolver *creatorflow.Resolver,
	jobsReader jobs.Reader,
	jobsWriter jobs.Writer,
	cmdMgr *workers.CommandManager,
) *Handlers {
	return HandlersFactory(cfg, enqueuer, client, resolver, jobsReader, jobsWriter, cmdMgr)
}

// HandlersFactory is the shared construction helper. The Social API client is
// created from the typed Config snapshot once. Empty configuration remains
// fail-closed for the internal publishing resolver; the public channels route
// is a workspace-scoped live proxy and does not persist catalog snapshots.
func HandlersFactory(
	cfg *config.Config,
	enqueuer *enqueue.Enqueuer,
	client *remoteengine.Client,
	resolver *creatorflow.Resolver,
	jobsReader jobs.Reader,
	jobsWriter jobs.Writer,
	cmdMgr *workers.CommandManager,
) *Handlers {
	h := &Handlers{
		cfg:          cfg,
		enqueuer:     enqueuer,
		client:       client,
		resolver:     resolver,
		submission:   creatorflow.NewCanonicalJobSubmitter(resolver),
		socialClient: socialclient.New(socialclient.ConfigFromRuntime(cfg.Runtime.Social)),
		jobs:         JobsDeps{Reader: jobsReader, Writer: jobsWriter, CmdMgr: cmdMgr},
	}
	h.targetResolver = targetpublishing.NewTargetResolver(h.socialClient, h.store.Delivery())
	return h
}

func (h *Handlers) WithTaskReader(reader taskgraph.Reader) *Handlers {
	h.jobs.TaskReader = reader
	return h
}

func (h *Handlers) WithStore(db *store.SQLiteStore) *Handlers {
	h.store = db
	if h.cfg != nil {
		if keys, err := credentials.LoadKeyring(h.cfg.Runtime.Credentials); err == nil {
			h.credentialVault, _ = credentials.NewVault(db, keys)
		}
	}
	h.targetResolver = targetpublishing.NewTargetResolver(h.socialClient, h.store.Delivery())
	return h
}

// WithArtifactBlobStore wires the verified artifact storage used by the
// owner-scoped M2M download endpoint.
func (h *Handlers) WithArtifactBlobStore(blobStore repository.BlobStore) *Handlers {
	h.artifactBlobStore = blobStore
	return h
}

// WithSocialClient overrides the canonical Social API client. Production uses
// the factory default; tests inject an httptest-backed client.
func (h *Handlers) WithSocialClient(client *socialclient.Client) *Handlers {
	h.socialClient = client
	h.targetResolver = targetpublishing.NewTargetResolver(h.socialClient, h.store.Delivery())
	return h
}

func (h *Handlers) WithIntakeSink(sink CreatorIntakeSink) *Handlers {
	h.intakeSink = sink
	return h
}

type IntakeRejectionRecorder interface {
	IncRejected(category string)
}

func (h *Handlers) WithIntakeRejectionRecorder(recorder IntakeRejectionRecorder) *Handlers {
	h.intakeRejectionRecorder = recorder
	return h
}

// WithJobPhaseTimingRecorder wires the bounded-label phase-duration
// histogram sink (velox_job_phase_duration_seconds). Nil is a noop.
func (h *Handlers) WithJobPhaseTimingRecorder(recorder JobPhaseTimingRecorder) *Handlers {
	h.jobPhaseTimingRecorder = recorder
	return h
}

// WithIntakeSourceRecorder wires the canonical submitter's intake-source
// telemetry sink. Production passes velmetrics.NewIntakeSourceSink(); nil
// is a noop (the submitter then records nothing).
func (h *Handlers) WithIntakeSourceRecorder(recorder creatorflow.IntakeSourceRecorder) *Handlers {
	if h.submission != nil {
		h.submission.WithIntakeSourceRecorder(recorder)
	}
	return h
}

func (h *Handlers) WithAssetService(svc *voiceoverassets.AssetService) *Handlers {
	h.assetService = svc
	h.assetAdmissionChecker = svc
	return h
}

func (h *Handlers) WithPlanReceiptSigningKey(path, keyID string) *Handlers {
	h.planReceiptSigner, h.planReceiptSignerErr = loadPlanReceiptSigner(path, keyID)
	return h
}

func (h *Handlers) WithAssetAdmissionChecker(checker voiceoverassets.AssetAdmissionChecker) *Handlers {
	h.assetAdmissionChecker = checker
	return h
}

// WithStockFolderLister wires the Drive capability used to snapshot V2
// stock_pool members during canonical job intake.
func (h *Handlers) WithWorkerRegistry(registry *workers.Registry) *Handlers {
	h.workerRegistry = registry
	return h
}

func (h *Handlers) WithStockFolderLister(lister StockFolderLister) *Handlers {
	h.stockFolderLister = lister
	return h
}

// WithAssetPrewarmDispatcher wires the cache-only worker control path. The
// endpoint stays unavailable when the dispatcher is not configured.
func (h *Handlers) WithAssetPrewarmDispatcher(dispatcher AssetPrewarmDispatcher) *Handlers {
	h.assetPrewarmer = dispatcher
	return h
}

func (h *Handlers) WithAssetPrewarmCertifier(certifier AssetPrewarmCertifier) *Handlers {
	h.assetPrewarmCertifier = certifier
	return h
}

type AssetPrewarmDispatcher interface {
	SendAssetPrewarm(context.Context, string, string, []controltransport.AssetPrewarmAsset) error
}

type AssetPrewarmTracker interface {
	CreateAssetPrewarmRequest(context.Context, store.AssetPrewarmRequestCreate) (bool, error)
	FailAssetPrewarmDispatch(context.Context, string) error
	GetAssetPrewarmRequestForClient(context.Context, string, string) (*store.AssetPrewarmRequestView, error)
}

// NewRemoteClientFromConfig constructs the canonical remote-engine client.
func NewRemoteClientFromConfig(cfg *config.Config) *remoteengine.Client {
	if cfg == nil || cfg.Render.RemoteEngineURL == "" {
		return nil
	}
	return remoteengine.NewClient(remoteengine.Config{
		URL:       cfg.Render.RemoteEngineURL,
		Token:     cfg.Render.RemoteEngineToken,
		TimeoutMS: cfg.Render.RemoteEngineTimeoutMS,
		Retries:   cfg.Render.RemoteEngineRetries,
	})
}

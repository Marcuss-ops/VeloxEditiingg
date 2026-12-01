# Architecture ownership

This table is the canonical map of "who owns what". The render-plan and
Drive stock ownership rows were reconciled against `main` on 2026-11-07;
the remaining historical cutover notes below retain their original dates.

A change that adds a second writer or a parallel entrypoint for any row
below is a regression: the new code will eventually drift and one of the
two paths will lose. The canonical owner is the only place that may
legitimately write or read this capability from outside that owner.

| Responsibility | Canonical owner | Forbidden |
| --- | --- | --- |
| Job business state (status, runs identity) | `internal/jobs` domain + `LifecycleService`; `jobs.FinalizationTargetStatus` owns the finalization choice between `DELIVERING` and `SUCCEEDED` | Independent status decisions in handlers/background jobs; transaction adapters must enforce their own task/artifact gates |
| Verified job finalization | `internal/artifacts.Service` → `artifactsstore.SQLiteArtifactFinalizer`, completion protocol → `completionstore`; both persist verified evidence and the canonical finalization target in their transaction | A second success predicate that bypasses the artifact/task gate or completes while required deliveries remain |
| `DELIVERING` job roll-up | `store.rollupDeliveringJob` transaction predicate, used by delivery callbacks and stale-delivery reconciliation | Separate callback/reconciler rules for whether terminal delivery rows yield job `SUCCEEDED` or `FAILED` |
| Asset registry | `internal/assets.ResolverRegistry` | Switch/case trees that pick a resolver by URL scheme |
| Asset upload / canonicalisation | `internal/assets.Service` | Hand-rolled blob persistence from a job handler |
| Configuration (env / file) | `internal/config` (loader + validator) | Sparse `os.Getenv` calls in handlers |
| Worker allowlist | `ValidateProductionWorkers` in `internal/config/workers_validator.go` | Re-implemented ID checks in bootstrap, ansible, or HTTP middlewares |
| Delivery providers | `internal/deliveries.Runner` (plan resolver) | Per-handler router uploads or media forks |
| Publication verification and provider reconciliation | `internal/deliveries.DeliveryRunner` verifies provider evidence in the `VERIFYING` phase. The SQLite publication writer checks the active delivery lease inside the mutation transaction. | Reconciliation writes directly to delivery rows or publication writes from an expired or superseded lease |
| Outbox event writers | `internal/outbox.Store` | Side-channel INSERTs into `outbox_events` from job/service packages |
| Outbox dispatcher registry | `internal/outbox.Registry` (registered in `cmd/server/bootstrap.go`) | Direct handler invocation from a worker goroutine |
| Worker command acknowledgement | `internal/workers.CommandManager` (registered in `cmd/server/bootstrap.go`) | HTTP fallback routes parallel to gRPC |
| Persistent state | SQLite via repository layer | JSON files or in-memory maps treated as authoritative |
| InstaEdit application catalog (users, workspaces, groups, channels, permissions) | InstaEdit | Any Velox-owned copy, catalog, membership snapshot or sync writer |
| Project bridge context | InstaEdit `project_id` ↔ opaque `velox_project_id` | `velox_group_id`, `velox_channel_group_id`, workspace copies, bidirectional sync |
| Editor state and render execution | Velox editor/runtime | InstaEdit domain data, global group/channel enumeration, reverse ownership writes |
| Artifact persistence and reconciliation | `internal/artifacts` orchestration → `internal/artifactsstore` repositories | Artifact-domain SQL adapters in `internal/store`; SQL queries, transactions, or row scans directly in `internal/artifacts` |
| Binary storage | Filesystem / blob storage | Blobs persisted inside the DB |
| Versioning | `/VERSION.txt` (single root file) | CI fallback to `git describe`, `dev`, local snapshots |
| Worker ID minting | `internal/workers.Registry` | Random IDs generated from request payloads |
| Data-layer integrity auditing | `internal/audit.DataLayerAuditor` (bootstrapped by `cmd/server/bootstrap_audit.go`) | Operator/security events, audit ledger writes, or free-form logs treated as integrity evidence |
| Operator/security audit trail | `internal/audittrail.Event` + `internal/audittrail.Repository` (SQLite adapter in `internal/store`) | Filesystem/schema integrity checks, startup structure scans, or a second event/audit model |
| Migrations | Canonical SQL files + migration registration in `cmd/server/bootstrap.go` | Programmatic `CREATE TABLE IF NOT EXISTS` outside the migration registry |
| Task scheduling state (status, attempts, revision, lease expiry) | `internal/taskgraph` repository + `LifecycleService` | Direct SQL writes from handlers or background jobs; `internal/obs`; re-introducing `internal/obs` as a parallel state owner |
| Task execution attempt (status, reports, metrics, phase timing) | `internal/taskattempts` repository | Direct SQL writes from handlers or background jobs |
| Task execution report ingestion | `internal/taskattempts` repository | Duplicate report writers or side-channel INSERTs (PR-06 verified as no-op — typed `TaskResult` is already fully consumed in `handler_jobs.go`) |
| Task observability / diagnostics | `internal/observability` (read-only aggregation) | Direct SQL aggregation from handlers; mutable state in observability package |
| Task phase metrics | `internal/taskattempts` (`PhaseTiming` + `AttemptMetrics` tables) | Free-form phase identifiers; JSON-only metric storage |
| Atomic Job+Task creation | `internal/store.AtomicJobTaskCreator` | Non-atomic Job or Task creation paths; handlers writing task SQL directly; reintroducing a `JobQueue.SubmitJob` style write path |
| Executor registry (worker-side capability catalog) | `internal/executor.Registry` (composition root registers executors in `cmd/velox-worker-agent/main.go`) | Hardcoded capability booleans on the worker hello; a second worker-side map keyed on executor ID; per-job-type switch arms inside `internal/worker/runJobTask` |
| Worker dispatch (per-task executor lifecycle) | `internal/taskrunner.TaskRunner` (worker only invokes it via `worker.dispatchTaskRunner`) | Direct calls to `pipeline.Runner.Run` / `video.*` from inside `internal/worker`; legacy `executeWorkflowJob`/`runRenderJob`/`runVideoJob`/`runAudioJob` helpers; reverting to a second dispatch map keyed on `job.JobType` |
| Resource sampler (worker-side limits snapshot) | `internal/resource` sampler wired through `taskrunner.WithResources` | Inline `runtime.NumCPU` / `os.Stat` reads in executor implementations; per-task resource lookups that bypass the sampler |
| Persistent local artifact cache (worker-side) | `pkg/cache.PersistedLocalCache` (composition root constructs it in `cmd/velox-worker-agent/main.go`) | Hand-rolled `os.WriteFile` cache management inside executors; duplicated content-addressed lookups outside `PersistedLocalCache.Get` |
| Content-addressed blob artifact store (worker-side) | `pkg/blob.BlobArtifacts` (composition root constructs it in `cmd/velox-worker-agent/main.go`) | Inline `os.Open` for blob reads from executors; parallel upload paths that bypass `BlobArtifacts.Put` |
| Compiled V2 video assembly adapters (worker-side) | `internal/taskrunner/executors.VideoAssembleCopy` and `VideoAssembleSlice` (registered by `registerCanonicalRenderExecutors` in `cmd/velox-worker-agent/bootstrap.go`) | Reconstructing the producer plan in the worker; bypassing executor validation or invoking packet rendering from worker orchestration |
| Cost-aware worker eligibility + score breakdown (PR-04.4/4.5) | `velox-server/internal/costmodel` — **master-only, single owner**. Worker-side mirror was deleted (CONFIRMED §3.6 in audit). | Hardcoded boolean-AND filters (`Schedulable && !Drain && Status != "offline"` etc.) inside `velox-server/internal/workers`; per-job-type placement switch arms inside that package; per-package string-list allowlists (`supported_job_types`) that bypass the four canonical Descriptor fields (`ResourceClass`, `TemporalMode`, `Deterministic`, `Cacheable`) |
| Per-job `costmodel.JobRequirements` threading (PR-04.5 / closed) | `velox-server/internal/costmodel.JobRequirements` is the single source of truth. Read path: `jobs.Writer.Get → jobs.Job.Requirements → jobs.QueueItem.Requirements`. Write path: `Enqueuer.Enqueue → AtomicJobTaskCreator.CreateJobWithTask` → dedicated columns `job_required_resource_class`, `job_required_temporal_mode`, `job_required_deterministic`, `job_required_cacheable`, `job_required_min_bandwidth_mbps`. `_requirements` JSON sub-object mirror: **REMOVED** (PR-06 / §3.5 audit). `RequestResult` lease fields: **REMOVED** (PR-09 / migration 048). | Hand-decoded Requirements at dispatch sites (`grpcserver`, `workers`, `outbox`); second `JobRequirements` type aliases; bypass of the canonical `costmodel.JobRequirements` shape; re-introducing a `_requirements` JSON sub-object under `request_json` / `result_json`. The default `costmodel.DefaultRequirements()` is the only permissive fallback and MUST stay zero-value so empty rows remain claimable. |
| **Payload V2 single shape** (`contract_version=2` typed envelope, canonical for any `process_video` writer) | `shared/contract.JobPayloadV2` + `NewJobPayloadV2(raw)` + `ToMap()` projection. Used by `internal/jobs/enqueue/{enqueue.go,enqueue_scene_image.go}`; structurally followed by `internal/handlers/server/{calendar/calendar_payload.go, smoke/smoke_clip_stock.go}` for canonical-only top-level keys. | `parameters` sub-map mirror writes (gone since PR-15); legacy alias writes `id`/`run_id`/`title`/`voiceover_path`/`audio_path` from canonical writers; raw-key-leak loops that copy from input without alias stripping (`for k, v := range rawPayload { normalized[k] = v }` must be paired with an explicit `delete(normalized, alias)` set before construction); `map[string]interface{}` for `parameters` in canonical writes — the typed envelope + `ToMap` is canonical |
| `WorkerToMaster` envelope dispatch (master side) | `internal/grpcserver/handler.go` dispatcher switch → typed `WorkerToMasterEnvelope_*` arms. Single source of truth for protocol-side routing. Legacy Job arms (`LeaseRenewal`, `JobAccepted`, `JobRejected`, `JobProgress`, `JobResult`) were declared `reserved` in `proto/velox/control/worker_control.proto` (PR-07) and the handlers removed. | New `case *pb.WorkerToMasterEnvelope_LeaseRenewal:` / `_JobAccepted:` / `_JobRejected:` / `_JobProgress:` / `_JobResult:` arms — they cannot compile (types reserved-but-missing). Reintroducing a separate worker-message router parallel to `handler.go`. |
| Legacy pool (`internal/queue` — deleted) | **REMOVED**: `internal/queue` has been deleted. `LifecycleService` lives at `internal/jobs`. | Reintroducing `internal/queue`, `queue.Job`, `queue.QueueItem`, `queue.JobStatus`, or `*queue.FileQueue` |

## Audit boundaries

Velox has two intentionally separate audit bounded contexts. They may both be
called "audit" in operational language, but they do not share ownership or
semantics:

| Boundary | Package owner | Owns | Must not own |
| --- | --- | --- | --- |
| Data-layer integrity | `DataServer/internal/audit` | Read-only checks of data-directory layout, duplicate sources of truth, naming consistency, configured primary files, and basic SQLite availability; startup/CI pass/fail reporting | User or operator actions, resource history, security events, `audit_events` inserts, or event redaction |
| Operator/security audit trail | `DataServer/internal/audittrail` | The append-only `Event` contract, actor/resource/action identity, before/after hashes, metadata redaction, and the repository interface consumed by auditable services; persistence is implemented by the canonical `internal/store` adapter | Filesystem integrity scans, migration/schema validation, replacement of structured events with log lines, or a second audit-event model |

The dependency direction is one-way at the contract boundary:

```text
Data-layer integrity checks
    internal/audit ──► startup/CI result

Operator/security actions and auditable lifecycle transitions
    service/handler ──► audittrail.Event
                         └─► audittrail.Repository
                              └─► internal/store ──► audit_events
```

Rules for future changes:

- Add a new filesystem/data-source integrity invariant to `internal/audit`,
  not to `internal/audittrail`.
- Record an operator action or security-relevant lifecycle transition as an
  `internal/audittrail.Event`; do not rely on `log.Printf` as durable evidence.
- Keep `audit_events` append-only and redact metadata at the store boundary
  through `audittrail.RedactMetadata`.
- Do not introduce a third package or event type whose purpose is to bridge
  these two responsibilities. If a feature needs both, it performs its
  integrity check in `internal/audit` and records its durable action through
  `internal/audittrail` independently.

## Render-plan boundaries

Render plans have four deliberately separate boundaries. A package may adapt
between two boundaries, but it must not re-parse or re-validate a document
owned by another boundary.

| Boundary | Canonical owner | Responsibility | Forbidden |
| --- | --- | --- | --- |
| Wire contract | `velox-shared/contract.CompiledRenderPlanV2` and its `DecodeCompiledRenderPlanV2Payload` entrypoint | Strict V2 envelope decoding, exact SHA binding, canonical JSON and semantic plan validation | Executor-specific reimplementation of V2 envelope/hash/schema checks |
| Legacy compiled wire adapter | `velox-worker-agent/pkg/api/renderplan` | Versioned admission for the historical master `CompiledRenderPlan` V1 envelope and its compatibility routing | Treating the legacy V1 mirror as the V2 contract or adding a second SHA/envelope parser in an executor |
| Runtime plan | `velox-worker-agent/pkg/video/plan` | Strict decode and validation of the V1 `render_plan`/`render_plan_json` document passed to the C++ renderer; task identity binding is exposed through `ValidateForJob` | Command executors owning timeline/audio/subtitle schema validation |
| Executor | `internal/taskrunner/executors` | Payload-key allowlisting, selection of the correct contract boundary, asset binding, command construction and execution-specific checks | Reconstructing timelines, parsing another copy of a render-plan schema, or replacing contract validation with permissive fallback |

The V2 Drive stock path has these additional owners:

| Responsibility | Canonical owner | Forbidden |
| --- | --- | --- |
| Packet-copy routing for a compiled V2 plan | `shared/contract.RequiredVideoAssemblyExecutor` | Reimplementing executor choice independently in enqueue or handler packages |
| Drive source classification, source certification, and stock-pool expansion | `DataServer/internal/assets.AssetService` and Master FINALIZE; worker `video.source.certify.v1` supplies complete-source evidence | Pipeline handlers duplicating source selection or treating a READY row as proof that media bytes exist |
| Runtime asset binding and packet-copy eligibility | `RemoteCodex/native/worker-agent-go/internal/taskrunner/executors` (`video.assemble.copy.v1`) | Rewriting the producer plan or trusting unverified runtime asset paths |
| Packet demux/mux execution | `RemoteCodex/native/video-engine-cpp` media packet pipeline | Choosing Drive sources, trimming source windows, or deciding the Master-side asset identity |

The worker and C++ layers may reject a plan or media stream that violates
their execution invariants. Those checks defend their own boundary; they do
not make either layer a second owner of Drive source resolution or plan
compilation.

The names `renderplan.CompiledRenderPlan`, `contract.CompiledRenderPlanV2`,
and `plan.RenderPlan` are not interchangeable: they represent the legacy
compiled mirror, the current producer-compiled V2 wire document, and the
worker/C++ runtime plan respectively. The V1 compiled mirror remains only for
compatibility during fleet migration; new V2 paths must use the shared
contract decoder. Hashes over V2 wire documents are owned by
`CompiledRenderPlanV2`; a runtime command digest is executor evidence and is
not a substitute for the producer plan hash.

## Removed packages (historical, retained for traceability)

These packages existed at some point in the codebase and have been
deleted. The doc retains them in this footer so newcomers don't try to
re-introduce them after finding them in older commits, branches, or
documentation.

| Package | Removed by | Replacement owner |
| --- | --- | --- |
| `DataServer/internal/workflow` (run/step/dependency state, `CreateRun`/`MarkStepRunning`/...) | PR-07 protocol-removal line of cutover + Fase 4a-c drain | `internal/taskgraph` (Task state) + `internal/taskattempts` (Attempt state) |
| `RemoteCodex/native/worker-agent-go/internal/costmodel` (worker-side scoring mirror) | PR-04 cleanup (audit §3.6 — `Duplicata in due` resolved as DELETION not mirroring) | master `velox-server/internal/costmodel` is the single scoring owner; worker advertises `WorkerProfile` only |
| `DataServer/internal/queue` (file-backed JobQueue) | PR-03 collapser into `internal/jobs.LifecycleService` | `internal/jobs.LifecycleService` + `internal/store.AtomicJobTaskCreator` |
| `DataServer/internal/obs` (early observability placeholder) | superseded by `internal/observability` (canonical aggregator) | `internal/observability` |
| `DataServer/internal/store/store_creator_forwardings.go` (forwarding compatibility facade) | forwarding facade removal after caller migration | `internal/forwardingcontract` + `internal/forwardingstore` |

## InstaEdit/Velox separation rule

The bridge is one-way and project-scoped:

```text
InstaEdit (source of truth)
  project_id + workspace authorization + optional concrete context
                         │
                         ▼
Velox (execution)
  opaque velox_project_id + editor state + revisions + rendering
```

Velox MUST NOT list or mutate InstaEdit groups, channels, memberships,
workspaces or permissions. There is no bidirectional synchronization job,
shared database, reverse bridge writer, or fallback catalog. A project JWT
without a matching `project_id` route parameter is rejected with `404`.

The standalone editor SPA is opened by redirect/new-tab from InstaEdit; it is
not embedded as an iframe ownership surface.

## The single-writer rule

Every important state must have exactly one writer and exactly one entry
point. The shape we want everywhere is:

```
   HTTP / gRPC API
        ↓
   Application Service
        ↓
   Repository
        ↓
   SQLite
```

What we explicitly forbid:

```
   Handler    ─────────► SQLite
   Service    ─────────► SQLite
   Background ─────────► JSON
   Other      ─────────► RAM
```

If a contributor is tempted to skip the service/repo layer, the answer
is always: extend the canonical owner. Adding a side path is a regression
by definition.

## `internal/store` compatibility inventory

The SQLite implementation remains the canonical persistence owner, but
these names are compatibility aliases or facades. Production code must use
the canonical package in the last column; aliases remain only for legacy and
test callers until the listed deadline.

| Store surface | Canonical owner | Current legacy use | Removal condition |
| --- | --- | --- | --- |
| `completion_repository.go`: completion contracts, errors, `SQLiteCompletionStore`, constructor | `internal/repository` + `internal/completionstore` | tests and downstream compatibility | zero external/test callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `blobstore.go`: `BlobStore` | `internal/repository` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `artifact_uploads.go`: upload contracts and row types | `internal/repository` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `store_assets.go`, `store_attempts.go`: asset/task projections | `internal/repository` + `internal/assets` | compatibility and store-owned non-artifact SQL adapters | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `repository_workers.go`: `WorkersRepository` | `internal/repository` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `jobs_writer_types.go`: `JobStatus` and constants | `internal/jobs` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `store_deliveries.go`: delivery types/status constants | `internal/deliverystore` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `store_smoke_runs.go`: smoke type/status/error | `internal/smokerunstore` | compatibility only | migrate fleet/dashboard callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `store_stale_execution.go`: stale reconciliation types | `internal/stalereconcile` | admin/test compatibility | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `store_m2mkeys.go`: M2M types/helpers plus forwarding methods | `internal/m2mkeys` | compatibility facade, includes writes | migrate method callers before facade removal; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `media_probe_jobs.go`: enqueue contract | `internal/repository` + `internal/artifactsstore` adapter | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `delivery_plan_payload.go`: validation error alias | `velox-shared/contract/deliveryplan` | compatibility/error classification | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |
| `telemetry.go`, `sqlite.go`: `DBTelemetry`, `OutboxEmitter` | `internal/repository` | compatibility only | zero legacy callers; target 2026-12-31 (extended in 2026-09 facade-migration audit) |

Every alias is type-compatible with its canonical owner; no alias may add a
second write path. New production callers must not be added to this table's
legacy surfaces.

## Compatibility shims

A temporary adapter that lets old callers keep working while they
migrate MUST carry the following block at the top of the file (Go):

```go
// COMPATIBILITY:
// Owner:        issue #NNN
// Remove after: YYYY-MM-DD
// Read-only:    yes
```

Rules:

- Compatibility allowed **only on the read path**.
- Never two write paths.
- Never dual-write.
- Never silent fallback.
- Issue number is mandatory.
- Removal date is mandatory.
- A CI check enforces the deadline: after the date, the build fails.

## How to add a new responsibility

1. Identify the canonical owner in this table (or extend the table with
   a new row before writing the code).
2. Update `.github/CODEOWNERS` so reviewers are auto-assigned.
3. Wire the new path into `cmd/server/bootstrap.go` (the composition
   root) — do not let it self-discover.
4. Add a `check-single-writer.sh` rule: assert that the symbol that
   performs the canonical mutation is the only one.
5. Add an invariant test (not a behaviour test) that fails if anyone
   attempts the forbidden pattern.
